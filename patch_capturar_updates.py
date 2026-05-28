"""
Patch: captura correta de UPDATEs no upsert do duckdb_sync.py
=============================================================

AVALIAÇÃO / STATUS
------------------
Não aplicar literalmente no ambiente atual. O Python do cron usa DuckDB 1.4.3
e `cursor.rowcount` retorna -1 para INSERT, UPDATE e DELETE; portanto o patch
original não consegue medir DML de forma confiável e pode zerar a métrica de
inseridos.

O `duckdb_sync.py` foi ajustado com uma alternativa segura:
- INSERTs são contabilizados pela diferença real de `COUNT(*)`.
- UPDATEs são materializados em uma temp table `updates_chunk` e contados antes
  do UPDATE.
- A janela do sync agora é limitada pelo `MAX(timestamp_utc)` do PostgreSQL,
  evitando varrer até "amanhã" quando uma source não tem dados novos.

PROBLEMA ATUAL
--------------
1. registros_atualizados nunca recebe valor real — sai sempre como -1.
2. registros_novos = count_depois - count_antes captura SÓ os INSERTs,
   porque UPDATEs não mudam COUNT(*). O log diz "+N inseridos" mas não
   informa quantos updates retroativos aconteceram.

OBJETIVO DO PATCH
-----------------
- Capturar rowcount real de cada UPDATE e cada INSERT por chunk.
- Acumular ao longo de TODOS os chunks (importante: na versão atual
  o INSERT só é contado pela diferença count_depois-count_antes ao
  final, perdendo info de progresso parcial em chunks múltiplos).
- Logar e expor ambos: inseridos e atualizados.
- Manter o aborto-Shadow-Update se NENHUM chunk progredir.

INSTRUÇÕES
----------
Aplicar manualmente. Há TRÊS pontos de mudança, todos dentro de
sync_source() na ETAPA 2 (UPDATE), na versão nova do script (a com
chunking e UPDATE + INSERT-NOT-EXISTS).

Procure os marcadores [P1], [P2], [P3] abaixo no script real e
substitua pelos blocos correspondentes.

DEPOIS
------
- Considere remover count_antes/count_depois (não são mais
  necessários para a métrica principal; ficam só para sanity-check).
- Atualize sync_source_task() / sync_all_task() / o print do __main__
  para exibir registros_atualizados (já têm o campo no SyncResult).
"""


# =============================================================================
# [P1] DENTRO DO LOOP DE CHUNKS — capturar rowcount real
# =============================================================================
#
# Substituir o bloco que vai de "con.execute(\"BEGIN TRANSACTION\")"
# até o final do try/except do chunk pela versão abaixo.
#
# Mudanças vs. versão atual:
#   - Cada execute retorna o cursor; chamamos .rowcount para saber
#     quantas linhas o DuckDB realmente modificou.
#   - Acumulamos em total_updated_chunks / total_inserted_chunks.
#   - Mantemos chunks_completados (já existia) — não mexer nele.
# =============================================================================

PATCH_P1 = r"""
                # Acumuladores ANTES do loop de chunks (inicializar uma vez)
                total_updated_chunks = 0
                total_inserted_chunks = 0
                chunks_completados = 0
                ultimo_erro: Optional[Exception] = None

                for i, (c_inicio, c_fim) in enumerate(chunks, 1):
                    if len(chunks) > 1:
                        logger.info(
                            f"{source}: chunk {i}/{len(chunks)} "
                            f"[{c_inicio} → {c_fim})..."
                        )
                    chunk_start_t = time.time()
                    con.execute("BEGIN TRANSACTION")
                    try:
                        # 1) UPDATE de divergências.
                        params_chunk = ids_source + [
                            c_inicio, c_fim, c_inicio, c_fim
                        ]
                        upd_cur = con.execute(f\"\"\"
                            UPDATE OBSERVATION o
                            SET value = pg_obs.value,
                                id = pg_obs.id
                            FROM pg.public.\"OBSERVATION\" pg_obs
                            WHERE o.id_station = pg_obs.id_station
                              AND o.id_variable = pg_obs.id_variable
                              AND o.timestamp_utc = pg_obs.timestamp_utc
                              AND pg_obs.id_station IN ({placeholders})
                              AND pg_obs.timestamp_utc >= ?
                              AND pg_obs.timestamp_utc < ?
                              AND o.timestamp_utc >= ?
                              AND o.timestamp_utc < ?
                              AND o.value IS DISTINCT FROM pg_obs.value
                        \"\"\", params_chunk)
                        n_upd_chunk = upd_cur.rowcount if upd_cur is not None else -1

                        # 2) INSERT via anti-join (NOT EXISTS).
                        ins_cur = con.execute(f\"\"\"
                            INSERT INTO OBSERVATION
                            SELECT pg_obs.id, pg_obs.id_station,
                                   pg_obs.id_variable, pg_obs.timestamp_utc,
                                   pg_obs.value
                            FROM pg.public.\"OBSERVATION\" pg_obs
                            WHERE pg_obs.id_station IN ({placeholders})
                              AND pg_obs.timestamp_utc >= ?
                              AND pg_obs.timestamp_utc < ?
                              AND NOT EXISTS (
                                  SELECT 1 FROM OBSERVATION o
                                  WHERE o.id_station = pg_obs.id_station
                                    AND o.id_variable = pg_obs.id_variable
                                    AND o.timestamp_utc = pg_obs.timestamp_utc
                              )
                        \"\"\", ids_source + [c_inicio, c_fim])
                        n_ins_chunk = ins_cur.rowcount if ins_cur is not None else -1

                        con.execute("COMMIT")
                        chunks_completados += 1

                        # Só acumula se rowcount foi confiável (>= 0).
                        if n_upd_chunk >= 0:
                            total_updated_chunks += n_upd_chunk
                        if n_ins_chunk >= 0:
                            total_inserted_chunks += n_ins_chunk

                        if len(chunks) > 1:
                            logger.info(
                                f"{source}: chunk {i}/{len(chunks)} OK em "
                                f"{time.time() - chunk_start_t:.1f}s "
                                f"(+{n_ins_chunk:,} ins, ~{n_upd_chunk:,} upd)"
                            )
                        else:
                            logger.info(
                                f"{source}: chunk único em "
                                f"{time.time() - chunk_start_t:.1f}s "
                                f"(+{n_ins_chunk:,} ins, ~{n_upd_chunk:,} upd)"
                            )
                    except Exception as e:
                        logger.error(
                            f"{source}: chunk {i}/{len(chunks)} falhou — "
                            f"interrompendo (próximo sync retoma): {e}"
                        )
                        try:
                            con.execute("ROLLBACK")
                        except Exception:
                            pass
                        ultimo_erro = e
                        break
"""


# =============================================================================
# [P2] APÓS O LOOP DE CHUNKS — usar contagens reais
# =============================================================================
#
# Substituir o bloco que começa com
#   "if chunks_completados == 0:"
# e vai até logo antes do "ultimo_depois = con.execute(..."
# pelo bloco abaixo.
#
# Mudança principal: registros_novos vira total_inserted_chunks
# (acumulado por chunk) em vez de count_depois - count_antes.
# Mantemos count_antes/count_depois apenas para sanity check no log.
# =============================================================================

PATCH_P2 = r"""
                if chunks_completados == 0:
                    # Nenhum chunk progrediu — abortar o Shadow Update
                    # inteiro para preservar o arquivo de produção.
                    raise ultimo_erro if ultimo_erro else Exception(
                        "Nenhum chunk processado"
                    )

                count_depois = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]

                registros_novos = total_inserted_chunks
                registros_atualizados = total_updated_chunks

                # Sanity check: a diferença de COUNT(*) deve bater com
                # o total acumulado de INSERTs (UPDATEs não mudam count).
                # Divergência forte é sinal de bug ou interferência.
                diff_count = count_depois - count_antes
                if abs(diff_count - registros_novos) > 0:
                    logger.warning(
                        f"{source}: divergência de contagem — "
                        f"COUNT(*) cresceu {diff_count:,}, "
                        f"mas total INSERT rowcount foi "
                        f"{registros_novos:,}"
                    )

                if chunks_completados < len(chunks):
                    logger.warning(
                        f"{source}: upsert PARCIAL — "
                        f"{chunks_completados}/{len(chunks)} chunks ok, "
                        f"+{registros_novos:,} inseridos, "
                        f"~{registros_atualizados:,} atualizados"
                    )
                else:
                    logger.info(
                        f"{source}: upsert OK — "
                        f"{chunks_completados}/{len(chunks)} chunks, "
                        f"+{registros_novos:,} inseridos, "
                        f"~{registros_atualizados:,} atualizados"
                    )
"""


# =============================================================================
# [P3] NO RETURN DE SUCESSO — propagar registros_atualizados
# =============================================================================
#
# Trocar o return SyncResult(...) de sucesso, ao final da try block
# de sync_source(), pela versão abaixo. A única diferença vs. o
# original é que registros_atualizados agora vem da variável local
# acima (não de -1 hardcoded).
# =============================================================================

PATCH_P3 = r"""
                return SyncResult(
                    source=source, sucesso=True,
                    registros_novos=registros_novos,
                    registros_atualizados=registros_atualizados,
                    ultimo_timestamp_antes=ultimo_local,
                    ultimo_timestamp_depois=ultimo_depois,
                    duracao_segundos=duracao,
                    tamanho_mb=tamanho_mb,
                    high_water_mark=ultimo_depois,
                )
"""


# =============================================================================
# CHECKLIST DE APLICAÇÃO
# =============================================================================
#
# [ ] Localizar sync_source() no duckdb_sync.py (versão nova com chunking).
# [ ] Aplicar [P1]: substituir todo o bloco do loop de chunks.
# [ ] Aplicar [P2]: substituir o bloco pós-loop até antes de ultimo_depois.
# [ ] Aplicar [P3]: substituir o return SyncResult(...) de sucesso.
# [ ] Atualizar a linha do __main__ que imprime os resultados:
#       print(f"  {status} {r.source:<15} "
#             f"+{r.registros_novos:>10,} ins / "
#             f"~{r.registros_atualizados:>8,} upd "
#             f"({r.duracao_segundos:.1f}s, {r.tamanho_mb:.1f} MB, HWM: {hwm})")
# [ ] sync_source_task() e sync_all_task() já incluem registros_atualizados
#     no dict de retorno — só conferir que o campo está sendo emitido.
# [ ] Testar em um source pequeno antes (ATMOSMARINE: 3 estações).
# [ ] Comparar log: deve aparecer "(+N ins, ~M upd)" no chunk, e o
#     SyncResult.registros_atualizados não pode mais ser -1.
#
# NOTAS
# -----
# - Em DuckDB, cur.rowcount às vezes vem -1 dependendo da versão do
#   driver/extensão. O patch protege com "if n_upd_chunk >= 0" antes
#   de acumular, então o pior caso (driver não retorna rowcount) é
#   continuarmos sem o número, com warning no log — não regressão.
# - O sanity check da divergência (diff_count vs registros_novos) é
#   informativo, não bloqueante. Pode disparar com benignos (ex.: outra
#   conexão escrevendo no .duckdb, o que NÃO deveria ocorrer dado o
#   lock por source, mas o warning ajuda a detectar bug arquitetural).
