#!/usr/bin/env python3
"""
Bootstrap dos arquivos .duckdb por source. Cria do zero (ou re-popula
idempotentemente) o arquivo dados_<source>.duckdb que será mantido
em sincronia pelo duckdb_sync.py (forward) e backfill_duckdb.py (retroativo).

Estrutura criada por arquivo (alinhada com sync e backfill):
  - STATION, VARIABLE, UNIT  → CREATE OR REPLACE TABLE (cópia integral).
  - OBSERVATION              → CREATE IF NOT EXISTS + UNIQUE INDEX na chave
                                natural (id_station, id_variable, timestamp_utc),
                                pré-requisito do INSERT ... ON CONFLICT.
  - SYNC_METADATA            → guarda high_water_mark e last_sync_at usados
                                pela view do Metabase.
  - VIEW_OBSERVATION_<SOURCE> → join de leitura para o Metabase.

Comportamento idempotente: ao re-rodar para um source/ano já populado,
INSERT em rows novas, UPDATE em rows com value alterado no Postgres,
no-op em rows idênticas. Isso permite usar o mesmo script para
recomeçar do zero ou estender o range temporal.
"""

import duckdb
import time
import os
from datetime import datetime

from duckdb_sync import DUCKDB_DIR, PG_CONN, DUCKDB_THREADS

# =============================================================================
# CONFIGURAÇÃO
# =============================================================================

# SOURCES local (não usar duckdb_sync.SOURCES porque aqui inclui sources extras
# que não entram no sync/backfill operacional: SIMAGRO, CRG, IHO).
SOURCES = [
    "SIMCOSTA", "METAR", "OCEANPACT", "ATMOSMARINE", "PNBOIA","WUNDER", "INMET", "CEMADEN"
]

# Range de anos a extrair. Edite conforme o histórico desejado.
ANO_INICIO = 2026
ANO_FIM = 2026

os.makedirs(DUCKDB_DIR, exist_ok=True)


# =============================================================================
# BOOTSTRAP POR SOURCE
# =============================================================================

def bootstrap_source(source: str) -> dict:
    """
    Cria/atualiza o arquivo dados_<source>.duckdb com a estrutura completa
    e o histórico do range [ANO_INICIO, ANO_FIM] do Postgres.
    Idempotente via INSERT ... ON CONFLICT.
    """
    db_file = os.path.join(DUCKDB_DIR, f"dados_{source.lower()}.duckdb")

    con = duckdb.connect(db_file)
    total_inseridos = 0
    total_atualizados = 0

    try:
        con.execute(f"PRAGMA threads={DUCKDB_THREADS}")
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{PG_CONN}' AS pg (TYPE POSTGRES, READ_ONLY)")

        # =====================================================================
        # 1. TABELAS-DIMENSÃO
        # =====================================================================
        for tabela in ["STATION", "VARIABLE", "UNIT"]:
            print(f"\nCopiando {tabela}...")
            start = time.time()
            con.execute(f'''
                CREATE OR REPLACE TABLE {tabela} AS
                SELECT * FROM pg.public."{tabela}"
            ''')
            count = con.execute(f"SELECT COUNT(*) FROM {tabela}").fetchone()[0]
            print(f"  ✓ {count:,} registros em {time.time() - start:.1f}s")

        # =====================================================================
        # 2. OBSERVATION + ÍNDICES
        # =====================================================================
        con.execute("""
            CREATE TABLE IF NOT EXISTS OBSERVATION (
                id BIGINT,
                id_station INTEGER,
                id_variable INTEGER,
                timestamp_utc TIMESTAMP,
                value DOUBLE
            )
        """)
        # UNIQUE na chave natural — necessário para o ON CONFLICT usado aqui
        # e nos demais scripts (sync forward e backfill retroativo).
        con.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_obs_natural_key
            ON OBSERVATION(id_station, id_variable, timestamp_utc)
        """)
        # Acelera filtros temporais nos chunks/views.
        con.execute("""
            CREATE INDEX IF NOT EXISTS idx_obs_timestamp
            ON OBSERVATION(timestamp_utc)
        """)

        # =====================================================================
        # 3. SYNC_METADATA (alinhada com duckdb_sync._ensure_metadata_table)
        # =====================================================================
        con.execute("""
            CREATE TABLE IF NOT EXISTS SYNC_METADATA (
                key VARCHAR PRIMARY KEY,
                value_ts TIMESTAMP,
                value_text VARCHAR,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # =====================================================================
        # 4. ESTAÇÕES DA SOURCE
        # =====================================================================
        ids_source = [int(r[0]) for r in con.execute(
            'SELECT id FROM STATION WHERE source = ?', [source]
        ).fetchall()]

        print(f"\nEncontradas {len(ids_source)} estações {source}")
        if not ids_source:
            print(f"⚠️  Nenhuma estação para {source} — pulando OBSERVATION/VIEW.")
            return {"source": source, "inseridos": 0, "atualizados": 0,
                    "total": 0, "arquivo": db_file}

        placeholders = ",".join(["?"] * len(ids_source))

        # =====================================================================
        # 5. UPSERT POR ANO (idempotente)
        # =====================================================================
        print("\n" + "-" * 80)
        print(f"Carregando OBSERVATION para {source} "
              f"({ANO_INICIO}-{ANO_FIM}, anos={ANO_FIM - ANO_INICIO + 1})")
        print("-" * 80)

        for ano in range(ANO_INICIO, ANO_FIM + 1):
            inicio = f"{ano}-01-01 00:00:00"
            fim = f"{ano}-12-31 23:59:59"

            print(f"  {ano}:", end=" ", flush=True)
            start = time.time()

            # Pre-count: rows locais com chave natural igual à do PG no ano,
            # mas value divergente — exatamente os UPDATEs do ON CONFLICT.
            atualizados_ano = con.execute(f"""
                SELECT COUNT(*)
                FROM OBSERVATION o
                JOIN pg.public."OBSERVATION" pg_obs
                  ON o.id_station = pg_obs.id_station
                 AND o.id_variable = pg_obs.id_variable
                 AND o.timestamp_utc = pg_obs.timestamp_utc
                WHERE pg_obs.id_station IN ({placeholders})
                  AND pg_obs.timestamp_utc BETWEEN ? AND ?
                  AND o.timestamp_utc BETWEEN ? AND ?
                  AND o.value IS DISTINCT FROM pg_obs.value
            """, ids_source + [inicio, fim, inicio, fim]).fetchone()[0]

            count_antes = con.execute("""
                SELECT COUNT(*) FROM OBSERVATION
                WHERE timestamp_utc BETWEEN ? AND ?
            """, [inicio, fim]).fetchone()[0]

            try:
                con.execute(f"""
                    INSERT INTO OBSERVATION
                    SELECT pg_obs.id, pg_obs.id_station, pg_obs.id_variable,
                           pg_obs.timestamp_utc, pg_obs.value
                    FROM pg.public."OBSERVATION" pg_obs
                    WHERE pg_obs.id_station IN ({placeholders})
                      AND pg_obs.timestamp_utc BETWEEN ? AND ?
                    ON CONFLICT (id_station, id_variable, timestamp_utc)
                      DO UPDATE SET value = EXCLUDED.value,
                                    id = EXCLUDED.id
                      WHERE OBSERVATION.value IS DISTINCT FROM EXCLUDED.value
                """, ids_source + [inicio, fim])

                count_depois = con.execute("""
                    SELECT COUNT(*) FROM OBSERVATION
                    WHERE timestamp_utc BETWEEN ? AND ?
                """, [inicio, fim]).fetchone()[0]

                inseridos_ano = count_depois - count_antes
                total_inseridos += inseridos_ano
                total_atualizados += atualizados_ano
                print(f"+{inseridos_ano:,} ins, ~{atualizados_ano:,} upd "
                      f"em {time.time() - start:.1f}s")

            except Exception as e:
                print(f"✗ erro: {e}")
                continue

        total_obs = con.execute("SELECT COUNT(*) FROM OBSERVATION").fetchone()[0]
        print(f"\nTotal OBSERVATION para {source}: {total_obs:,}")
        print(f"  +{total_inseridos:,} inseridos, ~{total_atualizados:,} atualizados")

        # =====================================================================
        # 6. SYNC_METADATA — high_water_mark e last_sync_at
        # =====================================================================
        ultimo = con.execute(
            "SELECT MAX(timestamp_utc) FROM OBSERVATION"
        ).fetchone()[0]

        if ultimo is not None:
            con.execute("""
                INSERT INTO SYNC_METADATA (key, value_ts, value_text, updated_at)
                VALUES ('high_water_mark', ?, NULL, CURRENT_TIMESTAMP)
                ON CONFLICT (key) DO UPDATE SET
                    value_ts = EXCLUDED.value_ts,
                    updated_at = EXCLUDED.updated_at
            """, [ultimo])
            print(f"  high_water_mark = {ultimo}")

        con.execute("""
            INSERT INTO SYNC_METADATA (key, value_ts, value_text, updated_at)
            VALUES ('last_sync_at', CURRENT_TIMESTAMP, NULL, CURRENT_TIMESTAMP)
            ON CONFLICT (key) DO UPDATE SET
                value_ts = EXCLUDED.value_ts,
                updated_at = EXCLUDED.updated_at
        """)

        # =====================================================================
        # 7. VIEW LOCAL
        # =====================================================================
        view_name = f"VIEW_OBSERVATION_{source.upper()}"
        print(f"\nCriando {view_name}...")
        con.execute(f"""
            CREATE OR REPLACE VIEW {view_name} AS
            SELECT
                o.id AS observation_id,
                o.value,
                o.timestamp_utc,
                s.id AS station_id,
                s.stid,
                s.name AS station_name,
                s.source,
                s.latitude,
                s.longitude,
                v.id AS variable_id,
                v.name AS variable_name,
                v.long_name,
                v.short_name_br,
                u.name AS unit_name,
                s.cidade,
                s.estado,
                s.pais,
                s.start_op
            FROM OBSERVATION o
            JOIN STATION s ON o.id_station = s.id
            JOIN VARIABLE v ON o.id_variable = v.id
            JOIN UNIT u ON v.id_unit = u.id
        """)
        print(f"  ✓ {view_name} criada")

        # =====================================================================
        # 8. VALIDAÇÃO (amostra + stats)
        # =====================================================================
        print("\nAmostra (timestamp_utc >= 2024-01-01, 5 linhas):")
        amostra = con.execute(f"""
            SELECT * FROM {view_name}
            WHERE timestamp_utc >= '2024-01-01'
            LIMIT 5
        """).df()
        print(amostra.to_string(index=False) if not amostra.empty
              else "  (sem dados nesse range)")

        stats = con.execute(f"""
            SELECT source, COUNT(*) as registros,
                   MIN(timestamp_utc) as primeiro,
                   MAX(timestamp_utc) as ultimo
            FROM {view_name}
            GROUP BY source
        """).df()
        print(f"\nEstatísticas {source}:")
        print(stats.to_string(index=False) if not stats.empty
              else "  (sem dados)")

        return {"source": source, "inseridos": total_inseridos,
                "atualizados": total_atualizados, "total": total_obs,
                "arquivo": db_file}

    finally:
        con.close()


# =============================================================================
# EXECUÇÃO PRINCIPAL
# =============================================================================

if __name__ == "__main__":
    print("=" * 80)
    print("BOOTSTRAP .duckdb POR SOURCE")
    print(f"Início: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Sources: {len(SOURCES)} | Anos: {ANO_INICIO}-{ANO_FIM}")
    print(f"Saída:   {DUCKDB_DIR}")
    print("=" * 80)

    resultados = []
    for idx, source in enumerate(SOURCES, 1):
        print(f"\n{'#' * 80}")
        print(f"# [{idx}/{len(SOURCES)}] {source}")
        print(f"{'#' * 80}")
        try:
            resultados.append(bootstrap_source(source))
        except Exception as e:
            print(f"✗ Falha em {source}: {e}")
            resultados.append({"source": source, "inseridos": 0,
                               "atualizados": 0, "total": 0,
                               "arquivo": None, "erro": str(e)})

    # =========================================================================
    # RESUMO FINAL
    # =========================================================================
    print("\n" + "=" * 80)
    print("RESUMO")
    print("=" * 80)
    for r in resultados:
        if r.get("arquivo") and os.path.exists(r["arquivo"]):
            size_mb = os.path.getsize(r["arquivo"]) / (1024 * 1024)
            print(f"  ✓ {r['source']:<13} "
                  f"+{r['inseridos']:>10,} ins, "
                  f"~{r['atualizados']:>8,} upd, "
                  f"total={r['total']:>12,} "
                  f"({size_mb:.1f} MB)")
        else:
            erro = r.get("erro", "arquivo não gerado")
            print(f"  ✗ {r['source']:<13} {erro}")
    print("=" * 80)
