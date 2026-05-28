#!/usr/bin/env python3

import duckdb
import time
import os
import sys
import logging
import logging.handlers
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, List, Tuple
from dataclasses import dataclass

from duckdb_sync import (
    DuckDBSyncManager,
    file_lock,
    DUCKDB_DIR,
    DUCKDB_TMP_DIR,
    PG_CONN,
    SOURCES,
    DUCKDB_THREADS,
    DUCKDB_MEMORY_LIMIT,
    DUCKDB_TEMP_DIR,
)

# =============================================================================
# LOGGING (separado do sync)
# =============================================================================

LOG_DIR = '/work/operacional/db-popula-sources/geracao_duckdb_historico/log_backfill'
os.makedirs(LOG_DIR, exist_ok=True)

_log_handler = logging.handlers.RotatingFileHandler(
    os.path.join(LOG_DIR, 'backfill.log'),
    mode='a',
    maxBytes=10 * 1024 * 1024,
    backupCount=5,
    encoding='utf-8',
)

# force=True: duckdb_sync já chamou basicConfig no import; sobrescrevemos aqui
# para redirecionar os logs do backfill ao arquivo correto.
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(), _log_handler],
    force=True,
)
logger = logging.getLogger(__name__)


# =============================================================================
# RESULTADO
# =============================================================================

@dataclass
class BackfillResult:
    source: str
    sucesso: bool
    registros_adicionados: int
    from_date: datetime
    to_date: datetime
    duracao_segundos: float
    registros_atualizados: int = 0
    erro: Optional[str] = None
    etapa_falha: Optional[str] = None


# =============================================================================
# CHUNKING MENSAL
# =============================================================================

def _month_chunks(
    from_date: datetime,
    to_date: datetime,
) -> List[Tuple[datetime, datetime]]:
    """
    Divide [from_date, to_date] em pedaços alinhados ao primeiro do mês,
    respeitando os limites originais. Cada chunk é (inicio, fim) com fim
    inclusivo (último microssegundo do mês ou do to_date).
    """
    if from_date > to_date:
        return []

    chunks: List[Tuple[datetime, datetime]] = []
    cursor = from_date

    while cursor <= to_date:
        if cursor.month == 12:
            next_month = cursor.replace(
                year=cursor.year + 1, month=1, day=1,
                hour=0, minute=0, second=0, microsecond=0,
            )
        else:
            next_month = cursor.replace(
                month=cursor.month + 1, day=1,
                hour=0, minute=0, second=0, microsecond=0,
            )

        end_of_month = next_month - timedelta(microseconds=1)
        chunk_end = min(end_of_month, to_date)
        chunks.append((cursor, chunk_end))
        cursor = next_month

    return chunks


# =============================================================================
# MANAGER
# =============================================================================

class DuckDBBackfillManager(DuckDBSyncManager):

    def __init__(
        self,
        duckdb_dir: str,
        duckdb_tmp_dir: str,
        pg_conn: str,
        threads: int = DUCKDB_THREADS,
        memory_limit: Optional[str] = DUCKDB_MEMORY_LIMIT,
        temp_directory: Optional[str] = None,
    ):
        super().__init__(duckdb_dir, duckdb_tmp_dir, pg_conn, threads=threads)
        self.memory_limit = memory_limit
        if temp_directory:
            self.temp_directory = Path(temp_directory)
        else:
            self.temp_directory = Path(DUCKDB_TEMP_DIR)
        os.makedirs(self.temp_directory, exist_ok=True)

    def backfill_source(
        self,
        source: str,
        from_date: datetime,
        to_date: datetime,
    ) -> BackfillResult:
        """
        Backfill em 5 etapas (variante do Shadow Update sem metadata):
            1. COPY     — arquivo + WAL → tmp
            2. UPSERT   — UPDATE + INSERT por chunk mensal
            3. CLOSE    — checkpoint implícito
            4. VALIDATE — abre tmp read-only, confere count mínimo
            5. REPLACE  — os.replace atômico
        """
        start_time = time.time()
        etapa_atual = "init"

        db_path = self._get_duckdb_path(source)
        if not db_path.exists():
            return BackfillResult(
                source=source, sucesso=False, registros_adicionados=0,
                from_date=from_date, to_date=to_date,
                duracao_segundos=time.time() - start_time,
                erro=f"Arquivo não encontrado: {db_path}",
                etapa_falha="precheck",
            )

        chunks = _month_chunks(from_date, to_date)
        if not chunks:
            return BackfillResult(
                source=source, sucesso=False, registros_adicionados=0,
                from_date=from_date, to_date=to_date,
                duracao_segundos=time.time() - start_time,
                erro="Período vazio (from_date > to_date)",
                etapa_falha="precheck",
            )

        lock_path = self._get_lock_path(source)
        tmp_path = self._get_duckdb_tmp_path(source)
        con = None
        total_adicionados = 0
        total_atualizados = 0
        lock_acquired = False

        try:
            with file_lock(lock_path, source) as acquired:
                lock_acquired = acquired
                if not acquired:
                    msg = (
                        f"{source}: outra instância do sync/backfill já está rodando "
                        f"(lock: {lock_path})"
                    )
                    logger.warning(msg)
                    return BackfillResult(
                        source=source, sucesso=False,
                        registros_adicionados=0,
                        from_date=from_date, to_date=to_date,
                        duracao_segundos=time.time() - start_time,
                        erro=msg,
                        etapa_falha="lock",
                    )

                ids_source = self._get_station_ids(source)
                if not ids_source:
                    return BackfillResult(
                        source=source, sucesso=False,
                        registros_adicionados=0,
                        from_date=from_date, to_date=to_date,
                        duracao_segundos=time.time() - start_time,
                        erro="Nenhuma estação encontrada para este source",
                        etapa_falha="precheck",
                    )

                # ===== ETAPA 1: COPY =====
                etapa_atual = "copy"
                logger.info(f"{source}: [1/5] Copiando para tmp...")
                if not self._copy_to_tmp(source):
                    raise Exception("Falha ao copiar para tmp")

                # ===== ETAPA 2: UPSERT por chunk mensal =====
                etapa_atual = "upsert"
                logger.info(
                    f"{source}: [2/5] Backfill {from_date} → {to_date} "
                    f"({len(chunks)} chunk(s) mensal(is))"
                )

                con = duckdb.connect(str(tmp_path))
                con.execute(f"PRAGMA threads={self.threads}")
                con.execute("SET preserve_insertion_order=false")
                if self.temp_directory:
                    con.execute(
                        f"PRAGMA temp_directory='{self.temp_directory}'"
                    )
                if self.memory_limit:
                    con.execute(
                        f"SET memory_limit='{self.memory_limit}'"
                    )
                con.execute("INSTALL postgres; LOAD postgres;")
                con.execute(
                    f"ATTACH '{self.pg_conn}' AS pg (TYPE POSTGRES, READ_ONLY)"
                )

                count_antes = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]
                count_corrente = count_antes

                placeholders = ",".join(["?"] * len(ids_source))

                for i, (c_inicio, c_fim) in enumerate(chunks, 1):
                    logger.info(
                        f"{source}: chunk {i}/{len(chunks)} "
                        f"[{c_inicio} → {c_fim}]..."
                    )
                    chunk_start = time.time()

                    con.execute("BEGIN TRANSACTION")
                    try:
                        # Materializa o chunk do PG UMA ÚNICA vez como TEMP TABLE
                        # local. Com chunks mensais grandes (INMET ~50M linhas/mês),
                        # repetir o JOIN federado em COUNT+UPDATE+INSERT estoura a
                        # RAM (3 buildsides materializados via postgres_scanner).
                        # Aqui pagamos 1 scan PG e as 3 operações seguintes
                        # rodam 100% locais. O QUALIFY protege contra duplicatas
                        # acidentais na chave natural do PG antes do INSERT.
                        con.execute(f"""
                                CREATE OR REPLACE TEMP TABLE chunk_pg AS
                                SELECT id, id_station, id_variable,
                                       timestamp_utc, value
                                FROM pg.public."OBSERVATION"
                                WHERE id_station IN ({placeholders})
                                  AND timestamp_utc BETWEEN ? AND ?
                                QUALIFY ROW_NUMBER() OVER (
                                    PARTITION BY id_station, id_variable,
                                                 timestamp_utc
                                    ORDER BY id DESC
                                ) = 1
                        """, ids_source + [c_inicio, c_fim])

                        # Conta UPDATEs usando só dados locais/materializados.
                        # DuckDB 1.4.x retorna rowcount = -1 para DML, então
                        # não dá para depender do cursor do UPDATE.
                        atualizados_chunk = con.execute("""
                                SELECT COUNT(*)
                                FROM OBSERVATION o
                                JOIN chunk_pg pg_obs
                                  ON o.id_station = pg_obs.id_station
                                 AND o.id_variable = pg_obs.id_variable
                                 AND o.timestamp_utc = pg_obs.timestamp_utc
                                WHERE o.timestamp_utc BETWEEN ? AND ?
                                  AND o.value IS DISTINCT FROM pg_obs.value
                        """, [c_inicio, c_fim]).fetchone()[0]

                        # Atualiza valores divergentes e alinha o id ao PG.
                        if atualizados_chunk:
                            con.execute("""
                                UPDATE OBSERVATION o
                                SET value = pg_obs.value,
                                        id = pg_obs.id
                                FROM chunk_pg pg_obs
                                WHERE o.id_station = pg_obs.id_station
                                    AND o.id_variable = pg_obs.id_variable
                                    AND o.timestamp_utc = pg_obs.timestamp_utc
                                    AND o.timestamp_utc BETWEEN ? AND ?
                                    AND o.value IS DISTINCT FROM pg_obs.value
                            """, [c_inicio, c_fim])

                        # Insere rows inexistentes pela chave natural.
                        con.execute("""
                                INSERT INTO OBSERVATION
                                SELECT pg_obs.id, pg_obs.id_station,
                                                pg_obs.id_variable, pg_obs.timestamp_utc,
                                                pg_obs.value
                                FROM chunk_pg pg_obs
                                WHERE NOT EXISTS (
                                            SELECT 1 FROM OBSERVATION o
                                            WHERE o.id_station = pg_obs.id_station
                                                AND o.id_variable = pg_obs.id_variable
                                                AND o.timestamp_utc = pg_obs.timestamp_utc
                                    )
                        """)

                        con.execute("DROP TABLE IF EXISTS chunk_pg")

                        count_apos_chunk = con.execute(
                            "SELECT COUNT(*) FROM OBSERVATION"
                        ).fetchone()[0]

                        con.execute("COMMIT")

                        adicionados = count_apos_chunk - count_corrente
                        count_corrente = count_apos_chunk
                        total_adicionados += adicionados
                        total_atualizados += atualizados_chunk
                        elapsed = time.time() - chunk_start
                        logger.info(
                            f"{source}: chunk {i}/{len(chunks)} "
                            f"+{adicionados:,} inseridos, "
                            f"~{atualizados_chunk:,} atualizados em {elapsed:.1f}s"
                        )
                    except Exception as e:
                        logger.error(f"{source}: erro no chunk {i}: {e}")
                        try:
                            con.execute("ROLLBACK")
                        except Exception:
                            pass
                        try:
                            con.execute("DROP TABLE IF EXISTS chunk_pg")
                        except Exception:
                            pass
                        raise

                count_final = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]
                diff_count = count_final - count_antes
                if diff_count != total_adicionados:
                    logger.warning(
                        f"{source}: divergência de contagem — "
                        f"COUNT(*) cresceu {diff_count:,}, mas a soma "
                        f"por chunk foi {total_adicionados:,}"
                    )
                    total_adicionados = diff_count

                logger.info(
                    f"{source}: backfill concluído — "
                    f"antes={count_antes:,}, depois={count_final:,}, "
                    f"inseridos={total_adicionados:,}, "
                    f"atualizados={total_atualizados:,}"
                )

                # ===== ETAPA 3: CLOSE (checkpoint implícito) =====
                etapa_atual = "checkpoint"
                logger.info(f"{source}: [3/5] Fechando conexão (checkpoint)...")
                con.close()
                con = None

                # Mesmo tratamento do sync: DuckDB às vezes deixa o checkpoint
                # em <tmp_path>.tmp; renomeamos manualmente se for o caso.
                duckdb_internal = Path(str(tmp_path) + ".tmp")
                if not tmp_path.exists() and duckdb_internal.exists():
                    logger.warning(
                        f"{source}: recuperando checkpoint em "
                        f"{duckdb_internal.name}..."
                    )
                    os.replace(duckdb_internal, tmp_path)

                # ===== ETAPA 4: VALIDATE =====
                etapa_atual = "validate"
                logger.info(f"{source}: [4/5] Validando tmp...")
                if not self._validate_tmp(source, min_count=count_final):
                    raise Exception("Validação do tmp falhou")

                # ===== ETAPA 5: REPLACE =====
                etapa_atual = "replace"
                logger.info(f"{source}: [5/5] Substituindo arquivo original...")
                if not self._atomic_replace(source):
                    raise Exception("Falha ao substituir arquivo")

                duracao = time.time() - start_time
                logger.info(
                    f"{source}: ✓ backfill OK +{total_adicionados:,} inseridos, "
                    f"~{total_atualizados:,} atualizados em {duracao:.1f}s"
                )

                return BackfillResult(
                    source=source, sucesso=True,
                    registros_adicionados=total_adicionados,
                    registros_atualizados=total_atualizados,
                    from_date=from_date, to_date=to_date,
                    duracao_segundos=duracao,
                )

        except Exception as e:
            duracao = time.time() - start_time
            logger.error(f"{source}: ✗ erro na etapa '{etapa_atual}': {e}")

            if con is not None:
                try:
                    con.execute("ROLLBACK")
                except Exception:
                    pass
                try:
                    con.close()
                except Exception:
                    pass

            if lock_acquired:
                self._cleanup_tmp(source)

            return BackfillResult(
                source=source, sucesso=False,
                registros_adicionados=total_adicionados,
                registros_atualizados=total_atualizados,
                from_date=from_date, to_date=to_date,
                duracao_segundos=duracao,
                erro=str(e),
                etapa_falha=etapa_atual,
            )

    def backfill_all(
        self,
        from_date: datetime,
        to_date: datetime,
        sources: Optional[List[str]] = None,
    ) -> List[BackfillResult]:
        if sources is None:
            sources = SOURCES
        results = []
        for source in sources:
            logger.info(f"Backfill {source} [{from_date} → {to_date}]...")
            results.append(self.backfill_source(source, from_date, to_date))
        return results


# =============================================================================
# CLI
# =============================================================================

def _parse_date(s: str, end_of_day: bool = False) -> datetime:
    """Aceita YYYY-MM-DD. Se end_of_day=True, vira 23:59:59.999999 do dia."""
    d = datetime.strptime(s, '%Y-%m-%d')
    if end_of_day:
        d = d.replace(hour=23, minute=59, second=59, microsecond=999999)
    return d


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description='Backfill histórico de .duckdb (idempotente, sem duplicatas)'
    )
    parser.add_argument('--source', type=str, help='Source específico')
    parser.add_argument('--all', action='store_true',
                        help='Todos os sources definidos em duckdb_sync.SOURCES')
    parser.add_argument('--from-date', type=str, required=True,
                        help='Início do período (YYYY-MM-DD, inclusivo)')
    parser.add_argument('--to-date', type=str, required=True,
                        help='Fim do período (YYYY-MM-DD, inclusivo)')
    parser.add_argument('--threads', type=int, default=DUCKDB_THREADS)
    parser.add_argument('--memory-limit', type=str, default=DUCKDB_MEMORY_LIMIT,
                        help="Limite de memoria do DuckDB (ex: '16GB')")
    parser.add_argument('--temp-dir', type=str, default=None,
                        help="Diretorio para spill/temp do DuckDB")

    args = parser.parse_args()

    if not args.source and not args.all:
        parser.error("informe --source SOURCE ou --all")

    from_date = _parse_date(args.from_date, end_of_day=False)
    to_date = _parse_date(args.to_date, end_of_day=True)

    if from_date > to_date:
        parser.error(f"from_date ({from_date}) maior que to_date ({to_date})")

    manager = DuckDBBackfillManager(
        DUCKDB_DIR, DUCKDB_TMP_DIR, PG_CONN, threads=args.threads,
        memory_limit=args.memory_limit, temp_directory=args.temp_dir,
    )

    try:
        print("=" * 80)
        print(f"BACKFILL .duckdb — "
              f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"Período: {from_date} → {to_date}")
        print("=" * 80)

        if args.source:
            r = manager.backfill_source(args.source, from_date, to_date)
            results = [r]
        else:
            results = manager.backfill_all(from_date, to_date)

        print("\n" + "=" * 80)
        print("RESUMO")
        print("=" * 80)

        total = sum(r.registros_adicionados for r in results)
        total_upd = sum(r.registros_atualizados for r in results)
        sucessos = sum(1 for r in results if r.sucesso)
        falhas = sum(1 for r in results if not r.sucesso)

        for r in results:
            status = "✓" if r.sucesso else "✗"
            print(f"  {status} {r.source:<15} "
                  f"+{r.registros_adicionados:>10,} ins, "
                  f"~{r.registros_atualizados:>8,} upd "
                  f"({r.duracao_segundos:.1f}s)")
            if r.erro:
                print(f"      [{r.etapa_falha}] {r.erro}")

        print("-" * 80)
        print(f"Total: +{total:,} inseridos, ~{total_upd:,} atualizados | "
              f"{sucessos} sucessos | {falhas} falhas")
        print("=" * 80)

        sys.exit(0 if falhas == 0 else 1)

    finally:
        manager.close()
