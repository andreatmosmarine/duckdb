#!/usr/bin/env python3

import duckdb
import time
import os
import sys
import shutil
import logging
import logging.handlers
import fcntl
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, List, Iterator
from dataclasses import dataclass
from pathlib import Path
from contextlib import contextmanager

# =============================================================================
# CONFIGURAÇÃO DE LOGGING
# =============================================================================

LOG_DIR = '/work/operacional/db-popula-sources/geracao_duckdb_historico/log_sync'
os.makedirs(LOG_DIR, exist_ok=True)

_log_handler = logging.handlers.RotatingFileHandler(
    os.path.join(LOG_DIR, 'sync.log'),
    mode='a',
    maxBytes=10 * 1024 * 1024,
    backupCount=5,
    encoding='utf-8'
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        _log_handler,
    ]
)
logger = logging.getLogger(__name__)

# =============================================================================
# CONFIGURAÇÃO
# =============================================================================

DUCKDB_DIR = "/work/operacional/db-popula-sources/geracao_duckdb_historico/arquivos_duckdb/"
DUCKDB_TMP_DIR = "/work/operacional/db-popula-sources/geracao_duckdb_historico/arquivos_duckdb_tmp/"
LOCK_DIR = "/work/operacional/db-popula-sources/geracao_duckdb_historico/locks/"
PG_CONN = "postgresql://atmosmarine:ZypZhjUFDes2@localhost:5430/postgres"

SOURCES = [
    "SIMCOSTA", "METAR", "OCEANPACT",
    "ATMOSMARINE", "PNBOIA", "WUNDER", "INMET", "CEMADEN", "SIMAGRO"
]

MAX_CACHE_AGE_MINUTES = 5
DUCKDB_THREADS = 4
# Limite de memória do DuckDB durante o sync. Sem isso, sources grandes (INMET)
# materializam janelas inteiras do PG via postgres_scanner e estouram a RAM.
# Override por ambiente: DUCKDB_MEMORY_LIMIT=12GB.
DUCKDB_MEMORY_LIMIT = os.environ.get("DUCKDB_MEMORY_LIMIT", "18GB")
# Diretório de spill para quando a operação não cabe em memória.
DUCKDB_TEMP_DIR = os.path.join(DUCKDB_TMP_DIR, "temp_spill")
# Janela máxima de tempo processada em UMA transação. Quando o gap entre
# ultimo_local e o presente é maior que isso, o sync quebra em N chunks
# para evitar OOM (problema clássico do INMET após período sem sync).
# Override por ambiente: SYNC_CHUNK_HOURS=2.
SYNC_CHUNK_HOURS = int(os.environ.get("SYNC_CHUNK_HOURS", "1"))
# Por padrão, não fazemos SELECT MAX(timestamp_utc) no PostgreSQL antes do
# sync. Em sources grandes como CEMADEN, esse pré-check pode ficar minutos
# preso antes de aparecer qualquer progresso no log. Se quiser reativar a
# janela limitada pelo MAX do PG, use SYNC_USE_PG_MAX_HORIZON=1.
SYNC_USE_PG_MAX_HORIZON = (
    os.environ.get("SYNC_USE_PG_MAX_HORIZON", "0").lower()
    in ("1", "true", "yes", "on")
)
# Margem futura usada quando não há pre-check do MAX(timestamp_utc) no PG.
# Cobre pequenos clock skews sem gerar 24h de chunks vazios a cada cron.
SYNC_FUTURE_MARGIN_HOURS = int(os.environ.get("SYNC_FUTURE_MARGIN_HOURS", "1"))

os.makedirs(DUCKDB_DIR, exist_ok=True)
os.makedirs(DUCKDB_TMP_DIR, exist_ok=True)
os.makedirs(DUCKDB_TEMP_DIR, exist_ok=True)
os.makedirs(LOCK_DIR, exist_ok=True)

# os.replace() só é atômico dentro do mesmo filesystem.
_dev_final = os.stat(DUCKDB_DIR).st_dev
_dev_tmp = os.stat(DUCKDB_TMP_DIR).st_dev
if _dev_final != _dev_tmp:
    raise RuntimeError(
        f"DUCKDB_DIR e DUCKDB_TMP_DIR devem estar no mesmo filesystem. "
        f"DUCKDB_DIR device={_dev_final}, DUCKDB_TMP_DIR device={_dev_tmp}"
    )


# =============================================================================
# LOCK POR ARQUIVO
# =============================================================================

@contextmanager
def file_lock(lock_path: str, source: str) -> Iterator[bool]:
    """Lock exclusivo por source usando fcntl (evita cron sobreposto)."""
    fd = None
    acquired = False
    try:
        # Mantém o lockfile como âncora no filesystem sem truncar/conteúdo.
        fd = open(lock_path, "a")
        try:
            fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except (BlockingIOError, OSError):
            acquired = False

        yield acquired
    finally:
        if fd is not None:
            if acquired:
                try:
                    fcntl.flock(fd.fileno(), fcntl.LOCK_UN)
                except Exception:
                    pass
            try:
                fd.close()
            except Exception:
                pass


# =============================================================================
# ESTRUTURAS DE DADOS
# =============================================================================

@dataclass
class SyncResult:
    source: str
    sucesso: bool
    registros_novos: int
    ultimo_timestamp_antes: Optional[datetime]
    ultimo_timestamp_depois: Optional[datetime]
    duracao_segundos: float
    tamanho_mb: float = 0.0
    registros_atualizados: int = 0
    erro: Optional[str] = None
    etapa_falha: Optional[str] = None
    high_water_mark: Optional[datetime] = None


# =============================================================================
# CLASSE DE SINCRONIZAÇÃO
# =============================================================================

class DuckDBSyncManager:

    def __init__(
        self,
        duckdb_dir: str,
        duckdb_tmp_dir: str,
        pg_conn: str,
        threads: int = DUCKDB_THREADS,
    ):
        self.duckdb_dir = Path(duckdb_dir)
        self.duckdb_tmp_dir = Path(duckdb_tmp_dir)
        self.pg_conn = pg_conn
        self.threads = threads
        self._pg_con = None

    # ---------- Conexões ----------

    def _get_pg_connection(self) -> duckdb.DuckDBPyConnection:
        if self._pg_con is None:
            self._pg_con = duckdb.connect()
            self._pg_con.execute(f"PRAGMA threads={self.threads}")
            self._pg_con.execute("INSTALL postgres; LOAD postgres;")
            self._pg_con.execute(
                f"ATTACH '{self.pg_conn}' AS pg (TYPE POSTGRES, READ_ONLY)"
            )
        return self._pg_con

    # ---------- Caminhos ----------

    def _get_duckdb_path(self, source: str) -> Path:
        return self.duckdb_dir / f"dados_{source.lower()}.duckdb"

    def _get_duckdb_tmp_path(self, source: str) -> Path:
        return self.duckdb_tmp_dir / f"dados_{source.lower()}_staging.duckdb"

    def _get_wal_path(self, duckdb_path: Path) -> Path:
        """Concatenação explícita — NÃO with_suffix (que substitui o sufixo)."""
        return Path(str(duckdb_path) + ".wal")

    def _get_lock_path(self, source: str) -> str:
        return os.path.join(LOCK_DIR, f"sync_{source.lower()}.lock")

    # ---------- Metadados Postgres ----------

    def _get_station_ids(self, source: str) -> List[int]:
        pg_con = self._get_pg_connection()
        estacoes = pg_con.execute(
            'SELECT id FROM pg.public."STATION" WHERE source = ?',
            [source]
        ).fetchall()
        return [int(e[0]) for e in estacoes]

    # ---------- Shadow Update: operações de arquivo ----------

    def _copy_to_tmp(self, source: str) -> bool:
        src_path = self._get_duckdb_path(source)
        tmp_path = self._get_duckdb_tmp_path(source)
        src_wal = self._get_wal_path(src_path)
        tmp_wal = self._get_wal_path(tmp_path)

        if not src_path.exists():
            logger.warning(f"{source}: arquivo original não encontrado")
            return False

        logger.info(f"{source}: limpando tmp anterior...")
        self._cleanup_tmp(source)

        # Verifique se limpeza foi bem-sucedida
        if tmp_path.exists():
            logger.error(f"{source}: falha ao remover tmp anterior: {tmp_path.stat().st_size / (1024*1024):.1f} MB ainda presente")
            return False

        tamanho_mb = src_path.stat().st_size / (1024 * 1024)
        logger.info(f"{source}: copiando {tamanho_mb:.1f} MB para tmp...")

        try:
            # Usa `cp` do sistema — mais robusto que shutil.copy2/copyfile para
            # arquivos grandes. Preserva metadados sem depender de xattrs.
            import subprocess
            expected_size = src_path.stat().st_size
            result = subprocess.run(
                ['cp', '--no-preserve=xattr,context', str(src_path), str(tmp_path)],
                capture_output=True, text=True, check=False
            )
            if result.returncode != 0:
                raise RuntimeError(f"cp falhou (rc={result.returncode}): {result.stderr.strip()}")

            # Verifica integridade por tamanho
            if not tmp_path.exists():
                raise RuntimeError("tmp_path não existe após cp")
            actual_size = tmp_path.stat().st_size
            if actual_size != expected_size:
                raise RuntimeError(
                    f"tamanho divergente após cp: esperado={expected_size:,} bytes, "
                    f"obtido={actual_size:,} bytes"
                )
            logger.info(f"{source}: arquivo copiado com sucesso ({actual_size / (1024*1024):.1f} MB)")
        except Exception as e:
            logger.error(f"{source}: erro ao copiar: {e}")
            logger.error(f"{source}: src existe? {src_path.exists()}")
            logger.error(f"{source}: espaço livre: {os.statvfs(self.duckdb_tmp_dir).f_bavail * os.statvfs(self.duckdb_tmp_dir).f_frsize / (1024**3):.1f} GB")
            if tmp_path.exists():
                tmp_path.unlink()
            return False

        if src_wal.exists():
            logger.info(f"{source}: copiando WAL associado...")
            subprocess.run(
                ['cp', '--no-preserve=xattr,context', str(src_wal), str(tmp_wal)],
                check=True
            )

        return True

    def _atomic_replace(self, source: str) -> bool:
        src_path = self._get_duckdb_path(source)
        tmp_path = self._get_duckdb_tmp_path(source)
        src_wal = self._get_wal_path(src_path)

        if not tmp_path.exists():
            logger.error(f"{source}: arquivo tmp não encontrado")
            return False

        try:
            tmp_wal = self._get_wal_path(tmp_path)

            # Remove WAL antigo do destino antes de substituir
            if src_wal.exists():
                src_wal.unlink()

            os.replace(tmp_path, src_path)
            logger.info(f"{source}: arquivo principal substituído atomicamente")

            # Se há WAL novo no tmp, move junto (dados ainda não checkpointados)
            if tmp_wal.exists():
                os.replace(tmp_wal, src_wal)
                logger.info(f"{source}: WAL movido junto com arquivo principal")

            return True
        except Exception as e:
            logger.error(f"{source}: erro ao substituir arquivo: {e}")
            return False

    def _cleanup_tmp(self, source: str):
        tmp_path = self._get_duckdb_tmp_path(source)
        tmp_wal = self._get_wal_path(tmp_path)

        for p in (tmp_path, tmp_wal):
            if p.exists():
                try:
                    logger.info(f"{source}: removendo {p.name} ({p.stat().st_size / (1024*1024):.1f} MB)")
                    p.unlink()
                    logger.info(f"{source}: {p.name} removido")
                except OSError as e:
                    logger.error(f"{source}: falha ao remover {p.name}: {e} (errno={e.errno})")

    def _validate_tmp(self, source: str, min_count: int) -> bool:
        tmp_path = self._get_duckdb_tmp_path(source)
        tmp_wal = self._get_wal_path(tmp_path)

        # Diagnóstico detalhado
        logger.info(f"{source}: _validate_tmp chamado com tmp_path={tmp_path}")
        logger.info(f"{source}: arquivos em DUCKDB_TMP_DIR: {list(self.duckdb_tmp_dir.glob('*'))}")

        if not tmp_path.exists():
            logger.error(f"{source}: validação falhou — tmp não existe: {tmp_path}")
            logger.error(f"{source}: conteúdo de {self.duckdb_tmp_dir}:")
            try:
                for item in self.duckdb_tmp_dir.iterdir():
                    logger.error(f"  - {item.name} ({item.stat().st_size / (1024*1024):.1f} MB)")
            except Exception as e:
                logger.error(f"  Erro ao listar: {e}")
            return False

        if tmp_wal.exists() and tmp_wal.stat().st_size > 0:
            logger.warning(
                f"{source}: WAL residual no tmp ({tmp_wal.stat().st_size} bytes)"
            )

        try:
            con = duckdb.connect(str(tmp_path), read_only=True)
            try:
                count = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]
                if count < min_count:
                    logger.error(
                        f"{source}: validação falhou — esperado >= {min_count:,}, "
                        f"encontrado {count:,}"
                    )
                    return False
                logger.info(f"{source}: validação OK — {count:,} registros")
                return True
            finally:
                con.close()
        except Exception as e:
            logger.error(f"{source}: validação falhou — {e}")
            return False

    # ---------- High-water mark (metadados para o Metabase) ----------

    def _ensure_metadata_table(self, con: duckdb.DuckDBPyConnection):
        """
        Cria tabela SYNC_METADATA que guarda o high-water mark.

        A view do Metabase consulta essa tabela para descobrir o ponto de corte
        entre .duckdb (cold) e postgres_scanner (hot).

        Schema:
            key: identificador ('high_water_mark', 'last_sync_at', etc.)
            value_ts: timestamp (para marcos temporais)
            value_text: texto (para outros metadados)
            updated_at: quando este registro foi escrito
        """
        con.execute("""
            CREATE TABLE IF NOT EXISTS SYNC_METADATA (
                key VARCHAR PRIMARY KEY,
                value_ts TIMESTAMP,
                value_text VARCHAR,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

    def _update_high_water_mark(
        self,
        con: duckdb.DuckDBPyConnection,
        high_water: datetime,
    ):
        """
        Atualiza o high-water mark.

        Esse é o último timestamp para o qual temos certeza de que TODOS os dados
        estão no .duckdb. A view do Metabase usa (high_water - margem) como cutoff.

        Para ser estritamente conservador, usamos o MIN(timestamp_utc) entre:
            - MAX(timestamp_utc) local (o dado mais recente que pegamos)
            - MAX(timestamp_utc) do Postgres no momento do INSERT (teto do snapshot)
        Na prática, o primeiro é suficiente porque o sync pega tudo > ultimo_local.
        """
        con.execute("""
            INSERT INTO SYNC_METADATA (key, value_ts, value_text, updated_at)
            VALUES ('high_water_mark', ?, NULL, CURRENT_TIMESTAMP)
            ON CONFLICT (key) DO UPDATE SET
                value_ts = EXCLUDED.value_ts,
                updated_at = EXCLUDED.updated_at
        """, [high_water])

        con.execute("""
            INSERT INTO SYNC_METADATA (key, value_ts, value_text, updated_at)
            VALUES ('last_sync_at', CURRENT_TIMESTAMP, NULL, CURRENT_TIMESTAMP)
            ON CONFLICT (key) DO UPDATE SET
                value_ts = EXCLUDED.value_ts,
                updated_at = EXCLUDED.updated_at
        """)

    def get_high_water_mark(self, source: str) -> Optional[datetime]:
        """Lê o high-water mark atual do arquivo (para diagnóstico)."""
        db_path = self._get_duckdb_path(source)
        if not db_path.exists():
            return None

        try:
            con = duckdb.connect(str(db_path), read_only=True)
            try:
                # Verifica se a tabela existe
                tables = con.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_name = 'SYNC_METADATA'"
                ).fetchone()
                if not tables:
                    return None

                result = con.execute(
                    "SELECT value_ts FROM SYNC_METADATA "
                    "WHERE key = 'high_water_mark'"
                ).fetchone()
                return result[0] if result else None
            finally:
                con.close()
        except Exception as e:
            logger.error(f"{source}: erro ao ler high-water mark: {e}")
            return None

    # ---------- Leitura de timestamps ----------

    def get_ultimo_timestamp(
        self,
        source: str,
        use_tmp: bool = False,
    ) -> Optional[datetime]:
        db_path = (self._get_duckdb_tmp_path(source) if use_tmp
                   else self._get_duckdb_path(source))

        if not db_path.exists():
            return None

        try:
            con = duckdb.connect(str(db_path), read_only=True)
            try:
                result = con.execute(
                    "SELECT MAX(timestamp_utc) FROM OBSERVATION"
                ).fetchone()
                return result[0] if result and result[0] else None
            finally:
                con.close()
        except Exception as e:
            logger.error(f"{source}: erro ao ler timestamp: {e}")
            return None

    def get_ultimo_timestamp_postgresql(self, source: str) -> Optional[datetime]:
        pg_con = self._get_pg_connection()
        ids_source = self._get_station_ids(source)
        if not ids_source:
            return None
        placeholders = ",".join(["?"] * len(ids_source))
        result = pg_con.execute(
            f'SELECT MAX(timestamp_utc) FROM pg.public."OBSERVATION" '
            f'WHERE id_station IN ({placeholders})',
            ids_source
        ).fetchone()
        return result[0] if result and result[0] else None

    def verificar_status(self, source: str) -> Dict:
        ultimo_local = self.get_ultimo_timestamp(source)
        ultimo_pg = self.get_ultimo_timestamp_postgresql(source)
        high_water = self.get_high_water_mark(source)

        db_path = self._get_duckdb_path(source)
        tamanho_mb = db_path.stat().st_size / (1024 * 1024) if db_path.exists() else 0

        atraso = None
        if ultimo_local and ultimo_pg:
            atraso = ultimo_pg - ultimo_local

        if ultimo_local is None:
            status = "SEM_DADOS"
        elif atraso and atraso > timedelta(minutes=MAX_CACHE_AGE_MINUTES):
            status = "DESATUALIZADO"
        else:
            status = "ATUALIZADO"

        return {
            "source": source,
            "arquivo": str(db_path),
            "tamanho_mb": round(tamanho_mb, 2),
            "ultimo_local": ultimo_local,
            "ultimo_postgresql": ultimo_pg,
            "high_water_mark": high_water,
            "atraso": str(atraso) if atraso else None,
            "status": status
        }

    # ---------- Sync principal ----------

    def _build_sync_chunks(
        self,
        cutoff: datetime,
        end_horizon: Optional[datetime] = None,
        chunk_hours: int = None,
        max_chunks: int = 500,
    ) -> List[tuple]:
        """
        Quebra [cutoff, end_horizon) em chunks fechados de chunk_hours.

        Cada chunk é uma tupla (inicio, fim) com fim EXCLUSIVO. Quando o
        chamador não informa end_horizon, usamos now + SYNC_FUTURE_MARGIN_HOURS
        para cobrir dado recente sem depender de um SELECT MAX(timestamp_utc)
        prévio no PostgreSQL.

        Caso normal do cron (gap de minutos): 1 chunk só.
        Recovery (gap de horas/dias): N chunks pequenos, evita OOM.
        """
        if chunk_hours is None:
            chunk_hours = SYNC_CHUNK_HOURS

        # naive UTC, alinhado com OBSERVATION.timestamp_utc (sem tzinfo).
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        if end_horizon is None:
            end_horizon = now + timedelta(hours=SYNC_FUTURE_MARGIN_HOURS)
        if end_horizon <= cutoff:
            end_horizon = cutoff + timedelta(microseconds=1)
        chunk_delta = timedelta(hours=chunk_hours)

        chunks: List[tuple] = []
        cursor = cutoff

        # Chunks históricos: do cutoff até ~chunk_hours antes do limite.
        while (
            cursor < end_horizon - chunk_delta
            and len(chunks) < max_chunks - 1
        ):
            chunk_end = cursor + chunk_delta
            chunks.append((cursor, chunk_end))
            cursor = chunk_end

        # Último chunk: cobre o restante até end_horizon.
        chunks.append((cursor, end_horizon))
        return chunks

    def sync_source(
        self,
        source: str,
        from_date: Optional[datetime] = None
    ) -> SyncResult:
        """
        Shadow Update em 6 etapas:
            1. COPY         — .duckdb + .wal → tmp
            2. UPDATE       — UPDATE + INSERT-NOT-EXISTS em N chunks de
                              SYNC_CHUNK_HOURS, cada chunk em sua própria
                              transação (progresso parcial preservado).
                              Cada chunk materializa o PG em TEMP TABLE
                              `chunk_pg` antes do UPDATE+INSERT locais.
            3. METADATA     — atualiza high_water_mark na SYNC_METADATA
            4. CHECKPOINT   — fechamento da conexão (checkpoint implícito)
            5. VALIDATE     — abre tmp read-only, confere count
            6. REPLACE      — os.replace atômico
        """
        start_time = time.time()
        etapa_atual = "init"

        db_path = self._get_duckdb_path(source)
        if not db_path.exists():
            return SyncResult(
                source=source, sucesso=False, registros_novos=0,
                ultimo_timestamp_antes=None, ultimo_timestamp_depois=None,
                duracao_segundos=time.time() - start_time,
                erro=f"Arquivo não encontrado: {db_path}. "
                     f"Execute duckdb_historico.py primeiro.",
                etapa_falha="precheck"
            )

        ultimo_local = self.get_ultimo_timestamp(source)
        if ultimo_local is None:
            return SyncResult(
                source=source, sucesso=False, registros_novos=0,
                ultimo_timestamp_antes=None, ultimo_timestamp_depois=None,
                duracao_segundos=time.time() - start_time,
                erro="Sem dados anteriores. Execute duckdb_historico.py primeiro.",
                etapa_falha="precheck"
            )

        ids_source = self._get_station_ids(source)
        if not ids_source:
            return SyncResult(
                source=source, sucesso=False, registros_novos=0,
                ultimo_timestamp_antes=ultimo_local,
                ultimo_timestamp_depois=ultimo_local,
                duracao_segundos=time.time() - start_time,
                erro="Nenhuma estação encontrada para este source",
                etapa_falha="precheck"
            )

        lock_path = self._get_lock_path(source)
        tmp_path = self._get_duckdb_tmp_path(source)
        con = None
        lock_acquired = False

        try:
            with file_lock(lock_path, source) as acquired:
                lock_acquired = acquired
                if not acquired:
                    msg = (
                        f"{source}: outra instância do sync já está rodando "
                        f"(lock: {lock_path})"
                    )
                    logger.warning(msg)
                    return SyncResult(
                        source=source, sucesso=False, registros_novos=0,
                        ultimo_timestamp_antes=ultimo_local,
                        ultimo_timestamp_depois=ultimo_local,
                        duracao_segundos=time.time() - start_time,
                        erro=msg,
                        etapa_falha="lock"
                    )

                placeholders = ",".join(["?"] * len(ids_source))
                ultimo_pg = None
                if SYNC_USE_PG_MAX_HORIZON:
                    logger.info(
                        f"{source}: calculando ultimo_pg no PostgreSQL "
                        f"(SYNC_USE_PG_MAX_HORIZON=1)..."
                    )
                    pg_con = self._get_pg_connection()
                    ultimo_pg = pg_con.execute(
                        f'SELECT MAX(timestamp_utc) FROM pg.public."OBSERVATION" '
                        f'WHERE id_station IN ({placeholders})',
                        ids_source,
                    ).fetchone()[0]
                    if ultimo_pg is not None and ultimo_pg.tzinfo is not None:
                        ultimo_pg = (
                            ultimo_pg.astimezone(timezone.utc).replace(tzinfo=None)
                        )

                # ===== ETAPA 1: COPY =====
                etapa_atual = "copy"
                logger.info(f"{source}: [1/6] Copiando para tmp...")
                if not self._copy_to_tmp(source):
                    raise Exception("Falha ao copiar para tmp")

                # ===== ETAPA 2: UPDATE =====
                etapa_atual = "update"
                logger.info(f"{source}: [2/6] Atualizando tmp...")

                con = duckdb.connect(str(tmp_path))
                con.execute(f"PRAGMA threads={self.threads}")
                # Guardas de memória — evitam OOM com janelas grandes do PG via
                # postgres_scanner. Mesmo conjunto de pragmas usado no backfill.
                con.execute("SET preserve_insertion_order=false")
                con.execute(f"PRAGMA temp_directory='{DUCKDB_TEMP_DIR}'")
                con.execute(f"SET memory_limit='{DUCKDB_MEMORY_LIMIT}'")
                con.execute("INSTALL postgres; LOAD postgres;")
                con.execute(
                    f"ATTACH '{self.pg_conn}' AS pg (TYPE POSTGRES, READ_ONLY)"
                )

                # NÃO criamos UNIQUE INDEX no sync. Em sources legados onde o
                # índice falta (ex.: INMET, 611M linhas), CREATE UNIQUE INDEX
                # IF NOT EXISTS começa a construir o índice e estoura a memória
                # antes mesmo do upsert. O upsert atual (UPDATE + INSERT-NOT-
                # EXISTS) usa anti-join e NÃO depende de unicidade no DB.
                # Arquivos novos criados pelo historico_duckdb.py já vêm com o
                # índice. Para adicioná-lo em arquivos legados, faça offline:
                #   duckdb arquivos_duckdb/dados_inmet.duckdb
                #   SET memory_limit='40GB';
                #   CREATE UNIQUE INDEX idx_obs_natural_key
                #     ON OBSERVATION(id_station, id_variable, timestamp_utc);
                # Diagnóstico opcional — só loga se está faltando.
                idx_existe = con.execute("""
                    SELECT COUNT(*) FROM duckdb_indexes()
                    WHERE table_name = 'OBSERVATION'
                      AND index_name = 'idx_obs_natural_key'
                """).fetchone()[0]
                if not idx_existe:
                    logger.info(
                        f"{source}: idx_obs_natural_key ausente "
                        f"(upsert via anti-join não depende dele)"
                    )

                count_antes = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]

                cutoff = from_date if from_date is not None else ultimo_local
                end_horizon = None
                if SYNC_USE_PG_MAX_HORIZON and ultimo_pg is not None:
                    end_horizon = ultimo_pg + timedelta(microseconds=1)
                    if end_horizon <= cutoff:
                        end_horizon = cutoff + timedelta(microseconds=1)

                if end_horizon is None:
                    logger.info(
                        f"{source}: sync incremental a partir de {cutoff} "
                        f"sem pre-check ultimo_pg no PostgreSQL"
                    )
                else:
                    logger.info(
                        f"{source}: sync incremental a partir de {cutoff} "
                        f"até {end_horizon} (ultimo_pg={ultimo_pg})"
                    )

                # Quebra a janela em chunks de SYNC_CHUNK_HOURS — caso normal
                # do cron (gap de minutos) gera 1 chunk só; recovery longo
                # (gap de horas/dias) gera N chunks pequenos para evitar OOM.
                chunks = self._build_sync_chunks(
                    cutoff,
                    end_horizon=end_horizon,
                )
                if len(chunks) > 1:
                    logger.info(
                        f"{source}: janela longa — {len(chunks)} chunks de "
                        f"até {SYNC_CHUNK_HOURS}h cada "
                        f"(cutoff={cutoff}, fim={end_horizon})"
                    )

                total_inserted_chunks = 0
                total_updated_chunks = 0
                count_corrente = count_antes
                chunks_completados = 0
                ultimo_erro: Optional[Exception] = None

                # Cada chunk em sua própria transação: se um falhar, os
                # anteriores ficam committed e o próximo sync retoma a
                # partir do MAX(timestamp_utc) atualizado.
                for i, (c_inicio, c_fim) in enumerate(chunks, 1):
                    if len(chunks) > 1:
                        logger.info(
                            f"{source}: chunk {i}/{len(chunks)} "
                            f"[{c_inicio} → {c_fim})..."
                        )
                    chunk_start_t = time.time()
                    con.execute("BEGIN TRANSACTION")
                    try:
                        # Materializa o chunk do PG UMA ÚNICA vez como TEMP
                        # TABLE local. Mesmo padrão do backfill — paga 1 scan
                        # PG e roda UPDATE+INSERT 100% locais.
                        #
                        # Sem isso, o JOIN federado dentro de DML estoura RAM
                        # em janelas grandes (recovery longo de INMET/CEMADEN).
                        # QUALIFY protege contra duplicatas acidentais na
                        # chave natural do PG antes do INSERT.
                        con.execute(f"""
                            CREATE OR REPLACE TEMP TABLE chunk_pg AS
                            SELECT id, id_station, id_variable,
                                   timestamp_utc, value
                            FROM pg.public."OBSERVATION"
                            WHERE id_station IN ({placeholders})
                              AND timestamp_utc >= ?
                              AND timestamp_utc <  ?
                            QUALIFY ROW_NUMBER() OVER (
                                PARTITION BY id_station, id_variable,
                                             timestamp_utc
                                ORDER BY id DESC
                            ) = 1
                        """, ids_source + [c_inicio, c_fim])

                        # Conta UPDATEs usando só dados locais/materializados.
                        # DuckDB 1.4.x retorna rowcount = -1 para DML, então
                        # não dá para depender do cursor do UPDATE.
                        n_upd_chunk = con.execute("""
                            SELECT COUNT(*)
                            FROM OBSERVATION o
                            JOIN chunk_pg pg_obs
                              ON o.id_station = pg_obs.id_station
                             AND o.id_variable = pg_obs.id_variable
                             AND o.timestamp_utc = pg_obs.timestamp_utc
                            WHERE o.timestamp_utc >= ?
                              AND o.timestamp_utc <  ?
                              AND o.value IS DISTINCT FROM pg_obs.value
                        """, [c_inicio, c_fim]).fetchone()[0]

                        # Atualiza valores divergentes e alinha o id ao PG.
                        if n_upd_chunk:
                            con.execute("""
                                UPDATE OBSERVATION o
                                SET value = pg_obs.value,
                                    id = pg_obs.id
                                FROM chunk_pg pg_obs
                                WHERE o.id_station = pg_obs.id_station
                                  AND o.id_variable = pg_obs.id_variable
                                  AND o.timestamp_utc = pg_obs.timestamp_utc
                                  AND o.timestamp_utc >= ?
                                  AND o.timestamp_utc <  ?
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
                        chunks_completados += 1
                        n_ins_chunk = count_apos_chunk - count_corrente
                        count_corrente = count_apos_chunk
                        total_inserted_chunks += n_ins_chunk
                        total_updated_chunks += n_upd_chunk

                        logger.info(
                            f"{source}: chunk {i}/{len(chunks)} OK em "
                            f"{time.time() - chunk_start_t:.1f}s "
                            f"(+{n_ins_chunk:,} ins, "
                            f"~{n_upd_chunk:,} upd)"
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
                        try:
                            con.execute("DROP TABLE IF EXISTS chunk_pg")
                        except Exception:
                            pass
                        ultimo_erro = e
                        break

                if chunks_completados == 0:
                    # Nenhum chunk progrediu — abortar o Shadow Update
                    # inteiro para preservar o arquivo de produção.
                    raise ultimo_erro if ultimo_erro else Exception(
                        "Nenhum chunk processado"
                    )

                count_depois = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]
                diff_count = count_depois - count_antes
                if diff_count != total_inserted_chunks:
                    logger.warning(
                        f"{source}: divergência de contagem — "
                        f"COUNT(*) cresceu {diff_count:,}, mas a soma "
                        f"por chunk foi {total_inserted_chunks:,}"
                    )
                    registros_novos = diff_count
                else:
                    registros_novos = total_inserted_chunks
                registros_atualizados = total_updated_chunks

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

                ultimo_depois = con.execute(
                    "SELECT MAX(timestamp_utc) FROM OBSERVATION"
                ).fetchone()[0]

                count_final = con.execute(
                    "SELECT COUNT(*) FROM OBSERVATION"
                ).fetchone()[0]

                # ===== ETAPA 3: METADATA =====
                etapa_atual = "metadata"
                logger.info(f"{source}: [3/6] Atualizando high-water mark...")
                con.execute("BEGIN TRANSACTION")
                try:
                    logger.info(f"{source}: criando SYNC_METADATA...")
                    self._ensure_metadata_table(con)
                    # high_water_mark = último timestamp que efetivamente entrou
                    # no .duckdb. A view do Metabase subtrai uma margem disso.
                    if ultimo_depois is not None:
                        logger.info(f"{source}: atualizando high_water_mark para {ultimo_depois}")
                        self._update_high_water_mark(con, ultimo_depois)
                        logger.info(f"{source}: high_water_mark atualizado")
                    logger.info(f"{source}: COMMIT metadata...")
                    con.execute("COMMIT")
                    logger.info(f"{source}: metadata commitado com sucesso")
                except Exception as e:
                    logger.error(f"{source}: erro em metadata: {e}")
                    try:
                        con.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise

                # ===== ETAPA 4: CLOSE (checkpoint implícito) =====
                etapa_atual = "checkpoint"
                logger.info(f"{source}: [4/6] Fechando conexão (checkpoint implícito)...")
                con.close()
                con = None

                # Inventário completo do diretório tmp após close
                tmp_wal          = self._get_wal_path(tmp_path)
                duckdb_internal  = Path(str(tmp_path) + ".tmp")  # arquivo interno do DuckDB durante checkpoint
                all_tmp_files    = sorted(self.duckdb_tmp_dir.glob(f"dados_{source.lower()}*"))
                logger.info(f"{source}: arquivos em tmp após close: {[f.name for f in all_tmp_files]}")

                if tmp_path.exists():
                    logger.info(f"{source}: arquivo tmp intacto: {tmp_path.stat().st_size / (1024*1024):.1f} MB")
                elif duckdb_internal.exists():
                    # DuckDB criou o checkpoint em <path>.tmp mas não conseguiu renomear
                    # para o caminho final. Fazemos o rename manualmente.
                    logger.warning(
                        f"{source}: DuckDB deixou checkpoint em {duckdb_internal.name} "
                        f"({duckdb_internal.stat().st_size / (1024*1024):.1f} MB) — renomeando..."
                    )
                    os.replace(duckdb_internal, tmp_path)
                    logger.info(f"{source}: recuperado — arquivo tmp restaurado")
                elif tmp_wal.exists():
                    logger.warning(f"{source}: apenas WAL presente ({tmp_wal.stat().st_size} bytes), sem arquivo principal")
                else:
                    raise Exception(
                        f"tmp desapareceu após con.close(). "
                        f"Arquivos encontrados: {[f.name for f in all_tmp_files]}"
                    )

                # ===== ETAPA 5: VALIDATE =====
                etapa_atual = "validate"
                logger.info(f"{source}: [5/6] Validando tmp...")
                if not self._validate_tmp(source, min_count=count_final):
                    raise Exception("Validação do tmp falhou")

                # ===== ETAPA 6: REPLACE =====
                etapa_atual = "replace"
                logger.info(f"{source}: [6/6] Substituindo arquivo original...")
                if not self._atomic_replace(source):
                    raise Exception("Falha ao substituir arquivo")

                tamanho_mb = db_path.stat().st_size / (1024 * 1024)
                duracao = time.time() - start_time
                logger.info(
                    f"{source}: ✓ +{registros_novos:,} inseridos, "
                    f"~{registros_atualizados:,} atualizados em {duracao:.1f}s "
                    f"(arquivo: {tamanho_mb:.1f} MB, HWM: {ultimo_depois})"
                )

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

        except Exception as e:
            duracao = time.time() - start_time
            logger.error(f"{source}: ✗ Erro na etapa '{etapa_atual}': {e}")

            if con is not None:
                try:
                    con.execute("ROLLBACK")
                except Exception:
                    pass
                try:
                    con.execute("DROP TABLE IF EXISTS chunk_pg")
                except Exception:
                    pass
                try:
                    con.close()
                except Exception:
                    pass

            if lock_acquired:
                self._cleanup_tmp(source)

            return SyncResult(
                source=source, sucesso=False, registros_novos=0,
                ultimo_timestamp_antes=ultimo_local,
                ultimo_timestamp_depois=ultimo_local,
                duracao_segundos=duracao,
                erro=str(e),
                etapa_falha=etapa_atual
            )

    def sync_all(
        self,
        sources: List[str] = None,
        from_date: Optional[datetime] = None
    ) -> List[SyncResult]:
        if sources is None:
            sources = SOURCES
        resultados = []
        for source in sources:
            logger.info(f"Sincronizando {source}...")
            resultados.append(self.sync_source(source, from_date=from_date))
        return resultados

    def atualizar_dimensoes(self, source: str):
        """Atualiza STATION/VARIABLE/UNIT usando Shadow Update."""
        db_path = self._get_duckdb_path(source)
        if not db_path.exists():
            logger.warning(f"{source}: arquivo não encontrado")
            return

        lock_path = self._get_lock_path(source)
        tmp_path = self._get_duckdb_tmp_path(source)
        lock_acquired = False

        try:
            with file_lock(lock_path, source) as acquired:
                lock_acquired = acquired
                if not acquired:
                    logger.warning(
                        f"{source}: outra instância já está atualizando dimensões "
                        f"(lock: {lock_path})"
                    )
                    return

                if not self._copy_to_tmp(source):
                    return

                con = duckdb.connect(str(tmp_path))
                try:
                    con.execute(f"PRAGMA threads={self.threads}")
                    con.execute("INSTALL postgres; LOAD postgres;")
                    con.execute(
                        f"ATTACH '{self.pg_conn}' AS pg (TYPE POSTGRES, READ_ONLY)"
                    )

                    for tabela in ["STATION", "VARIABLE", "UNIT"]:
                        logger.info(f"{source}: atualizando {tabela}...")
                        con.execute(f'''
                            CREATE OR REPLACE TABLE {tabela} AS
                            SELECT * FROM pg.public."{tabela}"
                        ''')

                    con.execute("FORCE CHECKPOINT")
                finally:
                    con.close()

                if not self._atomic_replace(source):
                    logger.error(f"{source}: falha ao substituir (dimensões)")
                    self._cleanup_tmp(source)
                    return

                logger.info(f"{source}: dimensões atualizadas")

        except Exception as e:
            logger.error(f"{source}: erro ao atualizar dimensões: {e}")
            if lock_acquired:
                self._cleanup_tmp(source)

    def gerar_relatorio(self) -> str:
        linhas = []
        linhas.append("=" * 120)
        linhas.append(
            f"RELATÓRIO DE SINCRONIZAÇÃO - "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        )
        linhas.append("=" * 120)
        linhas.append("")
        linhas.append(
            f"{'SOURCE':<13} {'STATUS':<14} {'ÚLTIMO LOCAL':<20} "
            f"{'HIGH-WATER MARK':<20} {'ÚLTIMO PG':<20} {'ATRASO':<14} {'TAMANHO':<10}"
        )
        linhas.append("-" * 120)

        for source in SOURCES:
            status = self.verificar_status(source)
            ultimo_local = (status['ultimo_local'].strftime('%Y-%m-%d %H:%M')
                            if status['ultimo_local'] else 'N/A')
            hwm = (status['high_water_mark'].strftime('%Y-%m-%d %H:%M')
                   if status['high_water_mark'] else 'N/A')
            ultimo_pg = (status['ultimo_postgresql'].strftime('%Y-%m-%d %H:%M')
                         if status['ultimo_postgresql'] else 'N/A')
            linhas.append(
                f"{status['source']:<13} "
                f"{status['status']:<14} "
                f"{ultimo_local:<20} "
                f"{hwm:<20} "
                f"{ultimo_pg:<20} "
                f"{status['atraso'] or 'N/A':<14} "
                f"{status['tamanho_mb']:.1f} MB"
            )
        linhas.append("=" * 120)
        return "\n".join(linhas)

    def close(self):
        if self._pg_con:
            self._pg_con.close()
            self._pg_con = None


# =============================================================================
# FUNÇÕES PARA AIRFLOW
# =============================================================================

def sync_source_task(source: str) -> Dict:
    manager = DuckDBSyncManager(DUCKDB_DIR, DUCKDB_TMP_DIR, PG_CONN)
    try:
        r = manager.sync_source(source)
        return {
            "source": r.source,
            "sucesso": r.sucesso,
            "registros_novos": r.registros_novos,
            "registros_atualizados": r.registros_atualizados,
            "duracao": r.duracao_segundos,
            "high_water_mark": r.high_water_mark.isoformat() if r.high_water_mark else None,
            "erro": r.erro,
        }
    finally:
        manager.close()


def sync_all_task() -> List[Dict]:
    manager = DuckDBSyncManager(DUCKDB_DIR, DUCKDB_TMP_DIR, PG_CONN)
    try:
        return [
            {
                "source": r.source,
                "sucesso": r.sucesso,
                "registros_novos": r.registros_novos,
                "registros_atualizados": r.registros_atualizados,
                "duracao": r.duracao_segundos,
                "high_water_mark": r.high_water_mark.isoformat() if r.high_water_mark else None,
                "erro": r.erro,
            }
            for r in manager.sync_all()
        ]
    finally:
        manager.close()


def check_sync_health() -> bool:
    manager = DuckDBSyncManager(DUCKDB_DIR, DUCKDB_TMP_DIR, PG_CONN)
    try:
        for source in SOURCES:
            status = manager.verificar_status(source)
            if status['status'] == 'DESATUALIZADO':
                logger.warning(f"Source desatualizado: {source}")
                return False
        return True
    finally:
        manager.close()


# =============================================================================
# EXECUÇÃO PRINCIPAL
# =============================================================================

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description='Sincronização incremental com Shadow Update'
    )
    parser.add_argument('--source', type=str, help='Source específico para sincronizar')
    parser.add_argument('--all', action='store_true', help='Sincronizar todos os sources')
    parser.add_argument('--status', action='store_true', help='Mostrar status')
    parser.add_argument('--update-dims', action='store_true', help='Atualizar dimensões')
    parser.add_argument('--from-date', type=str,
                        help='Forçar busca a partir desta data (YYYY-MM-DD)')
    parser.add_argument('--threads', type=int, default=DUCKDB_THREADS)

    args = parser.parse_args()

    from_date = None
    if args.from_date:
        from_date = datetime.strptime(args.from_date, '%Y-%m-%d')
        logger.info(f"from-date definido: {from_date}")

    manager = DuckDBSyncManager(
        DUCKDB_DIR, DUCKDB_TMP_DIR, PG_CONN, threads=args.threads
    )

    try:
        if args.status:
            print(manager.gerar_relatorio())

        elif args.update_dims:
            targets = [args.source] if args.source else SOURCES
            for source in targets:
                manager.atualizar_dimensoes(source)

        elif args.source:
            resultado = manager.sync_source(args.source, from_date=from_date)
            print(f"\nResultado: {resultado}")
            sys.exit(0 if resultado.sucesso else 1)

        elif args.all:
            print("=" * 80)
            print(f"SINCRONIZAÇÃO COM SHADOW UPDATE - "
                  f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("=" * 80)

            resultados = manager.sync_all(from_date=from_date)

            print("\n" + "=" * 80)
            print("RESUMO")
            print("=" * 80)

            total_novos = sum(r.registros_novos for r in resultados)
            total_atualizados = sum(r.registros_atualizados for r in resultados)
            sucessos = sum(1 for r in resultados if r.sucesso)
            falhas = sum(1 for r in resultados if not r.sucesso)

            for r in resultados:
                status = "✓" if r.sucesso else "✗"
                hwm = (r.high_water_mark.strftime('%Y-%m-%d %H:%M')
                       if r.high_water_mark else 'N/A')
                print(f"  {status} {r.source:<15} "
                      f"+{r.registros_novos:>10,} ins / "
                      f"~{r.registros_atualizados:>8,} upd "
                      f"({r.duracao_segundos:.1f}s, {r.tamanho_mb:.1f} MB, HWM: {hwm})")
                if r.erro:
                    print(f"      [{r.etapa_falha}] {r.erro}")

            print("-" * 80)
            print(f"Total: +{total_novos:,} inseridos | "
                  f"~{total_atualizados:,} atualizados | "
                  f"{sucessos} sucessos | {falhas} falhas")
            print("=" * 80)

            sys.exit(0 if falhas == 0 else 1)

        else:
            parser.print_help()

    finally:
        manager.close()