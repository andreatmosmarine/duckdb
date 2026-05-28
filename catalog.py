#!/usr/bin/env python3
"""
Gera dados_catalog.duckdb — catálogo dimensional consolidado.

OBJETIVO:
    Catálogo único contendo todas as combinações
        (source, estado, cidade, station_name, variable_name)
    para as quais existe ao menos uma observação no .duckdb correspondente.

    Esse arquivo eh ATTACHado no Metabase como "dados_catalog". O Init SQL
    cria uma view "catalog_all" sobre ele. Todos os filtros globais do
    dashboard Macro apontam Field Filter para colunas de catalog_all, e
    todos os cartoes consultam catalog_all para suas dimensoes.

RACIONAL:
    Field Filter no Metabase amarra parametro a coluna fisica especifica.
    Se cada cartao consulta tabela diferente (stations_all, variables_all,
    obs_all_cold), filtros globais nao conseguem propagar entre todos os
    cartoes consistentemente — pois precisa-se de "ponte" por coluna
    identica. catalog_all e' essa ponte unica.

ARQUITETURA:
    Para cada source em SOURCES:
        - Le dados_<source>.duckdb
        - Faz JOIN OBSERVATION x STATION x VARIABLE x UNIT
        - SELECT DISTINCT(source, estado, cidade, station_name,
                          variable_name, long_name, unit_name)
        - Concatena tudo num UNION ALL final
    Grava em dados_catalog.duckdb (tabela CATALOG_ALL).

EXECUCAO:
    Rodar 1x apos historico_duckdb.py concluir, e periodicamente
    (1x/dia ja basta — catalogo nao muda rapido) via cron.
    Tempo estimado: 1-3 minutos para todos os sources.

PADRAO SHADOW UPDATE:
    Mesmo padrao do duckdb_sync.py:
        1. Constroi em arquivo_tmp/dados_catalog_tmp.duckdb
        2. Valida via reabertura + COUNT(*)
        3. os.replace atomico
    Mantem o catalogo em producao intacto se algo falhar no meio.

USO:
    python gerar_catalog.py [--threads N]
"""

import os
import sys
import time
import logging
import shutil
import duckdb
from pathlib import Path
from datetime import datetime

# =============================================================================
# CONFIGURACAO (alinhada com duckdb_sync.py)
# =============================================================================

DUCKDB_DIR = Path("/work/operacional/db-popula-sources/geracao_duckdb_historico/arquivos_duckdb")
DUCKDB_TMP_DIR = Path("/work/operacional/db-popula-sources/geracao_duckdb_historico/arquivos_duckdb_tmp")
LOG_DIR = Path("/work/operacional/db-popula-sources/geracao_duckdb_historico/log_catalog")
LOG_DIR.mkdir(parents=True, exist_ok=True)

# Sources presentes — alinhar com duckdb_sync.py SOURCES.
SOURCES = [
    "SIMCOSTA", "METAR", "OCEANPACT", "ATMOSMARINE",
    "PNBOIA", "WUNDER", "INMET", "CEMADEN",
]

CATALOG_FILE = "dados_catalog.duckdb"
CATALOG_TABLE = "CATALOG_ALL"
DUCKDB_THREADS = 4

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_DIR / 'catalog.log', mode='a', encoding='utf-8')
    ]
)
logger = logging.getLogger(__name__)


# =============================================================================
# CONSTRUCAO DO CATALOGO
# =============================================================================

def gerar_catalog(threads: int = DUCKDB_THREADS) -> int:
    """
    Constroi dados_catalog.duckdb (tabela CATALOG_ALL) via Shadow Update.

    Retorna: numero total de linhas no catalogo final, ou -1 em caso de erro.
    """
    start = time.time()

    src_path = DUCKDB_DIR / CATALOG_FILE
    tmp_path = DUCKDB_TMP_DIR / f"{CATALOG_FILE}.tmp"

    # Verifica que os .duckdb fonte existem
    sources_faltando = []
    for s in SOURCES:
        f = DUCKDB_DIR / f"dados_{s.lower()}.duckdb"
        if not f.exists():
            sources_faltando.append(s)
    if sources_faltando:
        logger.error(f"Sources sem arquivo .duckdb: {sources_faltando}")
        return -1

    # Limpa tmp anterior
    if tmp_path.exists():
        tmp_path.unlink()
        logger.info(f"Tmp anterior removido: {tmp_path}")

    DUCKDB_TMP_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Construindo {CATALOG_FILE} em {tmp_path}")
    logger.info(f"Sources: {SOURCES}")

    con = duckdb.connect(str(tmp_path))
    try:
        con.execute(f"PRAGMA threads={threads}")

        # ATTACH cada source em READ_ONLY
        for s in SOURCES:
            f = DUCKDB_DIR / f"dados_{s.lower()}.duckdb"
            con.execute(f"ATTACH '{f}' AS dados_{s.lower()} (READ_ONLY)")
            logger.info(f"  ATTACH dados_{s.lower()}")

        # Constroi UNION ALL de DISTINCT por source
        ramos = []
        for s in SOURCES:
            a = f"dados_{s.lower()}"
            ramos.append(f"""
                SELECT DISTINCT
                    s.source,
                    s.stid,
                    s.estado,
                    s.cidade,
                    s.name        AS station_name,
                    s.latitude,
                    s.longitude,
                    v.name        AS variable_name,
                    v.long_name,
                    v.short_name_br,
                    u.name        AS unit_name
                FROM {a}.OBSERVATION o
                JOIN {a}.STATION  s ON o.id_station  = s.id
                JOIN {a}.VARIABLE v ON o.id_variable = v.id
                JOIN {a}.UNIT     u ON v.id_unit     = u.id
                WHERE s.source = '{s}'
            """)

        union_sql = "\n            UNION ALL\n".join(ramos)

        sql_create = f"""
            CREATE OR REPLACE TABLE {CATALOG_TABLE} AS
            {union_sql}
        """

        logger.info("Executando CREATE TABLE CATALOG_ALL (pode levar 1-3 min)...")
        con.execute(sql_create)

        n_linhas = con.execute(f"SELECT COUNT(*) FROM {CATALOG_TABLE}").fetchone()[0]
        logger.info(f"CATALOG_ALL: {n_linhas:,} combinacoes (estacao x variavel)")

        # Estatisticas por source
        stats = con.execute(f"""
            SELECT source,
                   COUNT(DISTINCT station_name)  AS n_estacoes,
                   COUNT(DISTINCT variable_name) AS n_variaveis,
                   COUNT(*)                      AS combinacoes
            FROM {CATALOG_TABLE}
            GROUP BY source
            ORDER BY combinacoes DESC
        """).fetchall()

        logger.info("Resumo por source:")
        for row in stats:
            logger.info(f"  {row[0]:<13} estacoes={row[1]:>5} variaveis={row[2]:>3} combos={row[3]:>6}")

        # Indices para acelerar dropdowns no Metabase
        logger.info("Criando indices...")
        con.execute(f"CREATE INDEX idx_source ON {CATALOG_TABLE}(source)")
        con.execute(f"CREATE INDEX idx_estado ON {CATALOG_TABLE}(source, estado)")
        con.execute(f"CREATE INDEX idx_cidade ON {CATALOG_TABLE}(source, estado, cidade)")
        con.execute(f"CREATE INDEX idx_variavel ON {CATALOG_TABLE}(source, variable_name)")

        con.execute("CHECKPOINT")
    finally:
        con.close()

    # ===== VALIDACAO =====
    logger.info("Validando catalogo gerado...")
    con_v = duckdb.connect(str(tmp_path), read_only=True)
    try:
        n = con_v.execute(f"SELECT COUNT(*) FROM {CATALOG_TABLE}").fetchone()[0]
        if n == 0:
            logger.error(f"Validacao falhou: CATALOG_ALL vazia")
            return -1
        n_sources = con_v.execute(
            f"SELECT COUNT(DISTINCT source) FROM {CATALOG_TABLE}"
        ).fetchone()[0]
        if n_sources != len(SOURCES):
            logger.error(
                f"Validacao falhou: {n_sources} sources presentes, "
                f"esperado {len(SOURCES)}"
            )
            return -1
    finally:
        con_v.close()

    # ===== REPLACE ATOMICO =====
    DUCKDB_DIR.mkdir(parents=True, exist_ok=True)
    if src_path.exists():
        backup_path = DUCKDB_DIR / f"{CATALOG_FILE}.bak"
        if backup_path.exists():
            backup_path.unlink()
        shutil.copy2(src_path, backup_path)
        logger.info(f"Backup do anterior: {backup_path.name}")

    os.replace(tmp_path, src_path)
    elapsed = time.time() - start
    logger.info(
        f"OK — {src_path.name} regenerado: {n:,} linhas em {elapsed:.1f}s"
    )

    return n


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Gera dados_catalog.duckdb")
    parser.add_argument("--threads", type=int, default=DUCKDB_THREADS)
    args = parser.parse_args()

    print("=" * 70)
    print(f"GERAR_CATALOG — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 70)

    n = gerar_catalog(threads=args.threads)
    if n < 0:
        print("\nFALHOU. Verifique o log para detalhes.")
        sys.exit(1)
    else:
        print(f"\nOK — {n:,} combinacoes no catalogo.")
        print("=" * 70)
        sys.exit(0)
