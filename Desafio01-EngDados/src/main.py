"""Orquestrador ponta a ponta do pipeline Desafio01-EngDados.

FLUXO (5 etapas, sempre nessa ordem):
    1. EXTRAÇÃO       → 2 APIs públicas (BrasilAPI + Open-Meteo) com payload
                        bruto salvo em data/raw/ para auditoria
    2. STAGING       → JSONs brutos viram tabelas SQL no DuckDB
    3. TRANSFORMAÇÃO → desaninhamento + 5 transformações obrigatórias em SQL
    4. PERSISTÊNCIA  → Parquet + Snappy particionado por ano/mês em output/
    5. DATA QUALITY  → validações sobre o Parquet + relatório JSON/CSV

O código de saída do processo é 0 (sucesso) ou 1 (qualidade reprovada) —
essa convenção permite plugar o pipeline em qualquer ferramenta de CI/CD.
"""
from __future__ import annotations

import logging
import platform
import sys
import time

from .config import OUTPUT_DIR, REPORTS_DIR, get_settings
from .data_quality import gerar_relatorio
from .extract import extrair_tudo
from .http_client import LIMITADOR, STATS
from .transform import (
    conectar,
    criar_stg_clima,
    criar_stg_feriados,
    salvar_parquet_particionado,
    transformar,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("main")


def main() -> int:
    """Executa o pipeline completo; devolve 0 se tudo (inclusive DQ) passou."""
    inicio = time.perf_counter()  # perf_counter: medir duração sem depender do
    # relógio de parede (que pode ser ajustado durante a execução)
    settings = get_settings()
    logger.info("Configuracao carregada: janela clima %s a %s", settings.clima_start, settings.clima_end)

    # Reconfigura o limitador global com o valor definido em variável de ambiente
    LIMITADOR._intervalo_s = settings.rate_limit_interval_s  # noqa: SLF001

    # ------------------------------------------------- 1. EXTRAÇÃO --------
    logger.info("[1/5] EXTRACAO: BrasilAPI (feriados) + Open-Meteo (clima)")
    feriados_json, clima_json = extrair_tudo(settings)

    # ------------------------------------------------- 2. STAGING --------
    logger.info("[2/5] STAGING: carregando JSONs brutos no DuckDB")
    con = conectar()
    total_feriados = criar_stg_feriados(con, feriados_json)
    criar_stg_clima(con, clima_json)

    # ------------------------------------------------- 3. TRANSFORMAÇÃO --
    logger.info("[3/5] TRANSFORMACAO: UNNEST + T1..T5 em SQL")
    metricas = transformar(con)

    # ------------------------------------------------- 4. PERSISTÊNCIA ---
    logger.info("[4/5] PERSISTENCIA: Parquet Snappy particionado por ano/mes")
    destino, linhas = salvar_parquet_particionado(con, OUTPUT_DIR)

    # ------------------------------------------------- 5. DATA QUALITY --
    logger.info("[5/5] DATA QUALITY: validacoes sobre o Parquet final")
    contexto = {
        "duracao_segundos": round(time.perf_counter() - inicio, 2),
        "python": platform.python_version(),
        "chamadas_http": STATS.chamadas,
        "tentativas_http": STATS.tentativas,
        "retentativas_http": STATS.retentativas,
        "linhas_gravadas": linhas,
        "feriados_carregados": total_feriados,
        "dataset_final": str(destino),
    }
    caminho_json, caminho_csv, status = gerar_relatorio(
        con, settings, metricas, contexto, REPORTS_DIR
    )

    duracao = time.perf_counter() - inicio
    logger.info("=" * 62)
    logger.info("Pipeline finalizado em %.1fs", duracao)
    logger.info("  Dataset     : %s (%d linhas)", destino, linhas)
    logger.info("  Relatorios  : %s | %s", caminho_json.name, caminho_csv.name)
    logger.info("  Status DQ   : %s", status)
    logger.info("=" * 62)

    con.close()
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
