"""Camada de TRANSFORMAÇÃO — SQL analítico no DuckDB.

POR QUE DUCKDB (e não pandas puro):
    O desafio pede desaninhamento de coleções complexas VIA SQL (EXPLODE/
    UNNEST). O DuckDB roda SQL analítico embutido no Python, sem servidor,
    e escreve Parquet particionado nativamente — o mesmo padrão conceitual do
    Spark SQL (explode/arrays_zip), acessível em qualquer máquina.

AS 5 TRANSFORMAÇÕES OBRIGATÓRIAS (todas em SQL, ver `transformar`):
    T1 — Padronização de tipos e datas (CAST/TRY_CAST, DATE, ano/mês)
    T2 — Tratamento de nulos (COALESCE com estratégia por coluna)
    T3 — Deduplicação (ROW_NUMBER + PARTITION BY)
    T4 — Cruzamento das fontes (LEFT JOIN clima × feriados por data)
    T5 — Enriquecimento de métricas (amplitude, média móvel, categorias)
"""
from __future__ import annotations

import logging
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)


def conectar() -> duckdb.DuckDBPyConnection:
    """Abre conexão DuckDB em memória.

    Banco em memória (sem arquivo): a transformação é um processo batch que
    morre no fim da execução — não há por que persistir estado intermediário,
    apenas a camada final (Parquet) é gravada.
    """
    return duckdb.connect()


# ----------------------------------------------------------------------------
# STAGING: carga dos JSONs brutos (brutos → tabelas SQL)
# ----------------------------------------------------------------------------
def criar_stg_feriados(con: duckdb.DuckDBPyConnection, caminho_json: Path) -> int:
    """Carrega o array de feriados (objetos planos) em stg_feriados.

    `read_json` infere e CASTA os tipos (date vira DATE) direto na leitura —
    menos código, mais garantia de tipo desde a origem.
    """
    con.execute(
        f"""
        CREATE OR REPLACE TABLE stg_feriados AS
        SELECT
            date  AS data,          -- DATE inferido pelo read_json
            name  AS nome,
            type  AS tipo,
            weekday AS dia_semana
        FROM read_json('{caminho_json}')
        """
    )
    total = con.execute("SELECT COUNT(*) FROM stg_feriados").fetchone()[0]
    logger.info("stg_feriados: %d linhas", total)
    return int(total)


def criar_stg_clima(con: duckdb.DuckDBPyConnection, caminho_json: Path) -> int:
    """Carrega o payload do Open-Meteo mantendo os arrays aninhados.

    O JSON é um array de objetos por cidade; cada objeto tem o STRUCT
    `daily` com os ARRAYS PARALELOS (time[], temperature_2m_max[]...). Aqui
    só projetamos os campos úteis — o DESANINHAMENTO acontece em SQL puro no
    passo `transformar`, como exige o desafio.
    """
    con.execute(
        f"""
        CREATE OR REPLACE TABLE stg_clima AS
        SELECT
            c.cidade,
            c.uf,
            c.regiao,
            c.latitude,
            c.longitude,
            c.daily.time                    AS dias_arr,       -- DATE[]
            c.daily.temperature_2m_max      AS t_max_arr,      -- DOUBLE[]
            c.daily.temperature_2m_min      AS t_min_arr,      -- DOUBLE[]
            c.daily.precipitation_sum      AS chuva_arr,       -- DOUBLE[]
            c.daily.windspeed_10m_max       AS vento_arr        -- DOUBLE[]
        FROM read_json('{caminho_json}') c
        """
    )
    total = con.execute("SELECT COUNT(*) FROM stg_clima").fetchone()[0]
    logger.info("stg_clima: %d cidades carregadas (com arrays aninhados)", total)
    return int(total)


# ----------------------------------------------------------------------------
# TRANSFORMAÇÃO: desaninhamento + T1..T5 em uma única consulta SQL
# ----------------------------------------------------------------------------
def transformar(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Executa o desaninhamento e as 5 transformações obrigatórias.

    Cada CTE abaixo é um passo documentado da medallion interna do pipeline:
    explode → tipagem → dedup → nulos → JOIN/enriquecimento. Devolve métricas
    (linhas geradas, duplicatas removidas, nulos preenchidos) para o relatório
    de auditoria — transformação sem métrica é caixa-preta.
    """
    sql = """
    -- ========================================================================
    -- DESANINHAMENTO (EXPLODE/UNNEST): 1 linha por (cidade, data)
    -- ========================================================================
    -- POR QUE list_zip + UNNEST: os arrays do Open-Meteo são PARALELOS
    -- (time[0] corresponde a t_max[0], t_min[0]...). O list_zip concatena os
    -- elementos de mesma posição em um tuple, e o UNNEST (equivalente ao
    -- EXPLODE do Spark SQL) explode cada tuple em uma linha. Acessamos as
    -- posições u[1]..u[5] do tuple — zipeamos a priori para GARANTIR que os
    -- valores de uma mesma data nunca se misturem entre datas.
    CREATE OR REPLACE TABLE clima_feriados AS
    WITH clima_explodido AS (
        SELECT
            c.cidade, c.uf, c.regiao, c.latitude, c.longitude,
            u[1] AS data_raw, u[2] AS t_max_raw,
            u[3] AS t_min_raw, u[4] AS chuva_raw, u[5] AS vento_raw
        FROM stg_clima c,
             UNNEST(list_zip(c.dias_arr, c.t_max_arr, c.t_min_arr,
                             c.chuva_arr, c.vento_arr)) AS u
    ),

    -- ========================================================================
    -- T1 — PADRONIZAÇÃO DE TIPOS E DATAS
    -- ========================================================================
    -- CAST estrito em data (erro de contrato estoura já aqui) e TRY_CAST nos
    -- numéricos (valor sujo vira NULL e é tratado na etapa T2, em vez de
    -- derrubar o pipeline inteiro). `year`/`month` derivam as chaves de
    -- particionamento. Linha sem data não tem chave de JOIN — descartamos.
    clima_tipado AS (
        SELECT
            cidade, uf, regiao, latitude, longitude,
            CAST(data_raw AS DATE)                       AS data,
            year(CAST(data_raw AS DATE))                AS ano,
            month(CAST(data_raw AS DATE))               AS mes,
            TRY_CAST(t_max_raw  AS DOUBLE)              AS t_max,
            TRY_CAST(t_min_raw  AS DOUBLE)              AS t_min,
            TRY_CAST(chuva_raw  AS DOUBLE)              AS chuva_mm,
            TRY_CAST(vento_raw AS DOUBLE)               AS vento_max
        FROM clima_explodido
        WHERE data_raw IS NOT NULL
    ),

    -- ========================================================================
    -- T3 — DEDUPLICAÇÃO (executa antes do tratamento de nulos para que a
    --      média usada na imputação não seja contaminada por repetições)
    -- ========================================================================
    -- ROW_NUMBER na chave de negócio (cidade, data): se a API repetir um
    -- dia, mantemos apenas 1 linha por chave. O ORDER BY t_max DESC NULLS
    -- LAST é um desempate determinístico (reprodutível entre execuções).
    clima_dedup AS (
        SELECT * EXCLUDE (rn)
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY cidade, data
                    ORDER BY t_max DESC NULLS LAST
                ) AS rn
            FROM clima_tipado
        )
        WHERE rn = 1
    ),

    -- Pré-cálculo das médias que sustentam a imputação de nulos (T2):
    -- janelas por cidade/mês para temperatura e por cidade para vento.
    clima_janela AS (
        SELECT
            *,
            AVG(t_max)     OVER (PARTITION BY cidade, ano, mes) AS media_t_max,
            AVG(t_min)     OVER (PARTITION BY cidade, ano, mes) AS media_t_min,
            AVG(vento_max) OVER (PARTITION BY cidade)          AS media_vento
        FROM clima_dedup
    ),

    -- ========================================================================
    -- T2 — TRATAMENTO DE NULOS (estratégia por coluna, COALESCE)
    -- ========================================================================
    -- chuva NULL → 0.0        : ausência de registro de precipitação = dia seco
    -- t_max/t_min NULL → média da cidade no mês: temperatura tem sazonalidade
    --                       mensal forte — imputar pela média mensal da própria
    --                       cidade distorce menos que a média geral
    -- vento NULL → média da cidade: vento varia pouco entre meses na janela
    -- nome_feriado NULL → 'Não é feriado' : LEFT JOIN deixa NULL nos dias comuns
    clima_nulos AS (
        SELECT
            cidade, uf, regiao, latitude, longitude, ano, mes, data,
            COALESCE(t_max, media_t_max)  AS t_max,
            COALESCE(t_min, media_t_min)  AS t_min,
            COALESCE(chuva_mm, 0.0)       AS chuva_mm,
            COALESCE(vento_max, media_vento) AS vento_max
        FROM clima_janela
    ),

    -- ========================================================================
    -- T4 — CRUZAMENTO DAS FONTES (JOIN) + T5 — ENRIQUECIMENTO DE MÉTRICAS
    -- ========================================================================
    -- LEFT JOIN por data: queremos TODOS os dias de clima, marcando os que
    -- são feriado (o clima existe todo dia; o feriado não). A subconsulta do
    -- feriado escolhe 1 linha por data (ROW_NUMBER) como defesa contra
    -- duplicatas na fonte que multiplicariam linhas no JOIN.
    clima_final AS (
        SELECT
            n.cidade, n.uf, n.regiao, n.latitude, n.longitude,
            n.ano, n.mes, n.data,
            n.t_max, n.t_min, n.chuva_mm, n.vento_max,

            -- T4: marcação do cruzamento
            CASE WHEN f.data IS NOT NULL THEN 1 ELSE 0 END AS eh_feriado,
            COALESCE(f.nome, 'Não é feriado')              AS nome_feriado,
            f.tipo                                         AS tipo_feriado,

            -- T5: métricas derivadas
            ROUND(n.t_max - n.t_min, 2)                    AS amplitude_termica,
            ROUND((n.t_max + n.t_min) / 2.0, 2)           AS temperatura_media,
            ROUND(
                SUM(n.chuva_mm) OVER (
                    PARTITION BY n.cidade ORDER BY n.data
                    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                ), 2
            )                                             AS chuva_7d_mm,
            CASE
                WHEN n.chuva_mm >= 50 THEN 'Chuva forte'
                WHEN n.chuva_mm >= 10 THEN 'Chuva moderada'
                WHEN n.chuva_mm > 0  THEN 'Garoa'
                ELSE 'Sem chuva'
            END                                           AS categoria_chuva,
            CASE
                WHEN n.t_max >= 35 THEN 'Muito quente'
                WHEN n.t_max >= 30 THEN 'Quente'
                WHEN n.t_max >= 20 THEN 'Amena'
                WHEN n.t_max >= 10 THEN 'Fria'
                ELSE 'Muito fria'
            END                                           AS categoria_termica
        FROM clima_nulos n
        LEFT JOIN (
            SELECT data, nome, tipo
            FROM (
                SELECT data, nome, tipo,
                       ROW_NUMBER() OVER (PARTITION BY data ORDER BY tipo) AS rn
                FROM stg_feriados
            )
            WHERE rn = 1
        ) f ON n.data = f.data
    )

    SELECT * FROM clima_final ORDER BY cidade, data;
    """
    con.execute(sql)

    # ------------------- Métricas de auditoria da transformação --------------
    # total de linhas que o UNNEST produziu (soma do tamanho dos arrays por cidade)
    total_explodido = int(
        con.execute("SELECT sum(len(dias_arr)) FROM stg_clima").fetchone()[0]
    )
    total_final = int(con.execute("SELECT COUNT(*) FROM clima_feriados").fetchone()[0])
    # duplicatas residuais na chave de negócio (tem que ser 0 — o T3 garantiu)
    duplicatas = int(
        con.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT (cidade, data)) FROM clima_feriados"
        ).fetchone()[0]
    )
    # Nulos restantes nas colunas críticas após T2 (deve ser 0)
    nulos_restantes = int(
        con.execute(
            """SELECT COUNT(*) FROM clima_feriados
               WHERE t_max IS NULL OR t_min IS NULL
                  OR chuva_mm IS NULL OR vento_max IS NULL"""
        ).fetchone()[0]
    )
    feriados_cruzados = int(
        con.execute("SELECT COUNT(*) FROM clima_feriados WHERE eh_feriado = 1").fetchone()[0]
    )

    metricas = {
        "linhas_explodidas": total_explodido,
        "linhas_finais": total_final,
        "linhas_reduzidas_na_transformacao": total_explodido - total_final,
        "duplicatas_restantes_na_chave": duplicatas,
        "nulos_restantes_colunas_criticas": nulos_restantes,
        "linhas_marcadas_como_feriado": feriados_cruzados,
    }
    logger.info("Transformação concluída: %s", metricas)
    return metricas


# ----------------------------------------------------------------------------
# PERSISTÊNCIA: Parquet + Snappy + particionamento temporal ano/mês
# ----------------------------------------------------------------------------
def salvar_parquet_particionado(
    con: duckdb.DuckDBPyConnection, output_dir: Path
) -> tuple[Path, int]:
    """Grava a camada final em Parquet colunar, compressão SNAPPY, ano/mês.

    POR QUE ESSAS OPÇÕES:
      * FORMAT PARQUET  — colunar de alta performance (leitura de poucas
        colunas varre só os blocos daquelas colunas);
      * COMPRESSION SNAPPY — compressão rápida (bom trade-off CPU/tamanho,
        padrão de fato em pipelines analíticos);
      * PARTITION_BY (ano, mes) — particionamento temporal estilo Hive
        (ano=2026/mes=3/...): queries filtradas por período leem só as
        partições relevantes (podando arquivos inteiros);
      * OVERWRITE_OR_IGNORE — reexecuções do pipeline não falham por as
        partições já existirem (idempotência por partição).
    """
    destino = output_dir / "clima_feriados"
    con.execute(
        f"""
        COPY (SELECT * FROM clima_feriados ORDER BY data)
        TO '{destino}' (
            FORMAT PARQUET,
            PARTITION_BY (ano, mes),
            COMPRESSION SNAPPY,
            OVERWRITE_OR_IGNORE 1
        )
        """
    )
    total = int(con.execute("SELECT COUNT(*) FROM clima_feriados").fetchone()[0])
    logger.info("Parquet gravado em %s (%d linhas, Snappy, particionado ano/mês)", destino, total)
    return destino, total
