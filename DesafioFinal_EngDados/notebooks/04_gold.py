# Databricks notebook source
# DBTITLE 1,Capa — Gold
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 04: Camada Gold (modelagem analítica)
# MAGIC
# MAGIC **Papel da etapa:** estruturar a Silver em um **modelo dimensional em estrela** pronto para BI, com **Spark SQL** (CTAS) e PySpark, criando métricas derivadas, rankings e visões temporais que respondem às perguntas de negócio.
# MAGIC
# MAGIC ## Modelo de dados (estrela)
# MAGIC
# MAGIC ```
# MAGIC                        ┌───────────────────┐
# MAGIC                        │   dim_regiao      │  (5 regiões)
# MAGIC                        └─────────┬─────────┘
# MAGIC                                  │ 1:N
# MAGIC                        ┌─────────┴─────────┐
# MAGIC                        │     dim_uf         │  (27 UFs)
# MAGIC                        └─────────┬─────────┘
# MAGIC                                  │ 1:N
# MAGIC ┌────────────┐        ┌─────────┴─────────┐
# MAGIC │ dim_municipio│◄─────│ fato_populacao_   │  (município × censo:
# MAGIC └────────────┘  N:1   │ censo             │   2010 e 2022)
# MAGIC                        └───────────────────┘
# MAGIC ```
# MAGIC
# MAGIC Além do núcleo em estrela, a Gold expõe **tabelas agregadas de alta performance** para consumo direto pelo dashboard:
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `agg_populacao_uf_censo` | População urbana/rural por UF em cada censo (visão temporal) |
# MAGIC | `agg_crescimento_populacional` | Variação 2010→2022 por região e por UF (nível + território) |
# MAGIC | `agg_ranking_municipios_2022` | Ranking nacional e por UF de municípios (janela/window) |
# MAGIC | `agg_faixa_populacional_2022` | Distribuição dos municípios por faixa de população |
# MAGIC
# MAGIC Ao final, **comentários de tabela e coluna** são registrados no Unity Catalog (governança/descoberta).

# COMMAND ----------

# DBTITLE 1,%run config e imports
# MAGIC %run /Users/cardosoamelia2001@gmail.com/DesafioFinal_EngDados/00_config_utils

# COMMAND ----------

# DBTITLE 1,Dimensões
# MAGIC %md
# MAGIC ## 1. Dimensões — estrela geográfica
# MAGIC
# MAGIC `dim_regiao`, `dim_uf` e `dim_municipio` nascem da Silver. A `dim_municipio` é a mais rica: herda toda a hierarquia achatada (microrregião → mesorregião → UF → região, região imediata/intermediária) **e** os atributos do Censo 2022 (área e densidade), funcionando como dimensão única de análise (conformed dimension) para o fato.

# COMMAND ----------

# DBTITLE 1,Criar dimensões
# Dimensões — construídas com Spark SQL (CREATE OR REPLACE TABLE AS SELECT)
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.dim_regiao')} AS
SELECT id_regiao, sigla_regiao, nome_regiao
FROM {tabela('silver.regioes')} ORDER BY id_regiao
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.dim_uf')} AS
SELECT u.id_uf, u.sigla_uf, u.nome_uf, u.id_regiao, r.nome_regiao
FROM {tabela('silver.estados')} u
JOIN {tabela('silver.regioes')} r USING (id_regiao)
ORDER BY u.sigla_uf
""")

# dim_municipio: hierarquia completa + atributos físicos do Censo 2022 (área/densidade)
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.dim_municipio')} AS
SELECT m.id_municipio, m.nome_municipio, m.id_uf, m.sigla_uf, m.nome_uf,
       m.id_regiao, m.sigla_regiao, m.nome_regiao,
       m.nome_microrregiao, m.nome_mesorregiao,
       m.nome_regiao_imediata, m.nome_regiao_intermediaria,
       f.area_km2, f.densidade_demografica
FROM {tabela('silver.municipios')} m
LEFT JOIN (SELECT * FROM {tabela('silver.populacao_censo')} WHERE ano_censo = 2022) f
       ON f.id_municipio = m.id_municipio
ORDER BY m.id_municipio
""")

for d in ["dim_regiao", "dim_uf", "dim_municipio"]:
    log("gold", f"{d}: {spark.table(tabela(f'gold.{d}')).count()} registros")

# COMMAND ----------

# DBTITLE 1,Fato
# MAGIC %md
# MAGIC ## 2. Fato — `fato_populacao_censo`
# MAGIC
# MAGIC Tabela de fatos na granularidade **município × censo** (2 observações por município: 2010 e 2022), com medidas base (população total, urbana, rural) e medidas derivadas (`pct_populacao_urbana`, `variacao_populacao` — comparando o mesmo município entre os censos via janela).

# COMMAND ----------

# DBTITLE 1,Criar fato
# Fato: medidas base + derivadas com funções de janela (mín/max populacional do município entre censos)
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.fato_populacao_censo')} AS
SELECT f.id_municipio,
       f.ano_censo,
       f.populacao,
       f.populacao_urbana,
       f.populacao_rural,
       ROUND(f.populacao_urbana / f.populacao * 100, 2)          AS pct_populacao_urbana,
       f.populacao - MIN(CASE WHEN f.ano_censo = 2010 THEN f.populacao END)
           OVER (PARTITION BY f.id_municipio)                   AS variacao_populacao_abs,
       fontes
FROM {tabela('silver.populacao_censo')} f
ORDER BY f.id_municipio, f.ano_censo
""")
log("gold", f"fato_populacao_censo: {spark.table(tabela('gold.fato_populacao_censo')).count()} registros (≈ 2 por município)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Agregados de alta performance para BI
# MAGIC
# MAGIC Quatro visões pré-calculadas — o dashboard consome estas tabelas (menos junções em tempo de execução):
# MAGIC
# MAGIC 1. **`agg_populacao_uf_censo`** — visão temporal: população total/urbana/rural e % urbana por UF em cada censo;
# MAGIC 2. **`agg_crescimento_populacional`** — variação 2010→2022 (absoluta e %) em dois níveis: região e UF;
# MAGIC 3. **`agg_ranking_municipios_2022`** — ranking nacional e estadual de municípios por população (funções de janela);
# MAGIC 4. **`agg_faixa_populacional_2022`** — distribuição dos municípios por faixa de população (indicador de estrutura urbana).

# COMMAND ----------

# 3a. Visão temporal por UF e censo
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.agg_populacao_uf_censo')} AS
SELECT m.sigla_uf, m.nome_uf, m.nome_regiao, f.ano_censo,
       COUNT(*)                        AS qtd_municipios,
       SUM(f.populacao)                AS populacao,
       SUM(f.populacao_urbana)         AS populacao_urbana,
       SUM(f.populacao_rural)          AS populacao_rural,
       ROUND(SUM(f.populacao_urbana) / SUM(f.populacao) * 100, 2) AS pct_populacao_urbana
FROM {tabela('gold.fato_populacao_censo')} f
JOIN {tabela('gold.dim_municipio')} m USING (id_municipio)
GROUP BY m.sigla_uf, m.nome_uf, m.nome_regiao, f.ano_censo
ORDER BY f.ano_censo, m.sigla_uf
""")

# 3b. Crescimento 2010→2022 por região e por UF (dois níveis na mesma tabela)
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.agg_crescimento_populacional')} AS
WITH base AS (
    SELECT m.nome_regiao, m.sigla_uf, m.nome_uf, f.ano_censo, f.populacao
    FROM {tabela('gold.fato_populacao_censo')} f
    JOIN {tabela('gold.dim_municipio')} m USING (id_municipio)
),
pivot AS (
    SELECT nome_regiao, sigla_uf, nome_uf,
           SUM(CASE WHEN ano_censo = 2010 THEN populacao END) AS populacao_2010,
           SUM(CASE WHEN ano_censo = 2022 THEN populacao END) AS populacao_2022
    FROM base GROUP BY nome_regiao, sigla_uf, nome_uf
),
por_uf AS (
    SELECT 'uf' AS nivel, nome_regiao, sigla_uf AS territorio, nome_uf AS nome_teritorio,
           populacao_2010, populacao_2022,
           populacao_2022 - populacao_2010 AS variacao_absoluta,
           ROUND((populacao_2022 - populacao_2010) / populacao_2010 * 100, 2) AS variacao_percentual
    FROM pivot
),
por_regiao AS (
    SELECT 'regiao' AS nivel, nome_regiao, nome_regiao AS territorio, nome_regiao AS nome_teritorio,
           SUM(populacao_2010) AS populacao_2010, SUM(populacao_2022) AS populacao_2022,
           SUM(populacao_2022) - SUM(populacao_2010) AS variacao_absoluta,
           ROUND((SUM(populacao_2022) - SUM(populacao_2010)) / SUM(populacao_2010) * 100, 2) AS variacao_percentual
    FROM pivot GROUP BY nome_regiao
)
SELECT * FROM por_regiao UNION ALL SELECT * FROM por_uf ORDER BY nivel, territorio
""")

# COMMAND ----------

# 3c. Ranking de municípios 2022 — janelas: posição nacional e posição dentro da UF
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.agg_ranking_municipios_2022')} AS
SELECT m.nome_municipio, m.sigla_uf, m.nome_uf, m.nome_regiao,
       f.populacao, f.populacao_urbana, f.populacao_rural,
       f.pct_populacao_urbana, m.area_km2, m.densidade_demografica,
       ROW_NUMBER() OVER (ORDER BY f.populacao DESC)                       AS ranking_nacional,
       ROW_NUMBER() OVER (PARTITION BY m.sigla_uf ORDER BY f.populacao DESC) AS ranking_uf
FROM {tabela('gold.fato_populacao_censo')} f
JOIN {tabela('gold.dim_municipio')} m USING (id_municipio)
WHERE f.ano_censo = 2022
""")

# 3d. Distribuição dos municípios por faixa de população (Censo 2022)
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('gold.agg_faixa_populacional_2022')} AS
SELECT CASE WHEN populacao < 5000        THEN '1. até 5 mil'
            WHEN populacao < 20000       THEN '2. 5 a 20 mil'
            WHEN populacao < 100000      THEN '3. 20 a 100 mil'
            WHEN populacao < 500000      THEN '4. 100 a 500 mil'
            ELSE '5. mais de 500 mil' END AS faixa_populacional,
       COUNT(*)                          AS qtd_municipios,
       SUM(populacao)                    AS populacao_total,
       SUM(populacao_urbana)             AS populacao_urbana
FROM {tabela('gold.fato_populacao_censo')}
WHERE ano_censo = 2022
GROUP BY 1 ORDER BY 1
""")

for a in ["agg_populacao_uf_censo", "agg_crescimento_populacional", "agg_ranking_municipios_2022", "agg_faixa_populacional_2022"]:
    log("gold", f"{a}: {spark.table(tabela(f'gold.{a}')).count()} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Documentação no Catálogo (governança e descoberta)
# MAGIC
# MAGIC Comentários de **tabela** e de **coluna** são registrados no Unity Catalog — quem navegar pelo Catalog Explorer verá o dicionário de dados pronto. `ALTER TABLE ... COMMENT` não reescreve dados: é metadado puro.

# COMMAND ----------

# Comentários de tabela — dicionário de dados da Gold no Unity Catalog
comentarios_tabela = {
    "dim_regiao": "Dimensão geográfica: regiões do Brasil (IBGE Localidades). Granularidade: região (5 linhas).",
    "dim_uf": "Dimensão geográfica: Unidades da Federação (IBGE Localidades). Granularidade: UF (27 linhas).",
    "dim_municipio": "Dimensão geográfica central: municípios do Brasil com hierarquia (microrregião, mesorregião, região imediata/intermediária, UF, região) e atributos físicos do Censo 2022 (área e densidade). Granularidade: município (5.571 linhas).",
    "fato_populacao_censo": "Fato: população residente por município e censo (2010 e 2022), com quebra urbana/rural e medidas derivadas. Fontes: IBGE Agregados v3 (4714) e SIDRA (9923, 202).",
    "agg_populacao_uf_censo": "Agregado: população total, urbana e rural por UF em cada censo (visão temporal para BI).",
    "agg_crescimento_populacional": "Agregado: variação populacional 2010→2022 (absoluta e percentual) por região e por UF.",
    "agg_ranking_municipios_2022": "Agregado: ranking de municípios por população no Censo 2022, nacional e por UF.",
    "agg_faixa_populacional_2022": "Agregado: distribuição dos municípios por faixa de população no Censo 2022.",
}
for nome, comentario in comentarios_tabela.items():
    spark.sql(f"ALTER TABLE {tabela(f'gold.{nome}')} SET TBLPROPERTIES ('comment' = '{comentario}')")

# Comentários das colunas principais (dicionário de colunas)
comentarios_coluna = [
    ("dim_municipio", "id_municipio", "Código do município (chave natural IBGE, 7 dígitos)"),
    ("dim_municipio", "sigla_uf", "Sigla da Unidade da Federação"),
    ("dim_municipio", "nome_microrregiao", "Microrregião do município (IBGE)"),
    ("dim_municipio", "area_km2", "Área territorial em km² (Censo 2022)"),
    ("dim_municipio", "densidade_demografica", "Densidade demográfica em hab/km² (Censo 2022)"),
    ("fato_populacao_censo", "ano_censo", "Ano de referência do Censo Demográfico (2010 ou 2022)"),
    ("fato_populacao_censo", "populacao", "População residente total"),
    ("fato_populacao_censo", "populacao_urbana", "População residente em domicílios urbanos"),
    ("fato_populacao_censo", "pct_populacao_urbana", "Percentual da população em área urbana (%)"),
    ("fato_populacao_censo", "variacao_populacao_abs", "Variação absoluta da população em relação ao Censo 2010"),
    ("agg_crescimento_populacional", "variacao_percentual", "Variação percentual da população entre os Censos 2010 e 2022"),
    ("agg_ranking_municipios_2022", "ranking_nacional", "Posição do município no ranking nacional de população"),
    ("agg_faixa_populacional_2022", "faixa_populacional", "Faixa de população do município (buckets de 5k/20k/100k/500k)"),
]
for nome, coluna, comentario in comentarios_coluna:
    spark.sql(f"ALTER TABLE {tabela(f'gold.{nome}')} ALTER COLUMN {coluna} COMMENT '{comentario}'")

log("gold", f"Documentação registrada: {len(comentarios_tabela)} tabelas e {len(comentarios_coluna)} colunas comentadas no UC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validação da Gold
# MAGIC
# MAGIC Conferência de integridade referencial (todo fato tem município na dimensão) e âncoras: 5.571 municípios × 2 censos = 11.142 fatos.

# COMMAND ----------

# Integridade referencial + âncoras de volumetria
# Nota: Censo 2022 cobre 5.570 municípios e o de 2010, 5.565 — o fato tem 11.135 linhas.
perdas = spark.sql(f"""
    SELECT COUNT(*) AS fatos_sem_dimensao
    FROM {tabela('gold.fato_populacao_censo')} f
    LEFT JOIN {tabela('gold.dim_municipio')} m USING (id_municipio)
    WHERE m.id_municipio IS NULL
""").collect()[0][0]

n_fatos = spark.table(tabela("gold.fato_populacao_censo")).count()
n_dims = spark.table(tabela("gold.dim_municipio")).count()

if UF_FILTRO == "ALL":
    assert perdas == 0, f"{perdas} fatos sem município na dimensão"
    assert n_fatos == 11135, f"Esperado 11.135 fatos (5.570 + 5.565) — obtido {n_fatos}"
    assert n_dims == 5571, f"Esperado 5.571 municípios na dimensão — obtido {n_dims}"
    print(f"✔ Gold validada: {n_dims} municípios, {n_fatos} fatos, integridade referencial OK")
else:
    print(f"Recorte {UF_FILTRO}: {n_dims} municípios, {n_fatos} fatos, {perdas} fatos órfãos")
    assert perdas == 0

display(spark.sql(f"SELECT * FROM {tabela('gold.agg_ranking_municipios_2022')} WHERE ranking_nacional <= 10"))