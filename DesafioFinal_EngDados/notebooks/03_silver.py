# Databricks notebook source
# DBTITLE 1,Capa — Silver
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 03: Camada Silver (tratamento, qualidade e carga incremental)
# MAGIC
# MAGIC **Papel da etapa:** transformar os brutos da Bronze em tabelas relacionais limpas, tipadas e deduplicadas, prontas para consumo analítico — aplicando:
# MAGIC
# MAGIC - **Padronização e tipagem**: datas/números convertidos com `cast`, nomes de colunas em **snake_case**;
# MAGIC - **Desaninhamento**: os structs da hierarquia geográfica (`microrregiao → mesorregiao → UF → regiao`, `regiao-imediata → regiao-intermediaria`) e os arrays da API de Agregados (`resultados → series → serie`) viram colunas planas;
# MAGIC - **Qualidade e integridade**: tratamento de nulos, valores `'-'` (indisponível no IBGE) convertidos para `NULL`, deduplicação por **chave de negócio**;
# MAGIC - **Idempotência e upsert**: carga incremental via **MERGE** na tabela `silver.populacao_censo` — reexecuções atualizam registros existentes e inserem apenas os novos, sem duplicar.

# COMMAND ----------

# DBTITLE 1,%run config e imports
# MAGIC %run /Users/cardosoamelia2001@gmail.com/DesafioFinal_EngDados/00_config_utils

# COMMAND ----------

# DBTITLE 1,Dimensões geográficas
# MAGIC %md
# MAGIC ## 1. Dimensões geográficas — `regioes` e `estados`
# MAGIC
# MAGIC Padronização simples: seleção explícita das colunas de negócio, `cast` dos identificadores e **deduplicação por chave primária** (`id`). As dimensões são reconstruídas a cada execução (`CREATE OR REPLACE TABLE`), pois são tabelas de referência pequenas e estáveis — não há histórico a preservar.

# COMMAND ----------

# DBTITLE 1,Extrair regioes e estados
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# silver.regioes — a partir da Bronze, com tipagem e nomes snake_case
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('silver.regioes')} AS
SELECT CAST(id AS INT)      AS id_regiao,
       sigla                AS sigla_regiao,
       TRIM(nome)           AS nome_regiao,
       _batch_id
FROM {tabela('bronze.regioes')}
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ingested_at DESC) = 1
""")
log("silver", f"regioes: {spark.table(tabela('silver.regioes')).count()} registros")

# silver.estados — dedup por id (chave de negócio) preservando o registro mais recente
spark.sql(f"""
CREATE OR REPLACE TABLE {tabela('silver.estados')} AS
SELECT CAST(id AS INT)      AS id_uf,
       TRIM(sigla)          AS sigla_uf,
       TRIM(nome)           AS nome_uf,
       CAST(regiao.id AS INT) AS id_regiao,
       _batch_id
FROM {tabela('bronze.estados')}
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ingested_at DESC) = 1
""")
log("silver", f"estados: {spark.table(tabela('silver.estados')).count()} registros")

# COMMAND ----------

# DBTITLE 1,Desaninhamento municípios
# MAGIC %md
# MAGIC ## 2. `municipios` — desaninhamento da hierarquia geográfica
# MAGIC
# MAGIC A resposta da Localidades é o exemplo clássico de **estrutura aninhada** exigida pelo desafio: cada município carrega `microrregiao → mesorregiao → UF → regiao` e `regiao-imediata → regiao-intermediaria`. Aqui os structs profundos são **achatados em colunas planas** com nomes snake_case (`nome_uf`, `id_microrregiao`, `nome_mesorregiao`...), formando a dimensão geográfica central do modelo. Dedup por `id` do município (chave de negócio).

# COMMAND ----------

# DBTITLE 1,Extrair municipios achatados
# silver.municipios — achatamento (flatten) dos structs aninhados da Bronze com PySpark
br_mun = spark.table(tabela("bronze.municipios"))

sv_mun = (br_mun
    .select(
        F.col("id").cast("INT").alias("id_municipio"),
        F.trim("nome").alias("nome_municipio"),
        # cadeia microrregiao → mesorregiao → UF → regiao
        F.col("microrregiao.id").cast("INT").alias("id_microrregiao"),
        F.trim(F.col("microrregiao.nome")).alias("nome_microrregiao"),
        F.col("microrregiao.mesorregiao.id").cast("INT").alias("id_mesorregiao"),
        F.trim(F.col("microrregiao.mesorregiao.nome")).alias("nome_mesorregiao"),
        F.col("microrregiao.mesorregiao.UF.id").cast("INT").alias("id_uf"),
        F.trim(F.col("microrregiao.mesorregiao.UF.sigla")).alias("sigla_uf"),
        F.trim(F.col("microrregiao.mesorregiao.UF.nome")).alias("nome_uf"),
        F.col("microrregiao.mesorregiao.UF.regiao.id").cast("INT").alias("id_regiao"),
        F.trim(F.col("microrregiao.mesorregiao.UF.regiao.sigla")).alias("sigla_regiao"),
        F.trim(F.col("microrregiao.mesorregiao.UF.regiao.nome")).alias("nome_regiao"),
        # cadeia regiao-imediata → regiao-intermediaria (campo com hífen no nome original)
        F.col("`regiao-imediata`.id").cast("INT").alias("id_regiao_imediata"),
        F.trim(F.col("`regiao-imediata`.nome")).alias("nome_regiao_imediata"),
        F.col("`regiao-imediata`.`regiao-intermediaria`.id").cast("INT").alias("id_regiao_intermediaria"),
        F.trim(F.col("`regiao-imediata`.`regiao-intermediaria`.nome")).alias("nome_regiao_intermediaria"),
        F.col("_batch_id"),
        F.col("_ingested_at"),
    )
    # deduplicação pela chave de negócio: mantém a ingestão mais recente do lote
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("id_municipio").orderBy(F.col("_ingested_at").desc())))
    .filter(F.col("_rn") == 1)
    .drop("_rn"))

(sv_mun.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(tabela("silver.municipios")))

log("silver", f"municipios: {spark.table(tabela('silver.municipios')).count()} registros")
display(spark.table(tabela("silver.municipios")).limit(5))

# COMMAND ----------

# DBTITLE 1,Fatos Censo — estratégia
# MAGIC %md
# MAGIC ## 3. Fatos do Censo — desaninhamento e cruzamento de fontes
# MAGIC
# MAGIC Aqui as estruturas complexas das APIs viram **uma tabela relacional por município e censo**:
# MAGIC
# MAGIC 1. **Agregados v3 (agregado 4714)**: a resposta aninhada `resultados[] → series[] → serie{"2022": valor}` é explodida com `LATERAL VIEW` e consolidada por município (uma coluna por variável: população, área, densidade);
# MAGIC 2. **SIDRA (tabelas 9923 e 202)**: as linhas por categoria (`D3N` = Total/Urbana/Rural) são **pivotadas** para colunas `populacao_urbana`/`populacao_rural`;
# MAGIC 3. **Cruzamento**: no Censo 2022, a população oficial (v3) é enriquecida com a quebra urbana/rural (SIDRA) — a chave natural `id_municipio` une os endpoints.
# MAGIC
# MAGIC > Tratamento de inconsistências da origem: valores suprimidos do SIDRA (`...`, `-`) resultam em `NULL` após o `CAST`, e municípios sem valor de população são filtrados na carga (regra de qualidade explícita).

# COMMAND ----------

# DBTITLE 1,Desaninhar agregado 4714
# 3a. Agregado 4714 (Censo 2022): explode das séries aninhadas + consolidação por município
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW vw_agregado_4714 AS
SELECT v.variavel,
       CAST(s.localidade.id AS INT)  AS id_municipio,
       TRIM(s.localidade.nome)        AS nome_localidade,
       TRY_CAST(s.serie['2022'] AS DOUBLE) AS valor
FROM (
    SELECT 'populacao' AS variavel, resultados FROM {tabela('bronze.populacao_2022')}
    UNION ALL
    SELECT 'area',       resultados FROM {tabela('bronze.area_2022')}
    UNION ALL
    SELECT 'densidade',  resultados FROM {tabela('bronze.densidade_2022')}
) v
LATERAL VIEW OUTER EXPLODE(v.resultados) r AS res
LATERAL VIEW OUTER EXPLODE(res.series)  r AS s
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW vw_censo_2022 AS
SELECT id_municipio,
       MAX(CASE WHEN variavel = 'populacao'  THEN valor END) AS populacao,
       MAX(CASE WHEN variavel = 'area'       THEN valor END) AS area_km2,
       MAX(CASE WHEN variavel = 'densidade'  THEN valor END) AS densidade_demografica
FROM vw_agregado_4714
GROUP BY id_municipio
""")
log("silver", f"vw_censo_2022: {spark.table('vw_censo_2022').count()} municípios")

# COMMAND ----------

# DBTITLE 1,Pivot SIDRA por censo
# 3b. SIDRA: pivot das categorias de situação do domicílio (Total/Urbana/Rural) por município
def pivot_situacao(bronze_tabela: str, vista: str) -> None:
    """
    Pivot genérico — reaproveitado para os Censos 2022 e 2010 (modularização).

    Tratamento de nulos da origem: o IBGE suprime ('-') o valor RURAL de municípios
    100% urbanos (32 casos em 2022, 68 em 2010 — validado empiricamente). Como o
    total é sempre informado, imputamos o complementar:
      rural  = total  - urbana, quando rural  for nulo;
      urbana = total  - rural,  quando urbana for nulo.
    """
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW {vista} AS
    SELECT id_municipio,
           populacao,
           COALESCE(populacao_urbana,
                    CASE WHEN populacao_rural IS NOT NULL THEN populacao - populacao_rural END) AS populacao_urbana,
           COALESCE(populacao_rural,
                    CASE WHEN populacao_urbana IS NOT NULL THEN populacao - populacao_urbana END) AS populacao_rural
    FROM (
        SELECT CAST(D1C AS INT)  AS id_municipio,
               MAX(CASE WHEN D3N = 'Total'  THEN TRY_CAST(V AS DOUBLE) END) AS populacao,
               MAX(CASE WHEN D3N = 'Urbana' THEN TRY_CAST(V AS DOUBLE) END) AS populacao_urbana,
               MAX(CASE WHEN D3N = 'Rural'  THEN TRY_CAST(V AS DOUBLE) END) AS populacao_rural
        FROM {tabela(bronze_tabela)}
        GROUP BY D1C
    )
    """)
    log("silver", f"{vista}: {spark.table(vista).count()} municípios")

pivot_situacao("bronze.populacao_situacao_2022", "vw_situacao_2022")
pivot_situacao("bronze.populacao_situacao_2010", "vw_situacao_2010")

# COMMAND ----------

# DBTITLE 1,Consolidar fonte população
# 3c. Fonte única consolidada: uma linha por (município, censo)
#     Censo 2022 = v3 (pop/área/densidade) + SIDRA (urbana/rural)
#     Censo 2010 = SIDRA (total + urbana/rural) — área/densidade não se aplicam
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW vw_fonte_populacao AS
SELECT c.id_municipio,
       2022                                   AS ano_censo,
       c.populacao,
       s.populacao_urbana,
       s.populacao_rural,
       c.area_km2,
       c.densidade_demografica,
       'agregado_v3_4714 + sidra_9923'        AS fontes
FROM vw_censo_2022 c
JOIN vw_situacao_2022 s USING (id_municipio)
UNION ALL
SELECT id_municipio,
       2010,
       populacao,
       populacao_urbana,
       populacao_rural,
       CAST(NULL AS DOUBLE),
       CAST(NULL AS DOUBLE),
       'sidra_202'
FROM vw_situacao_2010
""")
display(spark.table("vw_fonte_populacao").limit(5))

# COMMAND ----------

# DBTITLE 1,MERGE upsert
# MAGIC %md
# MAGIC ## 4. Carga incremental idempotente — `MERGE` (upsert)
# MAGIC
# MAGIC A tabela `silver.populacao_censo` é o **alvo do upsert**: chave de negócio `(id_municipio, ano_censo)`.
# MAGIC
# MAGIC - `WHEN MATCHED ... UPDATE`: municípios já existentes têm seus valores atualizados (e o `_batch_id`/`_atualizado_em` registram a última carga);
# MAGIC - `WHEN NOT MATCHED ... INSERT`: apenas municípios novos são inseridos.
# MAGIC
# MAGIC **Idempotência:** a fonte é deduplicada pela chave de negócio antes do `MERGE`, e reexecuções com o mesmo dado sobrescrevem exatamente os mesmos registros — o volume da tabela não cresce com reprocessos (verificado na seção 5 e na reexecução do Workflow).

# COMMAND ----------

# DBTITLE 1,Executar MERGE incremental
# Tabela alvo (criada apenas na primeira execução; o MERGE cuida das seguintes)
alvo = tabela("silver.populacao_censo")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {alvo} (
    id_municipio           INT       COMMENT 'Código do município (IBGE)',
    ano_censo             INT       COMMENT 'Ano do Censo (2010 ou 2022)',
    populacao             BIGINT    COMMENT 'População residente',
    populacao_urbana      BIGINT    COMMENT 'População em domicílios urbanos',
    populacao_rural       BIGINT    COMMENT 'População em domicílios rurais',
    area_km2              DOUBLE    COMMENT 'Área territorial (km²) — Censo 2022',
    densidade_demografica DOUBLE    COMMENT 'Densidade demográfica (hab/km²) — Censo 2022',
    fontes                STRING    COMMENT 'Endpoints de origem dos valores',
    _batch_id             STRING    COMMENT 'Lote da última atualização',
    _atualizado_em        TIMESTAMP COMMENT 'Momento da última atualização'
)
""")

# MERGE incremental (única sentença, colunas explícitas):
#  - deduplicação prévia da fonte pela chave de negócio;
#  - filtro de qualidade: linhas sem população vinda da origem ficam de fora;
#  - UPDATE em existentes (incluindo auditoria do lote) e INSERT apenas de novos.
spark.sql(f"""
MERGE INTO {alvo} AS t
USING (
    SELECT *
    FROM vw_fonte_populacao
    WHERE populacao IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id_municipio, ano_censo ORDER BY populacao DESC) = 1
) AS s
ON  t.id_municipio = s.id_municipio AND t.ano_censo = s.ano_censo
WHEN MATCHED THEN UPDATE SET
    t.populacao             = s.populacao,
    t.populacao_urbana      = s.populacao_urbana,
    t.populacao_rural       = s.populacao_rural,
    t.area_km2              = s.area_km2,
    t.densidade_demografica = s.densidade_demografica,
    t.fontes                = s.fontes,
    t._batch_id             = '{BATCH_ID}',
    t._atualizado_em        = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
    id_municipio, ano_censo, populacao, populacao_urbana, populacao_rural,
    area_km2, densidade_demografica, fontes, _batch_id, _atualizado_em
) VALUES (
    s.id_municipio, s.ano_censo, s.populacao, s.populacao_urbana, s.populacao_rural,
    s.area_km2, s.densidade_demografica, s.fontes, '{BATCH_ID}', current_timestamp()
)
""")

log("silver", f"populacao_censo: {spark.table(alvo).count()} linhas após MERGE")

# COMMAND ----------

# DBTITLE 1,DQ Silver
# MAGIC %md
# MAGIC ## 5. Verificações de qualidade e integridade
# MAGIC
# MAGIC Checagens automáticas com **âncoras públicas** (IBGE):
# MAGIC
# MAGIC | Checagem | Esperado |
# MAGIC |---|---|
# MAGIC | Chaves duplicadas `(id_municipio, ano_censo)` | 0 |
# MAGIC | População nula | 0 |
# MAGIC | População Brasil Censo 2022 | 203.080.756 |
# MAGIC | População Brasil Censo 2010 | 190.755.799 |
# MAGIC | Coerência `urbana + rural = total` (2022) | 100% dos municípios |
# MAGIC
# MAGIC Qualquer violação interrompe o pipeline — dado sujo não desce para a Gold.

# COMMAND ----------

# DBTITLE 1,Executar DQ Silver
# Verificações de qualidade — exibidas e assertedas (fail fast)
alvo = tabela("silver.populacao_censo")

duplicadas = spark.sql(f"""
    SELECT COUNT(*) AS duplas FROM (
        SELECT id_municipio, ano_censo FROM {alvo}
        GROUP BY id_municipio, ano_censo HAVING COUNT(*) > 1
    )
""").collect()[0][0]

checks = spark.sql(f"""
    SELECT ano_censo,
           COUNT(*)                                         AS municipios,
           SUM(populacao)                                  AS populacao_total,
           SUM(populacao_urbana)                           AS populacao_urbana,
           SUM(populacao_rural)                            AS populacao_rural,
           SUM(CASE WHEN populacao IS NULL THEN 1 ELSE 0 END)              AS nulos_populacao,
           SUM(CASE WHEN populacao_urbana + populacao_rural = populacao
                    THEN 1 ELSE 0 END)                                     AS coerentes_urb_rural
    FROM {alvo}
    GROUP BY ano_censo ORDER BY ano_censo
""")
display(checks)

# Âncoras públicas (IBGE) — aplicáveis quando o lote cobre o Brasil inteiro.
# Nota: o Censo 2022 cobre 5.570 municípios e o de 2010, 5.565 (a Localidades lista 5.571
# unidades, pois inclui 1 município criado após o recorte censitário de 2022).
if UF_FILTRO == "ALL":
    linhas = {r["ano_censo"]: r for r in checks.collect()}
    assert duplicadas == 0, f"Duplicatas na chave de negócio: {duplicadas}"
    assert linhas[2022]["populacao_total"] == 203080756, f"Pop. BR 2022: {linhas[2022]['populacao_total']} ≠ 203.080.756"
    assert linhas[2010]["populacao_total"] == 190755799, f"Pop. BR 2010: {linhas[2010]['populacao_total']} ≠ 190.755.799"
    assert linhas[2022]["coerentes_urb_rural"] == 5570, "Urbana+Rural ≠ Total em algum município (2022)"
    assert linhas[2022]["municipios"] == 5570 and linhas[2010]["municipios"] == 5565
    print("✔ Silver validada: totais conferem com os números oficiais do IBGE (2022: 203.080.756 | 2010: 190.755.799).")
else:
    print(f"Recorte por UF ({UF_FILTRO}): âncoras nacionais não se aplicam — checagens de duplicidade/nulos exibidas acima.")
    assert duplicadas == 0