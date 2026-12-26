# Databricks notebook source
# DBTITLE 1,Capa — Bronze
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 02: Camada Bronze (brutos em Delta)
# MAGIC
# MAGIC **Papel da etapa:** ler os JSONs originais aterrissados no Volume com **PySpark** e gravá-los como **tabelas Delta gerenciadas** no esquema `fasttrack3.bronze`, **sem aplicar nenhuma regra de negócio** — a Bronze é o retrato fiel da origem em formato tabular.
# MAGIC
# MAGIC ## Metadados técnicos de auditoria
# MAGIC
# MAGIC Cada registro é enriquecido com colunas técnicas que permitem rastrear sua origem:
# MAGIC
# MAGIC | Coluna | Conteúdo |
# MAGIC |---|---|
# MAGIC | `_batch_id` | Identificador do lote de ingestão |
# MAGIC | `_ingested_at` | Timestamp da gravação na Bronze |
# MAGIC | `_source_file` | Caminho completo do arquivo JSON de origem no Volume |
# MAGIC | `ano`, `mes`, `dia` | Partição temporal da extração (inferida dos diretórios `ano=/mes=/dia=`) |
# MAGIC
# MAGIC **Política de carga:** a Bronze sempre reflete o lote mais recente (`overwrite`), pois seu papel é ser o espião fiel da última extração — o histórico de lotes permanece no Volume, e o histórico de versões Delta fica disponível via Time Travel.

# COMMAND ----------

# DBTITLE 1,%run config
# MAGIC %run /Users/cardosoamelia2001@gmail.com/DesafioFinal_EngDados/00_config_utils

# COMMAND ----------

# DBTITLE 1,Função de carga
# MAGIC %md
# MAGIC ## 1. Função de carga Bronze
# MAGIC
# MAGIC Leitura distribuída com `spark.read.json` (multiLine, pois cada arquivo é um array JSON) sobre o diretório da entidade. As colunas `ano/mes/dia` são inferidas como **colunas de partição** a partir dos diretórios Hive-style, e `_source_file` é capturado com `input_file_name()`. A escrita usa `saveAsTable` (Delta gerenciada) com `overwrite` controlado por opção — garantindo **idempotência da camada** (reexecuções não acumulam duplicatas).

# COMMAND ----------

# DBTITLE 1,Função carregar_bronze
from pyspark.sql import functions as F


def carregar_bronze(entidade: str, nome_tabela: str) -> None:
    """
    Lê os JSONs da entidade referentes à partição da data de referência (ano/mês/dia)
    e grava a tabela Delta gerenciada fasttrack3.bronze.<nome_tabela>, acrescentando
    as colunas de auditoria. Ler só a partição do lote corrente evita reprocessar
    dias anteriores e mantém a Bronze como retrato fiel da última extração.
    """
    ano, mes, dia = DATA_REFERENCIA.split("-")
    caminho = f"{VOLUME_RAW}/{entidade}/ano={ano}/mes={mes}/dia={dia}"
    arquivos = [a for a in listar_arquivos_raw(entidade) if f"ano={ano}/mes={mes}/dia={dia}" in a]
    assert arquivos, (
        f"Nenhum JSON aterrissado para '{entidade}' em {DATA_REFERENCIA} — "
        f"execute o notebook 01 (ingestão) com a mesma data de referência antes."
    )

    df = (spark.read
             .option("multiLine", True)
             .json(caminho))

    # Colunas de auditoria: partição temporal do lote, id do lote, momento da ingestão
    # e arquivo de origem de cada registro (rastreabilidade ponta a ponta)
    df = (df.withColumn("ano",          F.lit(int(ano)))
            .withColumn("mes",          F.lit(int(mes)))
            .withColumn("dia",          F.lit(int(dia)))
            .withColumn("_batch_id",    F.lit(BATCH_ID))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path")))  # UC: metadado do arquivo lido

    destino = tabela(f"bronze.{nome_tabela}")
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", "true")   # a API pode evoluir campos entre lotes
       .saveAsTable(destino))

    n = spark.table(destino).count()
    log("bronze", f"{destino}: {n} registros de {len(arquivos)} arquivos JSON")

# COMMAND ----------

# DBTITLE 1,Carga cadastro
# MAGIC %md
# MAGIC ## 2. Carga das entidades — cadastro geográfico
# MAGIC
# MAGIC `regioes`, `estados` e `municipios` (Localidades v1). A tabela de municípios preserva a estrutura **aninhada original** (`microrregiao`, `mesorregiao`, `UF`, `regiao-imediata`…) como colunas `struct` — o desaninhamento é responsabilidade da Silver.

# COMMAND ----------

# DBTITLE 1,Extrair cadastro
# Entidades de cadastro (Localidades v1) — mantidas fiéis à origem, com aninhamentos
carregar_bronze("regioes", "regioes")
carregar_bronze("estados", "estados")
carregar_bronze("municipios", "municipios")

# COMMAND ----------

# DBTITLE 1,Carga Censo 2022
# MAGIC %md
# MAGIC ## 3. Carga das entidades — Censo 2022 (Agregados v3)
# MAGIC
# MAGIC Uma tabela Bronze por variável do agregado 4714. A estrutura original da resposta é preservada: `id` (variável), `variavel`, `unidade` e `resultados` (array com `classificacoes` e `series` por localidade). Note o **aninhamento profundo** — `resultados[].series[].serie.{"2022": valor}` — que a Silver normalizará.

# COMMAND ----------

# DBTITLE 1,Extrair Censo 2022
# Variáveis do agregado 4714 (Censo 2022): população, área e densidade
carregar_bronze("populacao_2022", "populacao_2022")
carregar_bronze("area_2022",       "area_2022")
carregar_bronze("densidade_2022",  "densidade_2022")

# COMMAND ----------

# DBTITLE 1,Carga SIDRA
# MAGIC %md
# MAGIC ## 4. Carga das entidades — situação do domicílio (SIDRA, Censos 2022 e 2010)
# MAGIC
# MAGIC As respostas do SIDRA são **listas de linhas** já semi-estruturadas (chaves `D1C` código do município, `D3N` categoria da situação, `V` valor), gravadas como estão na Bronze — uma por censo.

# COMMAND ----------

# DBTITLE 1,Extrair SIDRA
# População urbana/rural dos Censos 2022 (tabela 9923) e 2010 (tabela 202)
carregar_bronze("populacao_situacao_2022", "populacao_situacao_2022")
carregar_bronze("populacao_situacao_2010", "populacao_situacao_2010")

# COMMAND ----------

# DBTITLE 1,Validação Bronze
# MAGIC %md
# MAGIC ## 5. Validação da Bronze
# MAGIC
# MAGIC Verificação de volume por tabela e conferência de sanidade: nº de municípios esperado (5.571), 27 UFs, 5 regiões — valores âncora conhecidos publicamente. Se a origem devolver algo fora do esperado, o pipeline falha aqui.

# COMMAND ----------

# DBTITLE 1,Validar Bronze
# Painel de volumetria da Bronze
resumo = []
for t in ["regioes", "estados", "municipios", "populacao_2022", "area_2022",
          "densidade_2022", "populacao_situacao_2022", "populacao_situacao_2010"]:
    n = spark.table(tabela(f"bronze.{t}")).count()
    resumo.append({"tabela": f"bronze.{t}", "registros": n})
display(spark.createDataFrame(resumo))

# Âncoras de sanidade (fontes públicas IBGE): válidas na carga completa do Brasil.
# Em recorte por UF (uf_filtro != all), apenas exibimos os totais obtidos.
if UF_FILTRO == "ALL":
    assert spark.table(tabela("bronze.regioes")).count() == 5, "Esperado 5 regiões"
    assert spark.table(tabela("bronze.estados")).count() == 27, "Esperado 27 UFs"
    n_mun = spark.table(tabela("bronze.municipios")).count()
    assert n_mun == 5571, f"Esperado 5.571 municípios — recebido {n_mun}"
    print(f"✔ Bronze validada: 5 regiões, 27 UFs e {n_mun} municípios (lote {BATCH_ID})")
else:
    print(f"Recorte por UF ({UF_FILTRO}): âncoras nacionais não se aplicam — volumetria exibida acima.")