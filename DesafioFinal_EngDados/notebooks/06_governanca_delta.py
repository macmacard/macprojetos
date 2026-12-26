# Databricks notebook source
# DBTITLE 1,Capa — Governança Delta
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 06: Governança e Manutenção Delta
# MAGIC
# MAGIC **Papel da etapa:** explorar e documentar os recursos de **Delta Lake** exigidos no nível Pleno:
# MAGIC
# MAGIC 1. **Versionamento e auditoria** — `DESCRIBE HISTORY`: o histórico de transações de cada tabela;
# MAGIC 2. **Time Travel** — consultar **versões anteriores** dos dados (`VERSION AS OF`) após operações de MERGE/CTAS;
# MAGIC 3. **Otimização de armazenamento** — `OPTIMIZE` com `ZORDER BY` para compactar arquivos pequenos e agrupar dados de leitura frequente;
# MAGIC 4. **Retenção de histórico** — `VACUUM` com janela de retenção explícita (7 dias, padrão Delta).

# COMMAND ----------

# DBTITLE 1,%run config
# MAGIC %run /Users/cardosoamelia2001@gmail.com/DesafioFinal_EngDados/00_config_utils

# COMMAND ----------

# DBTITLE 1,DESCRIBE HISTORY
# MAGIC %md
# MAGIC ## 1. Histórico de transações (`DESCRIBE HISTORY`)
# MAGIC
# MAGIC Cada operação (CREATE, MERGE, CTAS, OPTIMIZE...) gera uma **versão** da tabela Delta com operação, usuário e timestamp. Abaixo, o histórico da tabela Silver que sofreu `MERGE` incremental — a prova do versionamento em produção.

# COMMAND ----------

# DBTITLE 1,Query histórica Silver
from pyspark.sql import functions as F

# Histórico da tabela Silver (alvo do MERGE incremental) — versões e operações
historico = spark.sql(f"DESCRIBE HISTORY {tabela('silver.populacao_censo')}")
display(historico.select("version", "timestamp", "operation", "userMetadata").orderBy(F.col("version").desc()))
n_versoes = historico.count()
log("delta", f"silver.populacao_censo possui {n_versoes} versões no histórico de transações")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Time Travel — consultando versões anteriores dos dados
# MAGIC
# MAGIC O Delta guarda **snapshots imutáveis** de cada versão. Com `VERSION AS OF` é possível:
# MAGIC
# MAGIC - auditar o que mudou entre cargas (quantos registros foram **atualizados** pelo MERGE vs. inseridos);
# MAGIC - recuperar um estado anterior em caso de carga ruim, sem restore de backup externo.
# MAGIC
# MAGIC Abaixo comparamos a versão **0** (criação da tabela) com a versão corrente — depois de reexecuções do pipeline, a mesma consulta mostra dados diferentes no **mesmo objeto**.

# COMMAND ----------

# Time Travel: snapshot da versão 0 (criação) vs. versão corrente da Silver
v0 = spark.sql(f"SELECT COUNT(*) AS registros, SUM(populacao) AS pop_total_2022 FROM {tabela('silver.populacao_censo')} VERSION AS OF 0 WHERE ano_censo = 2022")
atual = spark.sql(f"SELECT COUNT(*) AS registros, SUM(populacao) AS pop_total_2022 FROM {tabela('silver.populacao_censo')} WHERE ano_censo = 2022")
display(v0.withColumn("momento", F.lit("versão 0 (criação)")).unionByName(atual.withColumn("momento", F.lit("versão corrente"))))
log("delta", "Time Travel demonstrado: VERSION AS OF 0 x versão corrente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Otimização de armazenamento (`OPTIMIZE` + `ZORDER`)
# MAGIC
# MAGIC A escrita distribuída gera **arquivos pequenos**, que degradam leituras ao longo do tempo. `OPTIMIZE` compacta os arquivos; `ZORDER BY` reorganiza fisicamente os dados pelas colunas mais filtradas — no nosso modelo, `id_uf` na dimensão de municípios e `id_municipio` no fato — acelerando as junções e filtros do BI.

# COMMAND ----------

# OPTIMIZE: compactação + co-localização (ZORDER) nas tabelas de leitura frequente
otimizadas = []
for nome_tabela, zorder in [
    ("gold.dim_municipio", "id_uf"),
    ("gold.fato_populacao_censo", "id_municipio"),
    ("silver.municipios", "id_uf"),
    ("silver.populacao_censo", "id_municipio"),
]:
    alvo_opt = tabela(nome_tabela)
    spark.sql(f"OPTIMIZE {alvo_opt} ZORDER BY ({zorder})")
    otimizadas.append({"tabela": nome_tabela, "zorder_by": zorder})
    log("delta", f"OPTIMIZE concluído em {nome_tabela} (ZORDER BY {zorder})")
display(spark.createDataFrame(otimizadas))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Retenção de arquivos históricos (`VACUUM`)
# MAGIC
# MAGIC O `VACUUM` remove arquivos obsoletos (das versões antigas), mantendo os **arquivos-âncora das versões dentro da janela de retenção**. Usamos a retenção padrão Delta de **7 dias (168 horas)** — período em que o Time Travel continua disponível para as versões recentes.
# MAGIC
# MAGIC > Nota de segurança: reduzir a retenção abaixo de 7 dias pode quebrar leituras concorrentes e é desencorajado em produção; a janela aqui é explícita e documentada.

# COMMAND ----------

# VACUUM com retenção explícita de 7 dias (168 horas) nas tabelas mantidas
for nome_tabela in ["silver.populacao_censo", "silver.municipios", "gold.dim_municipio", "gold.fato_populacao_censo"]:
    spark.sql(f"VACUUM {tabela(nome_tabela)} RETAIN 168 HOURS")
    log("delta", f"VACUUM (retenção 168h) concluído em {nome_tabela}")

print("\n✔ Governança Delta concluída: histórico auditado, Time Travel demonstrado, tabelas otimizadas (OPTIMIZE/ZORDER) e retenção aplicada (VACUUM).")