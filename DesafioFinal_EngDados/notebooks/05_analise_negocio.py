# Databricks notebook source
# DBTITLE 1,Capa — Análise
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 05: Análise de Negócio sobre a Gold
# MAGIC
# MAGIC Consolidação analítica: **cinco perguntas de negócio** respondidas com Spark SQL sobre o modelo dimensional da Gold — a prova de que a arquitetura entrega valor para o consumidor final de dados.
# MAGIC
# MAGIC | # | Pergunta de negócio | Tabela Gold usada |
# MAGIC |---|---|---|
# MAGIC | 1 | Quais os 10 municípios mais populosos do Brasil (Censo 2022) e como eles se distribuem por região/UF? | `agg_ranking_municipios_2022` |
# MAGIC | 2 | Como a população cresceu entre os Censos 2010 e 2022, por região e por UF? | `agg_crescimento_populacional` |
# MAGIC | 3 | Qual o grau de urbanização por UF em 2022 — onde a população é mais/menos urbana? | `agg_populacao_uf_censo` |
# MAGIC | 4 | Quais os municípios mais densamente povoados e como os municípios se distribuem por faixa de população? | `dim_municipio` + `agg_faixa_populacional_2022` |
# MAGIC | 5 | Qual a evolução da população urbana vs rural do Brasil entre os censos? | `fato_populacao_censo` + `dim_municipio` |

# COMMAND ----------

# DBTITLE 1,%run config
# MAGIC %run /Users/cardosoamelia2001@gmail.com/DesafioFinal_EngDados/00_config_utils

# COMMAND ----------

# DBTITLE 1,P1 pergunta
# MAGIC %md
# MAGIC ## Pergunta 1 — Top 10 municípios mais populosos (Censo 2022)
# MAGIC O ranking pré-calculado traz posição nacional e estadual, população, urbanização e densidade — uma visão executiva das "capitais demográficas" do país.

# COMMAND ----------

# DBTITLE 1,P1 resposta
# P1: Top 10 municípios por população (com ranking nacional e por UF)
display(spark.sql(f"""
SELECT ranking_nacional, nome_municipio, sigla_uf, nome_regiao,
       populacao, pct_populacao_urbana, densidade_demografica, ranking_uf
FROM {tabela('gold.agg_ranking_municipios_2022')}
WHERE ranking_nacional <= 10
ORDER BY ranking_nacional
"""))

# COMMAND ----------

# DBTITLE 1,P2 pergunta
# MAGIC %md
# MAGIC ## Pergunta 2 — Crescimento populacional 2010 → 2022 por região e UF
# MAGIC Variação absoluta e percentual entre os censos, permitindo identificar as regiões que mais ganharam e perderam população relativa.

# COMMAND ----------

# DBTITLE 1,P2 resposta
# P2: Crescimento por região (nível agregado) e ranking das UFs
display(spark.sql(f"""
SELECT nivel, territorio, populacao_2010, populacao_2022,
       variacao_absoluta, variacao_percentual
FROM {tabela('gold.agg_crescimento_populacional')}
ORDER BY nivel, variacao_percentual DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pergunta 3 — Grau de urbanização por UF (Censo 2022)
# MAGIC Percentual da população em domicílios urbanos: as 5 UFs mais urbanizadas e as 5 menos urbanizadas — contraste claro do arco rural-urbano brasileiro.

# COMMAND ----------

# P3: Urbanização por UF — extremos do ranking em 2022 (janelas para juntar topo e rodapé)
display(spark.sql(f"""
WITH por_uf AS (
    SELECT sigla_uf, nome_regiao, populacao,
           pct_populacao_urbana,
           ROW_NUMBER() OVER (ORDER BY pct_populacao_urbana DESC) AS pos_mais_urbana,
           ROW_NUMBER() OVER (ORDER BY pct_populacao_urbana ASC)  AS pos_menos_urbana
    FROM {tabela('gold.agg_populacao_uf_censo')}
    WHERE ano_censo = 2022
)
SELECT * FROM por_uf
WHERE pos_mais_urbana <= 5 OR pos_menos_urbana <= 5
ORDER BY pct_populacao_urbana DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pergunta 4 — Densidade demográfica e estrutura demográfica dos municípios
# MAGIC Duas vistas complementares: os municípios mais densamente povoados do país e quantos municípios há em cada faixa de população (a maioria dos municípios brasileiros é pequena — isso diz muito sobre a estrutura administrativa do país).

# COMMAND ----------

# P4a: Top 10 municípios por densidade demográfica (hab/km²)
display(spark.sql(f"""
SELECT nome_municipio, sigla_uf, area_km2, populacao,
       ROUND(densidade_demografica, 1) AS densidade_hab_km2
FROM {tabela('gold.agg_ranking_municipios_2022')}
ORDER BY densidade_demografica DESC
LIMIT 10
"""))

# P4b: Distribuição dos municípios por faixa de população
display(spark.sql(f"SELECT * FROM {tabela('gold.agg_faixa_populacional_2022')}") )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pergunta 5 — Evolução urbana × rural do Brasil (2010 → 2022)
# MAGIC Consolidado nacional: o êxodo rural continou — a população rural caiu em termos absolutos enquanto a urbana cresceu. Compara os dois censos na granularidade país.

# COMMAND ----------

# P5: Brasil — população urbana/rural por censo
display(spark.sql(f"""
SELECT f.ano_censo,
       SUM(f.populacao)        AS populacao_total,
       SUM(f.populacao_urbana) AS populacao_urbana,
       SUM(f.populacao_rural)  AS populacao_rural,
       ROUND(SUM(f.populacao_urbana) / SUM(f.populacao) * 100, 2) AS pct_urbana
FROM {tabela('gold.fato_populacao_censo')} f
GROUP BY f.ano_censo
ORDER BY f.ano_censo
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Síntese executiva
# MAGIC
# MAGIC As respostas acima, resumidas em frases — geradas programaticamente a partir da Gold (nada de número digitado à mão).

# COMMAND ----------

# Síntese executiva calculada a partir das tabelas Gold
top1 = spark.sql(f"SELECT nome_municipio, sigla_uf, populacao FROM {tabela('gold.agg_ranking_municipios_2022')} WHERE ranking_nacional = 1").collect()[0]
reg_mais_cresce = spark.sql(f"SELECT territorio, variacao_percentual FROM {tabela('gold.agg_crescimento_populacional')} WHERE nivel = 'regiao' ORDER BY variacao_percentual DESC LIMIT 1").collect()[0]
mais_urb = spark.sql(f"SELECT sigla_uf, pct_populacao_urbana FROM {tabela('gold.agg_populacao_uf_censo')} WHERE ano_censo = 2022 ORDER BY pct_populacao_urbana DESC LIMIT 1").collect()[0]
mais_rural = spark.sql(f"SELECT sigla_uf, pct_populacao_urbana FROM {tabela('gold.agg_populacao_uf_censo')} WHERE ano_censo = 2022 ORDER BY pct_populacao_urbana ASC LIMIT 1").collect()[0]
br = {r["ano_censo"]: r for r in spark.sql(f"""
    SELECT ano_censo, SUM(populacao_urbana) AS urb, SUM(populacao_rural) AS rur
    FROM {tabela('gold.fato_populacao_censo')} GROUP BY ano_censo
""").collect()}

print(f"""SÍNTESE (Censo 2022, exceto onde indicado):
1. O município mais populoso do Brasil é {top1['nome_municipio']}-{top1['sigla_uf']}, com {top1['populacao']:,} habitantes.""".replace(",", "."))
print(f"2. A região que mais cresceu 2010→2022 foi a {reg_mais_cresce['territorio']} (+{reg_mais_cresce['variacao_percentual']}%).")
print(f"3. UF mais urbanizada: {mais_urb['sigla_uf']} ({mais_urb['pct_populacao_urbana']}% urbana) | menos urbanizada: {mais_rural['sigla_uf']} ({mais_rural['pct_populacao_urbana']}% urbana).")
print(f"4. População rural do Brasil: {br[2010]['rur']:,} (2010) → {br[2022]['rur']:,} (2022).""".replace(",", "."))