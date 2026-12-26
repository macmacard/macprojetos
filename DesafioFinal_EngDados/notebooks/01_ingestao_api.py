# Databricks notebook source
# DBTITLE 1,Capa — Ingestão API
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 01: Ingestão via API REST (IBGE)
# MAGIC
# MAGIC **Papel da etapa:** extrair os dados das APIs públicas do IBGE de forma **resiliente** e aterrissar os JSONs originais no Volume do Unity Catalog, organizados por **entidade** e **partição temporal** (ano/mês/dia de extração). Nenhuma regra de negócio é aplicada aqui — fidelidade total à origem.
# MAGIC
# MAGIC ## Endpoints consumidos (5 entidades relacionadas)
# MAGIC
# MAGIC | Entidade | API | Recorte/fatiamento |
# MAGIC |---|---|---|
# MAGIC | `regioes` | Localidades v1 | Carga completa (5 registros) |
# MAGIC | `estados` | Localidades v1 | Carga completa (27 registros) |
# MAGIC | `municipios` | Localidades v1 | **Por UF** — 27 requisições (`/estados/{id}/municipios`) |
# MAGIC | `populacao_2022`, `area_2022`, `densidade_2022` | Agregados v3 (agregado 4714, Censo 2022) | **Por variável** — 3 requisições independentes com `N6[all]` |
# MAGIC | `populacao_situacao_2022` / `_2010` | SIDRA (tabelas 9923 e 202) | **Por UF** — 27 requisições cada (`n6/in n3 {id}`) |
# MAGIC
# MAGIC > Estratégia de recorte: listas de ids (`N6[id1|id2]`) estão atualmente com falha (HTTP 500) na API v3, por isso o agregado é fatiado por variável e o recorte por UF é feito nos endpoints Localidades e SIDRA — validado empiricamente na construção.
# MAGIC
# MAGIC ## Resiliência implementada (nível Pleno)
# MAGIC
# MAGIC Requisições com `http_get`: timeout, retry com backoff exponencial + jitter para 429/5xx e falhas de rede, e falha explícita ao esgotar tentativas. O progresso é registrado por entidade/UF para permitir reprocessamento seletivo via widgets (`uf_filtro`).

# COMMAND ----------

# DBTITLE 1,%run config
# MAGIC %run /Users/cardosoamelia2001@gmail.com/DesafioFinal_EngDados/00_config_utils

# COMMAND ----------

# DBTITLE 1,Conectividade
# MAGIC %md
# MAGIC ## 1. Validação de conectividade (fail fast)
# MAGIC
# MAGIC Antes de iniciar a extração, um **teste rápido de conectividade** com as três APIs garante que problemas de rede/porta sejam detectados na primeira etapa — exigência explícita do desafio para o ambiente Free Edition (HTTPS, porta 443).

# COMMAND ----------

# DBTITLE 1,Teste de conectividade
# Fail fast: se alguma API não responder, o pipeline falha aqui mesmo, antes de gravar qualquer dado
respostas = {
    "localidades": http_get(f"{API_LOCALIDADES}/regioes", "conectividade"),
    "agregados":   http_get(f"{API_AGREGADOS}/4714/periodos", "conectividade", timeout_seg=30),
    "sidra":       http_get(f"{API_SIDRA}/t/9923/n6/1100015/v/93/c1/6795", "conectividade", timeout_seg=30),
}
for nome, r in respostas.items():
    assert r["ok"], f"API {nome} fora do ar: {r}"
print("✔ Conectividade validada com as 3 APIs do IBGE (Localidades, Agregados e SIDRA).")

# COMMAND ----------

# DBTITLE 1,Regiões e estados
# MAGIC %md
# MAGIC ## 2. Entidades de cadastro (Localidades v1): regiões e estados
# MAGIC
# MAGIC Entidades pequenas de referência — a carga é completa e serve de "dimensões" para a hierarquia geográfica.

# COMMAND ----------

# DBTITLE 1,Extrair regiões e estados
# Regiões (5) e estados (27): carga completa com gravação raw idêntica à resposta da API
resumo_ingestao = []  # acumula estatísticas por entidade para o resumo final

r_regioes = http_get(f"{API_LOCALIDADES}/regioes", "regioes")
save_raw_json("regioes", "brasil", r_regioes["json"])
resumo_ingestao.append({"entidade": "regioes", "requisicoes": 1, "registros": len(r_regioes["json"])})

r_estados = http_get(f"{API_LOCALIDADES}/estados", "estados")
save_raw_json("estados", "brasil", r_estados["json"])
resumo_ingestao.append({"entidade": "estados", "requisicoes": 1, "registros": len(r_estados["json"])})

# Hierarquia de UF usada nos recortes seguintes (id numérico do IBGE + sigla)
estados_lista = [{"id": e["id"], "sigla": e["sigla"], "nome": e["nome"]} for e in r_estados["json"]]
ufs_processar = [e for e in estados_lista if UF_FILTRO in ("ALL", e["sigla"])]
print(f"UFs a processar: {[e['sigla'] for e in ufs_processar]}")

# COMMAND ----------

# DBTITLE 1,Municípios por UF
# MAGIC %md
# MAGIC ## 3. Municípios (Localidades v1) — recorte por UF
# MAGIC
# MAGIC A entidade central do projeto: **5.571 municípios** com estrutura **aninhada** (`microrregiao → mesorregiao → UF → regiao` e `regiao-imediata → regiao-intermediaria`), que exigirá desaninhamento na Silver.
# MAGIC
# MAGIC A extração é fatiada por UF (27 requisições): além de demonstrar o **recorte/paginação por identificador**, permite reprocessar apenas um estado via widget `uf_filtro` e reduz o impacto de uma falha isolada.

# COMMAND ----------

# DBTITLE 1,Extrair municípios por UF
# Municípios: 1 requisição por UF, com retry/backoff e aterrissagem por slice
municipios_por_uf = {}   # {sigla: lista de municípios} — reutilizado na sequência
falhas_uf = []

for uf in ufs_processar:
    try:
        r = http_get(f"{API_LOCALIDADES}/estados/{uf['id']}/municipios", f"municipios:{uf['sigla']}")
        save_raw_json("municipios", f"uf={uf['sigla']}", r["json"])
        municipios_por_uf[uf["sigla"]] = r["json"]
    except RuntimeError as e:
        # Uma UF isolada com falha definitiva não derruba a carga completa em modo 'all'
        log("municipios", f"FALHA em {uf['sigla']}: {e}")
        falhas_uf.append(uf["sigla"])

if falhas_uf:
    raise RuntimeError(f"Ingestão de municípios incompleta — UFs com falha: {falhas_uf}. Reexecute o pipeline (o modo incremental retoma apenas o que falta).")

total_municipios = sum(len(v) for v in municipios_por_uf.values())
resumo_ingestao.append({"entidade": "municipios", "requisicoes": len(municipios_por_uf), "registros": total_municipios})
print(f"Total de municípios extraídos: {total_municipios} em {len(municipios_por_uf)} UFs")

# COMMAND ----------

# DBTITLE 1,Agregado 4714
# MAGIC %md
# MAGIC ## 4. Censo 2022 — Agregados v3 (população, área e densidade)
# MAGIC
# MAGIC Agregado **4714** ("População Residente, Área territorial e Densidade demográfica", Censo 2022), nível territorial `N6` (município).
# MAGIC
# MAGIC Fatiamento **por variável** (93 = população, 6318 = área km², 614 = densidade hab/km²): três requisições independentes — cada uma com retry próprio, cada uma gerando seu arquivo raw por variável. O recorte temporal também é nativo (parâmetro `periodos`), permitindo cargas incrementais por período.

# COMMAND ----------

# DBTITLE 1,Extrair agregado 4714 por variável
# Censo 2022 por variável (agregado 4714): 3 requisições independentes e resilientemente isoladas
for nome_entidade, cfg in [(k, v) for k, v in ENTIDADES.items() if v["tipo"] == "agregado"]:
    url = (f"{API_AGREGADOS}/{cfg['agregado']}/periodos/{cfg['periodo']}"
           f"/variaveis/{cfg['variavel']}?localidades=N6[all]")
    r = http_get(url, nome_entidade)
    save_raw_json(nome_entidade, f"var={cfg['variavel']}", r["json"])
    # Cada item da resposta carrega 'resultados' com as séries por município — contamos as localidades retornadas
    n_localidades = sum(len(item["resultados"][0]["series"]) for item in r["json"])
    resumo_ingestao.append({"entidade": nome_entidade, "requisicoes": 1, "registros": n_localidades})

# COMMAND ----------

# DBTITLE 1,SIDRA urbano/rural
# MAGIC %md
# MAGIC ## 5. População urbana/rural (SIDRA) — Censos 2022 e 2010
# MAGIC
# MAGIC O endpoint de valores da API Agregados v3 devolve apenas a categoria "Total" das classificações, então a quebra por **situação do domicílio** (urbana/rural) vem do **SIDRA** (API oficial de valores do IBGE):
# MAGIC
# MAGIC - Tabela **9923** — População residente por situação do domicílio, Censo **2022**;
# MAGIC - Tabela **202** — População residente por sexo e situação do domicílio, Censo **2010** (uso `c2/0` para fixar sexo = Total).
# MAGIC
# MAGIC Recorte por UF: `n6/in n3 {id_uf}` (municípios dentro da UF), com as categorias de situação (`c1/all`). São 27 requisições por censo — 54 no total, todas com retry.

# COMMAND ----------

# DBTITLE 1,Extrair SIDRA por UF
# SIDRA por UF: população urbana/rural dos Censos 2022 e 2010
for nome_entidade, cfg in [(k, v) for k, v in ENTIDADES.items() if v["tipo"] == "sidra"]:
    total_registros = 0
    reqs = 0
    for uf in ufs_processar:
        # sintaxe SIDRA: municipios (n6) dentro da UF (in n3 {id}), categorias de situação (c1/all);
        # na tabela 202 (Censo 2010) fixamos também sexo = Total (c2/0)
        sufixo = "/c2/0" if cfg["tabela"] == "202" else ""
        url = f"{API_SIDRA}/t/{cfg['tabela']}/n6/in%20n3%20{uf['id']}/v/93/c1/all{sufixo}"
        r = http_get(url, f"{nome_entidade}:{uf['sigla']}")
        linhas = r["json"][1:]  # a 1ª linha do SIDRA é o cabeçalho dos nomes de colunas
        save_raw_json(nome_entidade, f"uf={uf['sigla']}", linhas)
        total_registros += len(linhas)
        reqs += 1
    resumo_ingestao.append({"entidade": nome_entidade, "requisicoes": reqs, "registros": total_registros})
    log(nome_entidade, f"concluído: {reqs} requisições, {total_registros} linhas")

# COMMAND ----------

# DBTITLE 1,Resumo ingestão
# MAGIC %md
# MAGIC ## 6. Resumo da ingestão
# MAGIC
# MAGIC Consolidação do lote extraído: entidade, nº de requisições e registros aterrissados no Volume. Este resumo é a evidência de auditoria da extração e fica registrado no output do Job.

# COMMAND ----------

# DBTITLE 1,Exibir resumo da ingestão
# Resumo do lote: exibido como tabela e gravado também como JSON de auditoria no Volume
df_resumo = spark.createDataFrame(resumo_ingestao)
display(df_resumo)

save_raw_json("_auditoria_ingestao", f"batch={BATCH_ID}", {
    "batch_id": BATCH_ID,
    "data_referencia": DATA_REFERENCIA,
    "uf_filtro": UF_FILTRO,
    "modo_carga": MODO_CARGA,
    "resumo": resumo_ingestao,
})
print(f"\n✔ Ingestão concluída — lote {BATCH_ID} aterrissado em {VOLUME_RAW}")