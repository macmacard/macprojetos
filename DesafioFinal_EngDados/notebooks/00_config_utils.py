# Databricks notebook source
# DBTITLE 1,Capa — Configuração e Utilidades
# MAGIC %md
# MAGIC # Fast Track 3 — Notebook 00: Configuração e Utilidades Compartilhadas
# MAGIC
# MAGIC Este notebook **não executa carga alguma**: ele centraliza tudo que é compartilhado pelas demais etapas do pipeline (configuração, parametrização via widgets e funções utilitárias), sendo referenciado por `%run` em cada notebook de camada — prática de **modularização e reaproveitamento de código** exigida no nível Pleno.
# MAGIC
# MAGIC **O que está aqui:**
# MAGIC - Widgets de parametrização dinâmica (data de referência, UF e modo de carga);
# MAGIC - Constantes de arquitetura (catálogo/esquemas/volume no Unity Catalog);
# MAGIC - Dicionário com os endpoints da API do IBGE;
# MAGIC - Funções utilitárias: `http_get` (requisições resilientes com retry/backoff), `log`, `raw_path`/`save_raw_json` (aterrissagem no Volume) e `listar_arquivos_raw`.
# MAGIC
# MAGIC > Fonte de dados: APIs públicas do **IBGE** (Localidades, Agregados e SIDRA), todas via HTTPS padrão (porta 443), compatíveis com as restrições de rede do Databricks Free Edition.

# COMMAND ----------

# DBTITLE 1,Widgets
# MAGIC %md
# MAGIC ## 1. Widgets — parametrização dinâmica do pipeline
# MAGIC
# MAGIC Nenhum valor de execução é fixo no código: data de referência, filtro de UF e modo de carga chegam por **widgets**, que podem ser alterados na UI do notebook ou **repassados pelo Databricks Workflow** (parâmetros da tarefa casam-se ao nome do widget). Isso evita reprocessamentos e permite cargas totais ou recortes por estado.

# COMMAND ----------

# DBTITLE 1,Widgets de parametrização
# Widgets de parametrização (usados por todas as camadas):
#  - data_referencia : data base da execução (partição ano/mês/dia da landing e auditoria);
#  - uf_filtro       : 'all' para Brasil completo ou uma sigla (ex.: 'SP') para recorte incremental;
#  - modo_carga      : 'full' reconstrói as tabelas | 'incremental' faz upsert idempotente na Silver.
import datetime

_hoje = datetime.date.today().strftime("%Y-%m-%d")

dbutils.widgets.text("data_referencia", _hoje, "Data de referência (YYYY-MM-DD)")
dbutils.widgets.dropdown("uf_filtro", "all", ["all"] + sorted([
    "AC","AL","AP","AM","BA","CE","DF","ES","GO","MA","MT","MS","MG",
    "PA","PB","PR","PE","PI","RJ","RN","RS","RO","RR","SC","SP","SE","TO"
]), "UF (recorte de extração)")
dbutils.widgets.dropdown("modo_carga", "incremental", ["incremental", "full"], "Modo de carga")

# Leitura dos valores correntes (o Workflow injeta valores por meio dos mesmos nomes)
DATA_REFERENCIA = dbutils.widgets.get("data_referencia")
UF_FILTRO       = dbutils.widgets.get("uf_filtro").upper()
MODO_CARGA      = dbutils.widgets.get("modo_carga")

# Identificador único do lote (batch) — usado nas colunas de auditoria da Bronze/Silver
BATCH_ID = f"{DATA_REFERENCIA.replace('-', '')}T{datetime.datetime.now().strftime('%H%M%S')}"

print(f"data_referencia = {DATA_REFERENCIA} | uf_filtro = {UF_FILTRO} | modo_carga = {MODO_CARGA}")
print(f"BATCH_ID = {BATCH_ID}")

# COMMAND ----------

# DBTITLE 1,Arquitetura Medalhão
# MAGIC %md
# MAGIC ## 2. Arquitetura — constantes do Unity Catalog
# MAGIC
# MAGIC Todo o projeto vive no catálogo dedicado **`fasttrack3`**, respeitando os três níveis de governança do Unity Catalog (Catálogo → Esquema → Tabela/Volume). Nada depende de caminhos legados ou armazenamento temporário:
# MAGIC
# MAGIC | Camada | Esquema | Conteúdo |
# MAGIC |---|---|---|
# MAGIC | Landing/Raw | `fasttrack3.raw` | Volume UC `landing` com os JSONs originais por entidade e partição temporal |
# MAGIC | Bronze | `fasttrack3.bronze` | Tabelas Delta gerenciadas com fidelidade da origem + auditoria |
# MAGIC | Silver | `fasttrack3.silver` | Tabelas Delta tratadas, deduplicadas e com carga incremental (MERGE) |
# MAGIC | Gold | `fasttrack3.gold` | Modelo dimensional (estrela) e agregados para BI |

# COMMAND ----------

# DBTITLE 1,Constantes de arquitetura e endpoints
# Constantes de arquitetura no Unity Catalog
CATALOGO   = "fasttrack3"
SCHEMA_RAW, SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD = "raw", "bronze", "silver", "gold"

# Volume de landing: JSONs originais organizados por <entidade>/ano=YYYY/mes=MM/dia=DD/
VOLUME_RAW = f"/Volumes/{CATALOGO}/{SCHEMA_RAW}/landing"

# Endpoints públicos do IBGE (HTTPS, porta 443 — requisito do Free Edition)
API_LOCALIDADES = "https://servicodados.ibge.gov.br/api/v1/localidades"
API_AGREGADOS   = "https://servicodados.ibge.gov.br/api/v3/agregados"
API_SIDRA       = "https://apisidra.ibge.gov.br/values"

# Dicionário central das entidades extraídas (fonte única de verdade da ingestão)
ENTIDADES = {
    "regioes": {
        "descricao": "Regiões do Brasil (5 registros)",
        "tipo": "localidades",
    },
    "estados": {
        "descricao": "Unidades da Federação (27 registros)",
        "tipo": "localidades",
    },
    "municipios": {
        "descricao": "Municípios brasileiros com hierarquia aninhada (microrregião → mesorregião → UF → região)",
        "tipo": "localidades_por_uf",
    },
    "populacao_2022": {
        "descricao": "Censo 2022 — População residente (variável 93, agregado 4714) por município",
        "tipo": "agregado",
        "agregado": "4714", "periodo": "2022", "variavel": "93",
    },
    "area_2022": {
        "descricao": "Censo 2022 — Área da unidade territorial em km² (variável 6318, agregado 4714)",
        "tipo": "agregado",
        "agregado": "4714", "periodo": "2022", "variavel": "6318",
    },
    "densidade_2022": {
        "descricao": "Censo 2022 — Densidade demográfica hab/km² (variável 614, agregado 4714)",
        "tipo": "agregado",
        "agregado": "4714", "periodo": "2022", "variavel": "614",
    },
    "populacao_situacao_2022": {
        "descricao": "Censo 2022 — População por situação do domicílio (urbana/rural), SIDRA tabela 9923",
        "tipo": "sidra", "tabela": "9923", "ano": "2022",
    },
    "populacao_situacao_2010": {
        "descricao": "Censo 2010 — População por situação do domicílio (urbana/rural), SIDRA tabela 202",
        "tipo": "sidra", "tabela": "202", "ano": "2010",
    },
}

print(f"Catálogo: {CATALOGO} | Volume raw: {VOLUME_RAW}")
print(f"Entidades mapeadas: {len(ENTIDADES)}")

# COMMAND ----------

# DBTITLE 1,Utilidades HTTP
# MAGIC %md
# MAGIC ## 3. Utilidades — log e requisição HTTP resiliente
# MAGIC
# MAGIC A função `http_get` encapsula o padrão de **resiliência** exigido no nível Pleno:
# MAGIC
# MAGIC - **Timeout** por requisição (evita travar a execução);
# MAGIC - **Retry com backoff exponencial + jitter** para falhas temporárias (status 429, 500, 502, 503, 504 e exceções de rede);
# MAGIC - **Falha rápida e explícita** (com diagnóstico) quando o número de tentativas se esgota;
# MAGIC - **Log estruturado** de cada chamada (status, tentativa, bytes e duração) para auditoria da extração.

# COMMAND ----------

# DBTITLE 1,Função http_get resiliente
import json
import os
import random
import time
import requests


def log(entidade: str, mensagem: str) -> None:
    """Log padronizado com timestamp — facilita acompanhar a execução no Job."""
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] [{entidade}] {mensagem}")


# Status HTTP que justificam nova tentativa (falhas temporárias / rate limit)
_STATUS_RETENTAVEL = {429, 500, 502, 503, 504}


def http_get(url: str, entidade: str = "pipeline", tentativas: int = 4,
             timeout_seg: int = 90) -> dict:
    """
    GET resiliente com retry e backoff exponencial + jitter.

    Retorna dict com: ok (bool), status (int), json (objeto), url e duracao_seg.
    Após esgotar as tentativas, levanta RuntimeError — o pipeline falha de forma
    explícita em vez de gravar dados incompletos em silêncio.
    """
    ultimo_erro = None
    for tentativa in range(1, tentativas + 1):
        inicio = time.time()
        try:
            resp = requests.get(url, timeout=timeout_seg)
            duracao = round(time.time() - inicio, 1)
            kb = round(len(resp.content) / 1024, 1)

            if resp.status_code == 200:
                log(entidade, f"HTTP 200 em {duracao}s ({kb} KB) — tentativa {tentativa}")
                return {"ok": True, "status": 200, "json": resp.json(), "url": url, "duracao_seg": duracao}

            if resp.status_code in _STATUS_RETENTAVEL and tentativa < tentativas:
                ultimo_erro = f"HTTP {resp.status_code}"
                espera = 2 ** tentativa + random.random()          # backoff exponencial + jitter
                log(entidade, f"HTTP {resp.status_code} (temporário) — nova tentativa em {espera:.1f}s")
                time.sleep(espera)
                continue

            # Erro definitivo (4xx que não é 429, ou 5xx sem tentativas restantes)
            raise RuntimeError(f"{entidade}: falha definitiva HTTP {resp.status_code} em {url} — {resp.text[:300]}")

        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            ultimo_erro = repr(e)
            if tentativa == tentativas:
                break
            espera = 2 ** tentativa + random.random()
            log(entidade, f"falha de rede ({type(e).__name__}) — nova tentativa em {espera:.1f}s")
            time.sleep(espera)

    raise RuntimeError(f"{entidade}: esgotadas {tentativas} tentativas para {url}. Último erro: {ultimo_erro}")

# COMMAND ----------

# DBTITLE 1,Landing no Volume
# MAGIC %md
# MAGIC ## 4. Aterrissagem no Volume (Landing / Raw)
# MAGIC
# MAGIC Os JSONs originais são persistidos **sem qualquer alteração** no Volume do Unity Catalog, em diretórios com **partição temporal Hive-style** (`ano=`/`mes=`/`dia=`), o que garante:
# MAGIC
# MAGIC - **Rastreabilidade**: todo dado Bronze sabe de qual arquivo veio (`_source_file`) e de qual data de extração (`ano/mes/dia` inferidos como colunas de partição na leitura);
# MAGIC - **Reprocessamento seletivo**: é possível recarregar apenas a partição de um dia;
# MAGIC - **Fidelidade**: o payload gravado é exatamente o que a API respondeu.

# COMMAND ----------

# DBTITLE 1,Funções de landing no Volume
def raw_path(entidade: str, slice_nome: str = "brasil") -> str:
    """
    Caminho de aterrissagem no Volume UC para a data de referência corrente:
    /Volumes/fasttrack3/raw/landing/<entidade>/ano=YYYY/mes=MM/dia=DD/<entidade>__<slice>.json
    O slice nomeia o recorte da extração (ex.: uf=SP, var=93 ou 'brasil' para carga completa).
    """
    ano, mes, dia = DATA_REFERENCIA.split("-")
    diretorio = f"{VOLUME_RAW}/{entidade}/ano={ano}/mes={mes}/dia={dia}"
    return f"{diretorio}/{entidade}__{slice_nome}.json"


def save_raw_json(entidade: str, slice_nome: str, payload) -> str:
    """Grava o payload JSON original no Volume UC e retorna o caminho completo."""
    caminho = raw_path(entidade, slice_nome)
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
    log(entidade, f"JSON salvo: {caminho} ({round(os.path.getsize(caminho)/1024,1)} KB)")
    return caminho


def listar_arquivos_raw(entidade: str) -> list:
    """Lista (recursivamente) todos os arquivos JSON já aterrissados de uma entidade."""
    base = f"{VOLUME_RAW}/{entidade}"
    return sorted(
        os.path.join(raiz, arq)
        for raiz, _, arquivos in os.walk(base)
        for arq in arquivos
        if arq.endswith(".json")
    )

# COMMAND ----------

# DBTITLE 1,Helpers de camadas
# MAGIC %md
# MAGIC ## 5. Helpers de camadas (Bronze → Gold)
# MAGIC
# MAGIC Funções que evitam repetição de strings de tabela entre os notebooks das camadas e garantem que todos apontem sempre para o mesmo catálogo/esquemas.

# COMMAND ----------

# DBTITLE 1,Função tabela e estrutura UC
def tabela(caminho_relativo: str) -> str:
    """Monta o nome completo da tabela UC a partir de 'esquema.tabela'. Ex.: tabela('bronze.municipios')."""
    esquema, tabela_nome = caminho_relativo.split(".")
    return f"{CATALOGO}.{esquema}.{tabela_nome}"


def criar_estrutura_uc() -> None:
    """Garante que catálogo, esquemas e volume existam (idempotente)."""
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
    for esquema in [SCHEMA_RAW, SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{esquema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{SCHEMA_RAW}.landing")
    log("uc", f"Estrutura garantida: catálogo {CATALOGO} + esquemas raw/bronze/silver/gold + volume landing")


# Execução na carga deste notebook: a estrutura é garantida em qualquer execução do pipeline
criar_estrutura_uc()