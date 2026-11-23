# Desafio 01 — Trilha de Engenharia de Dados
## Pipeline Clima × Feriados Nacionais do Brasil

Pipeline **resiliente** de extração, transformação e disponibilização de dados em
**Python + SQL (DuckDB)**, consumindo **duas APIs públicas de domínios distintos**
e entregando uma camada final em **Parquet (Snappy) particionada por ano/mês**, com
**validações automatizadas de data quality**, **relatório de auditoria** e
**dashboard AI/BI** com visuais interativos.

---

## 1. Arquitetura

```
[BrasilAPI /feriados/v1/{ano}]──┐
                                ├─> data/raw/*.json (payload bruto p/ auditoria)
[Open-Meteo /v1/archive]────────┘          │
                                           v
                              DuckDB: staging + SQL analítico
                        (UNNEST/EXPLODE · T1 tipos/datas · T2 nulos ·
                         T3 dedup · T4 JOIN por data · T5 enriquecimento)
                                           │
                                           v
              output/clima_feriados/ano=YYYY/mes=M/*.parquet  (Snappy)
                                           │
                                           v
              reports/data_quality_report.json + .csv  (17 validações)
```

### Fontes de dados (2 APIs públicas, domínios distintos)

| API | Domínio | Documentação | Uso no pipeline |
| --- | --- | --- | --- |
| **BrasilAPI** | Dados públicos brasileiros | https://brasilapi.com.br/api/feriados/v1/{ano} | Feriados nacionais de 2025 e 2026 (14 por ano) |
| **Open-Meteo** | Meteorologia | https://open-meteo.com/en/docs/historical-weather-api | Histórico climático diário de 5 capitais (São Paulo, Rio de Janeiro, Brasília, Salvador, Manaus), de 2025-01-01 até ~hoje−7 dias |

Nenhuma das duas exige chave de API; o gerenciamento de credenciais está implementado
mesmo assim (variáveis de ambiente) para o caso de uso com APIs autenticadas.

---

## 2. Como executar

Pré-requisito: **Python 3.10+** (testado no 3.12).

```bash
# 1) (Opcional) configure variáveis de ambiente — as APIs são abertas,
#    então o pipeline funciona sem este passo
cp .env.example .env

# 2) Execução ponta a ponta (instala dependências + roda o pipeline)
bash run.sh

# 3) Código de saída 0 = pipeline OK e todas as validações PASS
echo $?
```

Saídas geradas:

* `output/clima_feriados/ano=*/mes=*/` — dataset final (Parquet, Snappy)
* `reports/data_quality_report.json` e `.csv` — relatório de qualidade/auditoria
* `data/raw/*.json` — payloads brutos das APIs (trilha de auditoria)

Executar via módulo (equivalente):
```bash
python3 -m pip install -r requirements.txt
python3 -m src.main
```

---

## 3. Variáveis de ambiente

Todas têm valor padrão seguro (veja `src/config.py`); configure via arquivo `.env`
(**nunca commitado** — está no `.gitignore`) ou direto no ambiente.

| Variável | Padrão | Descrição |
| --- | --- | --- |
| `BRASILAPI_BASE_URL` | `https://brasilapi.com.br/api` | Base da BrasilAPI |
| `OPENMETEO_ARCHIVE_URL` | `https://archive-api.open-meteo.com/v1/archive` | Base do histórico Open-Meteo |
| `BRASILAPI_TOKEN` | *(vazio)* | Token opcional (header `Authorization: Bearer`) |
| `OPENMETEO_APIKEY` | *(vazio)* | Chave opcional (header `X-Open-Meteo-Api-Key`) |
| `REQUEST_TIMEOUT_S` | `30` | Timeout por requisição HTTP |
| `MAX_RETRIES` | `3` | Tentativas por requisição |
| `RETRY_BACKOFF_S` | `1.5` | Base do backoff exponencial |
| `RATE_LIMIT_INTERVAL_S` | `0.5` | Intervalo mínimo entre chamadas |
| `FERIADOS_ANOS` | `2025,2026` | Anos de feriados a extrair |
| `CLIMA_START` | `2025-01-01` | Início da janela climática |
| `CLIMA_END` | *hoje − 7 dias* | Fim da janela (a API de histórico tem ~5 dias de defasagem) |

---

## 4. Transformações implementadas (5 obrigatórias, todas em SQL)

| # | Transformação | Detalhe |
| --- | --- | --- |
| **T1** | Padronização de tipos e datas | `CAST` estrito em `DATE`; `TRY_CAST` em numéricos (sujo→NULL→T2); `year()`/`month()` derivam o particionamento |
| **T2** | Tratamento de nulos | chuva NULL→0 mm; temperatura NULL→média do mês da cidade (sazonalidade); vento NULL→média da cidade; `LEFT JOIN` sem par→'Não é feriado' |
| **T3** | Deduplicação | `ROW_NUMBER() OVER (PARTITION BY cidade, data)` — 1 linha por chave de negócio |
| **T4** | Cruzamento das fontes | `LEFT JOIN` clima × feriados **por data**, com subconsulta deduplicada (defesa contra multiplicação de linhas) |
| **T5** | Enriquecimento de métricas | `amplitude_termica`, `temperatura_media`, `chuva_7d_mm` (janela móvel 7 dias), `categoria_chuva`, `categoria_termica` |

**Desaninhamento (EXPLODE/UNNEST):** o Open-Meteo devolve, por cidade, um struct
`daily` com arrays paralelos. O SQL `UNNEST(list_zip(...))` zipea as posições
correspondentes e explode em linhas (5 linhas → 3.420 linhas cidade×dia) — o mesmo
papel de `explode`/`arrays_zip` no Spark.

---

## 5. Data Quality

Validações executadas **sobre o Parquet final** (o artefato que o consumidor lê):

| Categoria | Regras |
| --- | --- |
| Schema | 20 colunas/tipos conforme contrato (incluindo `ano`/`mes` das partições Hive) |
| Null ratio | 0% nas chaves; ≤5% nas medidas |
| Unicidade | `(cidade, data)` único |
| Intervalo | −5≤t_max≤55 °C; −5≤t_min≤45; t_min≤t_max; chuva/vento≥0; data dentro da janela; partição consistente com a data |
| Volumetria | linhas = nº cidades × nº dias da janela (detecta perdas silenciosas) |

Resultado da última execução: **17/17 PASS** (`reports/data_quality_report.*`).
O processo devolve **código de saída 1** se qualquer validação falhar (CI/CD-ready).

---

## 6. Estrutura do repositório

```
Desafio01-EngDados/
├── src/                     # pipeline modular (type hints + docstrings "por quê")
│   ├── config.py            #    configuração via variáveis de ambiente (.env/os.getenv)
│   ├── http_client.py       #    rate-limiting + retentativas com backoff exponencial
│   ├── extract.py           #    extração BrasilAPI + Open-Meteo (+ payload bruto p/ auditoria)
│   ├── transform.py         #    staging + UNNEST + T1..T5 (SQL DuckDB) + Parquet particionado
│   ├── data_quality.py      #    validações automatizadas + relatório JSON/CSV
│   └── main.py              #    orquestrador ponta a ponta (código de saída = status DQ)
├── notebooks/
│   ├── 01_pipeline_clima_feriados   # execução comentada do pipeline (o porquê de cada comando)
│   └── 02_apresentacao_instrutor    # apresentação narrativa, feature a feature
├── output/                  # dataset final: clima_feriados/ano=YYYY/mes=M/*.parquet (Snappy)
├── reports/                 # data_quality_report.json + data_quality_report.csv
├── data/raw/                # payloads brutos das APIs (auditoria/reprodutibilidade)
├── run.sh                   # execução ponta a ponta (uma linha)
├── requirements.txt         # dependências exatas
├── .env.example             # modelo de variáveis de ambiente (sem credenciais)
├── .gitignore               # exclui .env (segurança) e artefatos transitórios
├── APRESENTACAO.md          # apresentação em slides (markdown)
├── Clima x Feriados Dashboard.lvdash.json  # dashboard AI/BI (KPIs, tendências, filtros)
├── docs/                      # dashboard_clima_feriados.png (imagem do dashboard)
└── README.md
```

## 7. Schema do dataset final (`output/clima_feriados`)

| Coluna | Tipo | Origem |
| --- | --- | --- |
| `cidade`, `uf`, `regiao` | VARCHAR | cadastro da extração (contexto anotado no payload) |
| `latitude`, `longitude` | DOUBLE | Open-Meteo |
| `data` | DATE | Open-Meteo (arrays aninhados explodidos) |
| `t_max`, `t_min`, `chuva_mm`, `vento_max` | DOUBLE | Open-Meteo (T1/T2) |
| `eh_feriado` | INTEGER | JOIN com BrasilAPI (T4) |
| `nome_feriado`, `tipo_feriado` | VARCHAR | BrasilAPI (T4) |
| `amplitude_termica`, `temperatura_media`, `chuva_7d_mm` | DOUBLE | T5 |
| `categoria_chuva`, `categoria_termica` | VARCHAR | T5 |
| `ano`, `mes` | BIGINT (pastas Hive) | particionamento |

Última execução: **3.420 linhas** = 5 cidades × 684 dias (2025-01-01 a 2026-11-15),
130 linhas marcadas como feriado nacional, 0 duplicatas, 0 nulos nas colunas críticas.

---

## 8. Dashboard AI/BI (visualização)

![Dashboard Clima x Feriados — Visão Geral](docs/dashboard_clima_feriados.png)

*Figura: visão geral do dashboard AI/BI "Clima x Feriados" — KPIs, tendências de
temperatura/chuva, heatmap, categorias e Top 10 feriados mais quentes*

O dataset final também está materializado como tabela Unity Catalog
`workspace.default.clima_feriados` (3.420 linhas × 20 colunas — mesma volumetria
validada pelo DQ) e consumido por um **dashboard AI/BI**
(`Clima x Feriados Dashboard.lvdash.json`, neste diretório), com 15 visuais:

* **KPIs**: 3.420 registros (cidade × dia), 5 cidades, 130 registros em feriado
  nacional, 14,3 mil mm de chuva acumulada;
* **Temperatura média por mês e cidade** (linha) e **heatmap cidade × mês**;
* **Chuva acumulada por cidade** (Manaus lidera, ~4.679 mm) e **participação
  mensal por cidade** (área 100%);
* **Feriados com mais registros de chuva** (Carnaval lidera, 16) e
  **distribuição por categoria térmica**;
* **Top 10 feriados mais quentes** (recorde: Nossa Senhora Aparecida/Manaus,
  34,8 °C) e **amplitude térmica média por cidade**;
* **Filtros interativos** de cidade, período e categoria de chuva — cruzam
  automaticamente todos os visuais.

Os visuais leem uma *metric view* (7 dimensões, 11 medidas) sobre a tabela,
garantindo agregações consistentes entre widgets. Para recriar: no Databricks,
importe o arquivo `.lvdash.json` (Workspace → Import) ou abra-o no editor de
dashboards com o warehouse padrão.
