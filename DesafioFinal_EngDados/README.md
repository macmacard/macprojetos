# Desafio Final — Fast Track 3 Engenharia de Dados (Tiller Petrobras)

## Pipeline de Dados End-to-End no Databricks — Censo Demográfico IBGE (Arquitetura Medalhão)

**Aluno(a):** nível Pleno &nbsp;|&nbsp; **Ambiente:** Databricks Free Edition (computação Serverless) &nbsp;|&nbsp; **Stack:** Python, PySpark, Spark SQL, Delta Lake, Unity Catalog, Lakeflow Jobs, AI/BI Dashboards

---

## 1. Problema de negócio

O IBGE publica os resultados do Censo Demográfico 2022 em APIs públicas (Localidades v1, Agregados v3 e SIDRA), mas os dados chegam em estruturas aninhadas, espalhadas em vários endpoints e sem modelo pronto para análise. O objetivo deste projeto é construir um **pipeline de dados end-to-end** que extraia esses dados de forma resiliente, os organize em um **lakehouse governado** (Arquitetura Medalhão) no **Unity Catalog**, com **Delta Lake** (ACID, versionamento e Time Travel), e entregue um **modelo analítico dimensional** capaz de responder perguntas de negócio sobre população, urbanização e crescimento demográfico do Brasil.

**Perguntas de negócio respondidas (camada Gold):**

1. Quais os 10 municípios mais populosos do Brasil no Censo 2022 (ranking nacional e por UF)?
2. Como a população cresceu entre os Censos 2010 e 2022, por região e por UF?
3. Qual o grau de urbanização (população urbana vs. rural) por UF em 2022?
4. Quais os municípios mais densamente povoados e como os municípios se distribuem por faixa populacional?
5. Qual a evolução da população urbana vs. rural do Brasil entre os dois censos?

## 2. Fonte de dados (APIs REST do IBGE)

| Entidade | API | Recorte / fatiamento |
|---|---|---|
| `regioes` (5) | Localidades v1 | Carga completa |
| `estados` (27) | Localidades v1 | Carga completa |
| `municipios` (5.571) | Localidades v1 | **Por UF** — 27 requisições (`/estados/{id}/municipios`), estrutura aninhada (microrregião → mesorregião → UF → região) |
| `populacao_2022`, `area_2022`, `densidade_2022` | Agregados v3 (agregado 4714, Censo 2022) | Por variável (93 = população, 6318 = área km², 614 = densidade), nível N6 (município) |
| `pop_urbana_rural_2022`, `pop_urbana_rural_2010` | SIDRA (tabelas 9923 e 202) | Por UF, quebra por situação do domicílio (urbana/rural) |

Todas as chamadas usam **HTTPS (porta 443)**, compatível com as restrições de rede do Databricks Free Edition, com **retry + backoff exponencial + jitter** para falhas temporárias (429/5xx), timeout por requisição e validação de conectividade *fail-fast* na primeira etapa.

## 3. Arquitetura (Medalhão no Unity Catalog)

```
APIs IBGE (HTTPS)
        │  Python requests + retry/backoff (Notebook 01)
        ▼
┌─────────────────────────────────────────────────────────────────────┐
│ LANDING / RAW — Volume UC /Volumes/fasttrack3/raw/landing            │
│ JSONs originais por <entidade>/ano=YYYY/mes=MM/dia=DD/ (fidelidade)   │
└─────────────────────────────────────────────────────────────────────┘
        │  PySpark read_json (Notebook 02) + metadados de auditoria
        ▼
┌─────────────────────────────────────────────────────────────────────┐
│ BRONZE — fasttrack3.bronze (tabelas Delta gerenciadas)               │
│ Carga fiel + _ingestao_ts, _source_file, partição de extração        │
└─────────────────────────────────────────────────────────────────────┘
        │  PySpark (Notebook 03): tipagem, snake_case, desaninhamento,
        │  dedup por chave de negócio, DQ e MERGE incremental (upsert)
        ▼
┌─────────────────────────────────────────────────────────────────────┐
│ SILVER — fasttrack3.silver (tabelas Delta gerenciadas)               │
│ silver.regioes / estados / municipios / populacao_censo               │
└─────────────────────────────────────────────────────────────────────┘
        │  Spark SQL (Notebook 04): modelo dimensional estrela + agregados
        ▼
┌─────────────────────────────────────────────────────────────────────┐
│ GOLD — fasttrack3.gold                                               │
│ dim_municipio, fato_populacao_censo, agg_ranking_municipios_2022,     │
│ agg_crescimento_populacional, agg_populacao_uf_censo,                 │
│ agg_faixa_populacional_2022 (+ comentários no catálogo)              │
└─────────────────────────────────────────────────────────────────────┘
        │
        ▼  Análise de negócio (05) e Governança Delta: Time Travel,
           DESCRIBE HISTORY, OPTIMIZE/ZORDER, VACUUM (06)
```

## 4. Estrutura do repositório

```
DesafioFinal_EngDados/
├── notebooks/
│   ├── 00_config_utils.py         # Widgets, constantes UC, http_get resiliente, landing helpers (modularização via %run)
│   ├── 01_ingestao_api.py         # Extração IBGE → JSONs no Volume (entidade + partição ano/mês/dia)
│   ├── 02_bronze.py               # Volume → Delta Bronze (fidelidade + auditoria) e validações
│   ├── 03_silver.py               # Tipagem, desaninhamento, dedup, DQ e MERGE incremental (idempotente)
│   ├── 04_gold.py                 # Modelo estrela (dim/fato) + agregados de alta performance
│   ├── 05_analise_negocio.py      # 5 perguntas de negócio respondidas com Spark SQL
│   └── 06_governanca_delta.py     # Time Travel, DESCRIBE HISTORY, OPTIMIZE/ZORDER, VACUUM
├── Censo Demografico Brasil.lvdash.json   # Dashboard AI/BI publicado sobre a camada Gold
├── Apresentacao_DesafioFinal_EngDados.pdf # Apresentação em PDF com o resumo da entrega
├── README.md                  # este documento
└── evidencias/
    └── job_config.json       # configuração exportada do Workflow (DAG de tarefas)
```

## 5. Modelo de dados da camada Gold

**Estrela:**

- `gold.dim_municipio` — dimensão dos 5.571 municípios: nomes normalizados, UF, região, meso/microrregião, área km², densidade, faixa populacional;
- `gold.fato_populacao_censo` — fato por município × censo (2010/2022): população total, urbana e rural.

**Agregados de alta performance (pré-calculados):**

- `gold.agg_ranking_municipios_2022` — ranking nacional e por UF de população (P1) e densidade (P4);
- `gold.agg_crescimento_populacional` — variação absoluta/% 2010→2022 por região e UF (P2);
- `gold.agg_populacao_uf_censo` — população e % urbana por UF × censo (P3);
- `gold.agg_faixa_populacional_2022` — nº de municípios por faixa de população (P4).

Tabelas e colunas principais documentadas com **comentários no Unity Catalog** (descoberta de dados).

## 6. Parametrização, orquestração e Delta Lake

- **Widgets** (`data_referencia`, `uf_filtro`, `modo_carga`) definidos no notebook 00 e consumidos por todas as camadas — sem valores fixos no código;
- **Workflow multi-tarefa** (Lakeflow Jobs): `ingestao_api → bronze → silver → gold`, ramificando para `analise_negocio` e `governanca_delta` após a Gold, com dependências entre tarefas e **repasse dos parâmetros** (`uf_filtro`, `modo_carga`) do job para os widgets;
- **Idempotência**: a Silver recebe carga incremental via `MERGE` (upsert por chave de negócio) — reexecuções não geram duplicidades; `modo_carga=full` reconstrói as tabelas;
- **Delta Lake**: `DESCRIBE HISTORY` (histórico de transações), **Time Travel** (`VERSION AS OF`), `OPTIMIZE` + `ZORDER BY` (compactação de pequenos arquivos) e `VACUUM` com retenção explícita.

## 7. Instruções de execução

1. Importe os notebooks (arquivos `.py` acima) para o Databricks em uma pasta `DesafioFinal_EngDados`;
2. Ajuste, se necessário, o nome do catálogo na constante `CATALOGO` do notebook `00_config_utils` (padrão `fasttrack3` — o pipeline cria catálogo, esquemas e volume automaticamente);
3. Execute os notebooks em ordem (00 não executa carga; 01→06), **ou** dispare o Workflow `DesafioFinal_EngDados - Pipeline Medalhao IBGE Censo` (DAG em `evidencias/job_config.json`), informando opcionalmente `uf_filtro` (ex.: `SP`) e `modo_carga` (`incremental` ou `full`);
4. Acompanhe os resultados nas tabelas `fasttrack3.gold.*`, as respostas de negócio no output da tarefa `analise_negocio` e a visão executiva no Dashboard AI/BI **Censo Demografico Brasil**.

> Nenhuma credencial é necessária: todas as APIs são públicas. Nenhum segredo está exposto no código.

## 8. Dashboard AI/BI (consumo da camada Gold)

O dashboard **Censo Demografico Brasil** (`Censo Demografico Brasil.lvdash.json`) publica a visão executiva da Gold em duas páginas:

- **Panorama Nacional** — KPIs (população 203,1 M; 87,4% urbana; 5.570 municípios; +6,5% 2010→2022), top 10 municípios, população urbana × rural por censo, municípios por faixa populacional e crescimento por região;
- **Urbanização e UFs** — grau de urbanização por UF em 2022 (colorido por região), crescimento populacional por UF e top 10 municípios por densidade demográfica;
- **Filtros globais** de Região e UF recortam gráficos e tabelas em todas as páginas.

Os dados são consumidos por 6 datasets (4 *metric views* locais sobre a Gold + 2 SQL), e as consultas de todos os widgets foram validadas com sucesso.

## 9. Evidências da entrega

- `evidencias/job_config.json` — configuração exportada do Workflow (DAG de tarefas e parâmetros);
- `Censo Demografico Brasil.lvdash.json` — Dashboard AI/BI publicado sobre a camada Gold;
- `Apresentacao_DesafioFinal_EngDados.pdf` — apresentação resumida da entrega (10 páginas);
- Execução concluída com sucesso disponível na página do job no workspace Databricks (run completo: ingestão → gold → análise/governança).
