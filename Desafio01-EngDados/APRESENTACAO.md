# Apresentação — Desafio 01 · Trilha de Engenharia de Dados
### Pipeline Clima × Feriados Nacionais · Amelia Cardoso

> Slides de apresentação ao instrutor. Cada seção detalha uma feature, a decisão
técnica e a evidência. Números reais da última execução (17/17 validações PASS).

---

## Slide 1 · O problema e a solução

**Desafio:** pipeline resiliente de extração, transformação e disponibilização de
dados com Python e SQL — simulando a rotina real de Engenharia de Dados.

**Solução entregue:**

* 2 **APIs públicas de domínios distintos** → BrasilAPI (feriados BR) + Open-Meteo (meteorologia)
* **SQL analítico** (DuckDB) para desaninhamento e transformações
* Camada final em **Parquet + Snappy, particionada por ano/mês**
* **Data quality automatizada** com relatório de auditoria JSON + CSV
* Execução ponta a ponta em **uma linha**: `bash run.sh`

**Por que essa combinação?** O DuckDB roda SQL analítico (EXPLODE/UNNEST, windows,
JOINs) e grava Parquet particionado nativamente, sem servidor — o mesmo vocabulário
do Spark SQL, reprodutível em qualquer máquina.

---

## Slide 2 · Arquitetura do pipeline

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

Cobertura: **5 capitais** (São Paulo, Rio, Brasília, Salvador, Manaus) × **684 dias**
(2025-01-01 a 2026-11-15) = **3.420 linhas** na camada final.

---

## Slide 3 · Feature 1 — Extração de 2 APIs de domínios distintos

| API | Domínio | O que fornece | Chamadas |
| --- | --- | --- | --- |
| BrasilAPI | Dados públicos BR | Feriados nacionais 2025 + 2026 (28 registros) | 2 |
| Open-Meteo | Meteorologia | Clima diário das 5 capitais (arrays aninhados) | 1 (multi-cidade) |

**Decisões:**

* **Uma única chamada** ao Open-Meteo para as 5 cidades (menos requisições, menos superfície de falha);
* **Payload bruto salvo** em `data/raw/` com timestamp UTC → auditoria + reexecução da transformação **sem nova chamada HTTP**;
* **Fail-fast**: o formato do payload é validado na origem — se a API mudar o contrato, o erro estoura na extração, não 3 etapas depois.

---

## Slide 4 · Feature 2 — Resiliência HTTP

Toda chamada externa passa por `src/http_client.py`:

| Mecanismo | Como | Por quê |
| --- | --- | --- |
| Rate-limiting | intervalo mínimo entre chamadas, `time.monotonic()` | respeita o limite das APIs (evita 429/ban); `monotonic` não sofre ajuste de NTP |
| Retentativas | backoff **exponencial + jitter** (1,5→2,3→3,4 s, máx. 3) | falhas transitórias se resolvem sozinhas; jitter evita *thundering herd* |
| Retry-After | header da API tem prioridade | respeita a janela que a própria API pede |
| Classificação de erros | 429/5xx/timeout retentam; 4xx falha já | retentar erro do cliente só queima cota |
| Timeout | em toda requisição | API lenta nunca trava o pipeline |
| Auditoria | `EstatisticasHTTP` (chamadas/tentativas/retentativas) | vai para o relatório de qualidade |

Evidência: na execução, **3 chamadas, 0 retentativas** — e o rate limiter foi
demonstrado medindo 500 ms reais entre liberações (notebook 01).

---

## Slide 5 · Feature 3 — Segurança de credenciais

* Configuração **100% via variáveis de ambiente** (`os.getenv` + `.env`);
* `.env` no `.gitignore` — **nunca commitado**; o modelo `.env.example` vai sem valores;
* Tokens opcionais entram nos headers **apenas se definidos** (as duas APIs são
abertas, mas o pipeline já está pronto se exigirem chave no futuro);
* `Settings` é um **dataclass frozen** — imutável durante a execução.

---

## Slide 6 · Feature 4 — Desaninhamento via SQL (EXPLODE/UNNEST)

O Open-Meteo devolve, por cidade, um struct `daily` com **arrays paralelos**:

```json
"daily": {"time": ["2025-01-01", "2025-01-02"],
          "temperature_2m_max": [29.3, 26.8], ...}
```

Desaninhado **100% em SQL** (papel do `explode`/`arrays_zip` no Spark):

```sql
FROM stg_clima c,
     UNNEST(list_zip(c.dias_arr, c.t_max_arr, c.t_min_arr,
                     c.chuva_arr, c.vento_arr)) AS u
```

* `list_zip` junta as posições correspondentes dos arrays em um tuple por dia —
  garante que os valores de um dia nunca se misturem com os de outro;
* `UNNEST` explode cada tuple em uma linha: **5 linhas → 3.420 linhas** (cidade × dia).

---

## Slide 7 · Feature 5 — As 5 transformações obrigatórias (T1..T5)

| # | Transformação | Como | Estratégia |
| --- | --- | --- | --- |
| T1 | Tipos e datas | `CAST(data AS DATE)`, `TRY_CAST(... AS DOUBLE)`, `year()/month()` | data com CAST **estrito** (contrato); numérico sujo → NULL → tratado na T2 |
| T2 | Nulos | `COALESCE` por coluna | chuva→0 (dia seco); temperatura→média do mês da cidade (sazonalidade); vento→média da cidade |
| T3 | Deduplicação | `ROW_NUMBER() OVER (PARTITION BY cidade, data)` | desempate determinístico; **0 duplicatas** no final |
| T4 | JOIN das fontes | `LEFT JOIN clima × feriados ON data` | mantém TODOS os dias, marca os feriados; subconsulta deduplicada evita multiplicação |
| T5 | Enriquecimento | colunas derivadas + window | amplitude térmica, temperatura média, chuva 7 dias, categorias de chuva/temperatura |

**Ordem deliberada:** dedup (T3) antes da imputação (T2) para as médias não serem
contaminadas por duplicatas.

Resultado do cruzamento (T4): **130 linhas de feriado** = 26 datas × 5 cidades.

---

## Slide 8 · Feature 6 — Persistência de alta performance

```sql
COPY (SELECT * FROM clima_feriados ORDER BY data)
TO 'output/clima_feriados' (FORMAT PARQUET, PARTITION_BY (ano, mes),
                            COMPRESSION SNAPPY, OVERWRITE_OR_IGNORE 1)
```

* **Parquet colunar** — ler poucas colunas não varre as demais;
* **Snappy** — compressão rápida, melhor custo-benefício (padrão do setor);
* **Particionamento `ano=/mes=`** estilo Hive — query temporal poda arquivos inteiros
  (**23 partições** geradas);
* **Idempotente** por partição — reexecutar nunca falha.

---

## Slide 9 · Feature 7 — Data Quality + relatório de auditoria

Validações **sobre o Parquet final** (o que o consumidor lê de verdade):

| Categoria | Regras | Resultado |
| --- | --- | --- |
| Schema | 20 colunas/tipos do contrato | PASS |
| Null ratio | 0% chaves, ≤5% medidas | PASS (0% em todas) |
| Unicidade | `(cidade, data)` único | PASS (3.420 = 3.420) |
| Intervalo | faixas plausíveis, janela, consistência partição×data | PASS (0 violações) |
| Volumetria | linhas = 5 cidades × 684 dias | PASS (3.420 = 3.420) |

**17/17 PASS.** Saídas: `reports/data_quality_report.json` (auditoria completa com
contexto de execução, métricas da transformação e chamadas HTTP) + `.csv`.
Status FAIL ⇒ **código de saída 1** (integração CI/CD).

---

## Slide 10 · Resultados que o dataset já responde

* Volume: 3.420 linhas · 23 partições · 2025 (1.825) + 2026 (1.595)
* Cruzamento: 130 dias-cidade em feriado nacional
* Exemplo de pergunta respondida — "em quantas cidades choveu em cada feriado?":
  Carnaval 16/20, Confraternização mundial 10/20, Finados 10/20...
* Chuva acumulada no período: Manaus 4.679 mm > São Paulo 2.980 > Salvador 2.569 >
  Brasília 2.137 > Rio 1.914 — coerente com os climas conhecidos das capitais.

---

## Slide 11 · Como reproduzir + critérios atendidos

```bash
cp .env.example .env   # opcional (APIs abertas)
bash run.sh            # extração → transformação → Parquet → data quality
echo $?                # 0 = sucesso (17/17 PASS)
```

| Critério de avaliação | Evidência |
| --- | --- |
| Engenharia de Software | `src/` modular com type hints e docstrings; `run.sh`; `requirements.txt`; README |
| Qualidade Técnica (SQL) | UNNEST, window functions, QUALIFY, JOIN — transformações 100% em SQL |
| Robustez | rate-limiting, backoff+jitter, classificação de erros, timeout, fail-fast |
| Governança | contrato de schema, 17 validações, relatório JSON/CSV, payload bruto auditável |
| Visualização | dashboard AI/BI (15 visuais + filtros) criado a partir dos dados tratados |

**Materiais de apoio:** notebook `01_pipeline_clima_feriados` (execução comentada,
célula a célula, com o porquê de cada comando), notebook `02_apresentacao_instrutor`
(esta apresentação, executável, com evidências lidas do dataset final),
dashboard AI/BI `Clima x Feriados Dashboard.lvdash.json` e sua imagem em
`docs/dashboard_clima_feriados.png`.

---

## Slide 12 · Bônus — Dashboard AI/BI sobre os dados tratados

![Dashboard Clima x Feriados](docs/dashboard_clima_feriados.png)

**Este dashboard é a etapa final do pipeline: visualização dos dados já tratados.**

Fluxo: Parquet final (validado, 17/17 PASS) → tabela Unity Catalog
`workspace.default.clima_feriados` → *metric view* (7 dimensões, 11 medidas) → 15 visuais.

* **KPIs**: 3.420 registros (5 cidades × 684 dias), 130 em feriado nacional,
  14,3 mil mm de chuva acumulada;
* **Temperatura média por mês/cidade** e **heatmap cidade × mês** — da `temperatura_media` (T5);
* **Chuva acumulada e participação mensal por cidade** — `SUM(chuva_mm)` sobre a base
  deduplicada (T3); Manaus lidera com ~4.679 mm;
* **Feriados com mais registros de chuva** — resultado direto do JOIN clima × feriados (T4);
* **Categorias térmica/de chuva** — colunas derivadas no enriquecimento (T5);
* **Top 10 feriados mais quentes** — recorde: Nossa Senhora Aparecida/Manaus, 34,8 °C;
* **Filtros interativos** de cidade, período e categoria de chuva cruzam todos os visuais.

**Por que importa:** como o dashboard consome a camada tratada, cada visual carrega as
garantias do pipeline — `(cidade, data)` único, 0% nulos críticos, tipos padronizados
e volumetria conferida. É a demonstração de que o dataset final está pronto para consumo
por analistas e ferramentas de BI.
