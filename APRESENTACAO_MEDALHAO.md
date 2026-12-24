# Apresentação Simples — Pipeline End-to-End Medalhão no Databricks

**Autor:** Pedro Palmieri  
**Projeto:** Produção Científica Brasileira (OpenAlex + IBGE)  
**Ambiente:** Databricks Free Edition (Serverless, Unity Catalog, Delta Lake, Workflows e AI/BI Dashboard)

Este guia resume, de forma direta e prática, **como o projeto ficou**, **como ele funciona por dentro** e o **passo a passo para verificar e validar tudo** no Databricks e pelo terminal.

---

## 1. Como ficou o projeto

O pipeline busca dados de **duas APIs públicas (HTTPS porta 443)** — **OpenAlex** (trabalhos científicos, autores, instituições, temas e citações) e **IBGE Localidades** (municípios, estados e regiões oficiais) — e organiza todo o ciclo de vida do dado no **Unity Catalog** (`workspace`) seguindo a **Arquitetura Medalhão**:

```mermaid
flowchart LR
    API["APIs REST\nOpenAlex + IBGE"] --> RAW["1. Landing / Raw\nVolume: workspace.ft_raw.landing\n(JSON por entidade e data)"]
    RAW --> BRONZE["2. Bronze (Delta)\nworkspace.ft_bronze\n(dados fiéis + auditoria)"]
    BRONZE --> SILVER["3. Silver (Delta)\nworkspace.ft_silver\n(limpeza, explode, IBGE, MERGE)"]
    SILVER --> GOLD["4. Gold (Delta + UC)\nworkspace.ft_gold\n(Star Schema + 5 Marts)"]
    GOLD --> BI["5. Consumo & Governança\nAI/BI Dashboard + Time Travel\nOPTIMIZE + VACUUM"]
```

### O que existe em cada lugar
- **No repositório Git:**
  - `databricks/notebooks/` — os **6 notebooks** (Python, PySpark e Spark SQL), organizados por camada (`00_setup` até `05_governanca`).
  - `src/` — módulos Python reutilizáveis entre os notebooks (`http_client.py`, `medalhao_ingest.py`, `databricks_utils.py`).
  - `databricks/workflows/pipeline_medalhao_job.json` — definição do **Databricks Workflow** (6 tarefas encadeadas).
  - `databricks/dashboard/producao_cientifica_br.lvdash.json` — **AI/BI Dashboard** conectado à camada Gold.
  - `databricks/evidencias/` — exportações reais do Job, runs concluídos, auditoria de camadas e Time Travel.
  - `docs/arquitetura/MEDALHAO_DATABRICKS.md` — documentação técnica completa com diagramas.
- **No Databricks (`workspace`):**
  - `workspace.ft_raw.landing` (Volume)
  - `workspace.ft_bronze` (4 tabelas Delta)
  - `workspace.ft_silver` (5 tabelas Delta com `MERGE INTO`)
  - `workspace.ft_gold` (10 tabelas Delta: 4 dimensões + 1 fato + 5 data marts, todas comentadas no catálogo)

---

## 2. Como funciona (passo a passo das 6 etapas)

Tudo é executado automaticamente pelo Workflow **`fast-track-dados-pipeline-medalhao`** em computação **Serverless**, com parâmetros dinâmicos via **widgets** e repasse de `run_id` / `extract_date` via `taskValues`:

1. **Setup (`00_criar_estrutura_uc.sql`):** cria os esquemas `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` e o Volume `landing` no catálogo `workspace`.
2. **Ingestão (`01_ingestao_apis_landing.py`):**
   - Valida conectividade HTTPS nas duas APIs logo no início.
   - Coleta trabalhos brasileiros de 2023 a 2025 com controle de taxa, timeout e retry (`HttpClient`).
   - Quando um trabalho tem 100+ autores, busca o registro individual para não perder afiliações brasileiras truncadas.
   - Salva os JSONs originais no Volume organizados por **entidade e data de extração**:  
     `/Volumes/workspace/ft_raw/landing/<entidade>/year=YYYY/month=MM/day=DD/<entidade>_<run_id>.json`.
3. **Bronze (`02_landing_para_bronze.py`):** lê os JSONs com **PySpark** preservando listas e objetos aninhados e grava como tabelas Delta gerenciadas (`works`, `institutions`, `municipalities`, `coverage_manifest`), acrescentando `_ingested_at`, `_source_file`, `_extract_date` e `_run_id`.
4. **Silver (`03_bronze_para_silver.py`):**
   - Padroniza colunas em `snake_case`, converte tipos (`DATE`, `INT`, `BIGINT`, `BOOLEAN`) e descarta inconsistências.
   - Desaninha `authorships` → `institutions` com `explode` e cruza cidade + UF com o IBGE (incluindo a tradução explícita `Federal District` → `Distrito Federal`).
   - Atualiza as 5 tabelas com **`MERGE INTO` idempotente** (reexecutar o pipeline atualiza registros sem duplicar).
   - Roda verificações automáticas de qualidade (unicidade de chaves, datas, citações e integridade referencial); se algo falhar, interrompe antes da Gold.
5. **Gold (`04_silver_para_gold.sql`):**
   - Cria o **Star Schema**: `dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema` e a fato `fct_producao_cientifica` (no grão trabalho × instituição, com `work_fractional_weight` para evitar dupla contagem).
   - Cria **5 tabelas analíticas** respondendo às 5 perguntas de negócio:
     1. `gold_annual_production` — evolução nacional (`meta.count`) vs. recorte coletado.
     2. `gold_institution_ranking` — ranking anual e acumulado de instituições brasileiras.
     3. `gold_geographic_distribution` — distribuição por região, estado e município.
     4. `gold_topic_trends` — principais temas de pesquisa e acesso aberto.
     5. `gold_collaboration_network` — trabalhos de instituição única vs. multi-institucionais e interestaduais.
   - Documenta todas as tabelas e colunas principais no Unity Catalog com `COMMENT`.
6. **Governança Delta (`05_delta_timetravel_otimizacao.sql`):** registra `DESCRIBE HISTORY`, demonstra **Time Travel (`VERSION AS OF`)**, compacta arquivos com `OPTIMIZE + ZORDER BY`, aplica `VACUUM RETAIN 168 HOURS` (7 dias) e audita os comentários da Gold via `information_schema`.

---

## 3. Como verificar no Databricks (roteiro passo a passo para apresentação)

### Passo 1 — Conferir o Workflow (DAG e execuções)
1. Abra **Workflows → Jobs** no Databricks e clique em **`fast-track-dados-pipeline-medalhao`** (`job_id = 593704773841371`).
2. Mostre a aba **Tasks** (DAG encadeado com as 6 etapas) e os **Parameters** configurados no Job.
3. Mostre a aba **Runs** com as **2 execuções concluídas com sucesso** (`239122077021383` e `229986421438577`).

### Passo 2 — Navegar nas camadas pelo Catalog Explorer
Abra **Catalog → `workspace`** e mostre rapidamente os 4 esquemas:
- **`ft_raw` → Volumes → `landing`:** pastas separadas por entidade (`works`, `institutions`, `municipalities`, `coverage_manifest`) e partição `year=2026/month=12/day=24/`.
- **`ft_bronze`:** abra `works` → aba **Sample Data** para mostrar as colunas de auditoria (`_ingested_at`, `_source_file`, `_extract_date`, `_run_id`) e os arrays aninhados intactos.
- **`ft_silver`:** abra `work_affiliations` para mostrar os dados desaninhados e enriquecidos com município/UF/região do IBGE.
- **`ft_gold`:** abra `fct_producao_cientifica` e `gold_annual_production` → mostre os **comentários das tabelas e colunas** visíveis diretamente no catálogo.

### Passo 3 — Rodar 4 consultas rápidas no SQL Editor

```sql
-- 1) Provar idempotência: Bronze acumulou 2 runs (600), Silver manteve 300 sem duplicar
SELECT 'bronze_works' AS camada, count(*) AS linhas FROM workspace.ft_bronze.works
UNION ALL
SELECT 'silver_works' AS camada, count(*) AS linhas FROM workspace.ft_silver.works
UNION ALL
SELECT 'silver_affiliations' AS camada, count(*) AS linhas FROM workspace.ft_silver.work_affiliations;
```

```sql
-- 2) Provar Time Travel e histórico de versões Delta (v0 criação, v1 1º MERGE, v4 2º MERGE)
DESCRIBE HISTORY workspace.ft_silver.works;

SELECT 'versao_0_inicial' AS snapshot, count(*) AS trabalhos, coalesce(sum(citations), 0) AS citacoes
FROM workspace.ft_silver.works VERSION AS OF 0
UNION ALL
SELECT 'versao_1_primeiro_merge', count(*), coalesce(sum(citations), 0)
FROM workspace.ft_silver.works VERSION AS OF 1
UNION ALL
SELECT 'versao_atual', count(*), coalesce(sum(citations), 0)
FROM workspace.ft_silver.works;
```

```sql
-- 3) Conferir a Gold (evolução nacional vs. recorte) e a integridade do Star Schema
SELECT year, source_available_works, collected_works, oa_share, total_citations, multi_institution_share
FROM workspace.ft_gold.gold_annual_production
ORDER BY year;

SELECT count(*) AS vinculos_fato, count(DISTINCT work_id) AS trabalhos_distintos,
       round(sum(work_fractional_weight), 2) AS soma_peso_fracionario
FROM workspace.ft_gold.fct_producao_cientifica;
```

```sql
-- 4) Conferir governança: tabelas e colunas comentadas na Gold no Unity Catalog
SELECT table_name, comment
FROM workspace.information_schema.tables
WHERE table_schema = 'ft_gold'
ORDER BY table_name;
```

### Passo 4 — Mostrar o AI/BI Dashboard
1. Abra **Dashboards** no menu lateral e clique em **`Producao Cientifica Brasileira - Gold (Medalhao)`**.
2. Use o filtro interativo de **Ano** no topo para filtrar os KPIs, o gráfico de evolução nacional, regiões (IBGE), top instituições, perfil de colaboração e tabela de temas.

---

## 4. Como validar tudo pelo terminal (passo a passo)

Na raiz do projeto:

```bash
# 1) Rodar os 30 testes unitários locais (offline, sem credenciais)
.venv/bin/python -m unittest discover -s tests -v

# 2) Fazer login OAuth na Databricks CLI (abre o navegador; nenhuma senha/token no código)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 3) (Opcional) Publicar notebooks, Workflow, Dashboard e disparar uma nova execução completa
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run

# 4) Rodar a auditoria automatizada de todas as camadas + 6 queries do Dashboard (esperado: status passed, 19/19)
.venv/bin/python databricks/scripts/validar_todas_camadas.py --profile fast-track

# 5) Coletar evidências atualizadas de contagens, Time Travel e comentários no UC
.venv/bin/python databricks/scripts/coletar_evidencias.py --profile fast-track
```

---

## 5. Números reais já validados (`24/12/2026`)

| Verificação | Resultado observado |
|---|---|
| **Workflow (`593704773841371`)** | 2 execuções completas `SUCCESS` (4m42s e 3m49s) |
| **Landing (`ft_raw.landing`)** | 4 entidades × 2 execuções particionadas em `year=2026/month=12/day=24/` |
| **Bronze (`ft_bronze`)** | `works`: 600 · `institutions`: 424 · `municipalities`: 11.142 · `coverage_manifest`: 6 |
| **Silver (`ft_silver` pós-`MERGE`)** | `works`: 300 · `institutions`: 212 · `municipalities`: 5.571 · `work_affiliations`: 562 (100% IBGE) · `annual_coverage`: 3 |
| **Gold (`ft_gold`)** | 10 tabelas Delta (4 dimensões + 1 fato com 0 chaves órfãs e soma fracionária `300.00` + 5 marts) |
| **Governança UC & Delta** | 10/10 tabelas e 47 colunas Gold comentadas; histórico Delta v0→v6 com Time Travel validado |
| **Testes e auditoria** | **30/30** testes unitários `OK` + **19/19** verificações ao vivo `passed` (incluindo 6/6 queries do Dashboard) |
