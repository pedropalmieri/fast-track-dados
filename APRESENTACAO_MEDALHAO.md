# Apresentação Simples — Pipeline End-to-End Medalhão no Databricks

**Autor:** Pedro Palmieri  
**Projeto:** Produção Científica Brasileira (OpenAlex + IBGE)  
**Ambiente:** Databricks Free Edition (Serverless, Unity Catalog, Delta Lake, Workflows e AI/BI Dashboard)

Aqui eu resumi, **de ponta a ponta e parte por parte**, como organizei o projeto, como cada camada funciona, **como executar** (no Databricks ou pelo terminal), **como validar cada etapa** e **o que os dados respondem na prática**.

---

## 1. Visão geral de ponta a ponta (como ficou)

Eu integro **duas APIs REST públicas (HTTPS porta 443)**:
- **OpenAlex** (`/works`, `/works/{id}`, `/institutions`): trabalhos científicos vinculados a instituições brasileiras, listas aninhadas de autores/instituições, citações, acesso aberto, tema principal e total nacional anual (`meta.count`).
- **IBGE Localidades** (`/municipios`, `/regioes`): tabela oficial de municípios brasileiros com hierarquia de estado (UF) e macrorregião.

O dado percorre **7 etapas orquestradas** (6 notebooks + 1 condição `If/Else`) dentro do catálogo **`workspace`** do Unity Catalog, 100% em computação **Serverless**, com guardrails de contrato/qualidade, logs estruturados por etapa e sem nenhuma credencial fixa no código:

```mermaid
flowchart LR
    API["APIs REST (HTTPS/443)\nOpenAlex + IBGE"] --> S0["00. Setup UC\nSchemas + Volume"]
    S0 --> S1["01. Landing / Raw\nVolume: ft_raw.landing\n(JSON por entidade/ano/mês/dia)"]
    S1 --> S2["02. Bronze (Delta)\nworkspace.ft_bronze\n(dados brutos fiéis + auditoria)"]
    S2 --> S3["03. Silver (Delta)\nworkspace.ft_silver\n(limpeza, explode, IBGE, MERGE + Logs)"]
    S3 --> COND{"If/Else\nverificar_novos_dados"}
    COND -->|"UPDATED"| S4["04. Gold (Delta + UC)\nworkspace.ft_gold\n(Star Schema + 6 Data Marts + Logs)"]
    S4 --> S5["05. Governança Delta\nHistory, Time Travel,\nOPTIMIZE, VACUUM, Comments"]
    COND -->|"NO_CHANGES"| SKIP["Gold preservada\n(SKIPPED / SUCCESS)"]
    S4 --> BI["AI/BI Dashboard\n10 datasets sobre ft_gold"]
```

### Mapa completo de entrada → saída por camada

| Etapa | Notebook / Artefato | Entrada | Saída no Databricks (`workspace`) |
|---|---|---|---|
| **00. Setup UC** | [`00_criar_estrutura_uc.sql`](databricks/notebooks/00_setup/00_criar_estrutura_uc.sql) | Parâmetros (`catalog`, nomes dos esquemas) | Esquemas `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` e Volume `ft_raw.landing` |
| **01. Ingestão** | [`01_ingestao_apis_landing.py`](databricks/notebooks/01_ingestao/01_ingestao_apis_landing.py) | APIs OpenAlex + IBGE (HTTPS) | JSONs em `/Volumes/workspace/ft_raw/landing/<entidade>/year=YYYY/month=MM/day=DD/<entidade>_<run_id>.json` + log em `gold_pipeline_step_log` |
| **02. Bronze** | [`02_landing_para_bronze.py`](databricks/notebooks/02_bronze/02_landing_para_bronze.py) | JSONs do Volume `landing` | 4 tabelas Delta em `ft_bronze`: `works`, `institutions`, `municipalities`, `coverage_manifest` + log por entidade |
| **03. Silver** | [`03_bronze_para_silver.py`](databricks/notebooks/03_silver/03_bronze_para_silver.py) | 4 tabelas da `ft_bronze` | 5 tabelas Delta em `ft_silver` (`MERGE INTO` com `IS DISTINCT FROM`) + `gold_pipeline_execution_log` e `gold_pipeline_step_log` |
| **Decisão `If/Else`** | `verificar_novos_dados` (no Job) | `taskValue: has_changes` | Só dispara Gold e Governança quando houver novidades (ou `force_gold = true`) |
| **04. Gold** | [`04_silver_para_gold.sql`](databricks/notebooks/04_gold/04_silver_para_gold.sql) | 5 tabelas da `ft_silver` | **13 tabelas Delta** em `ft_gold`: 4 dimensões + 1 fato + 6 Data Marts + 2 tabelas de log (todas comentadas no UC) |
| **05. Governança** | [`05_delta_timetravel_otimizacao.sql`](databricks/notebooks/05_governanca/05_delta_timetravel_otimizacao.sql) | Tabelas `ft_silver` e `ft_gold` | Histórico Delta, Time Travel (`VERSION AS OF`), `OPTIMIZE/ZORDER`, `VACUUM 168h` e auditoria UC |
| **Orquestração** | [`pipeline_medalhao_job.json`](databricks/workflows/pipeline_medalhao_job.json) | Parâmetros globais + cron `06:00 BRT` (`PAUSED`) | Workflow `fast-track-dados-pipeline-medalhao` (`job_id = 593704773841371`, `max_retries: 2`, `timeout_seconds: 600`) |
| **Dashboard** | [`producao_cientifica_br.lvdash.json`](databricks/dashboard/producao_cientifica_br.lvdash.json) | 10 datasets sobre `ft_gold` | AI/BI Dashboard `Producao Cientifica Brasileira - Gold (Medalhao)` |

---

## 2. Como executar e validar — Parte por Parte

Posso rodar **tudo de uma vez** pelo Workflow (Seção 3) ou **etapa por etapa** nos notebooks do Databricks. Abaixo deixei o roteiro individual de cada parte.

---

### Parte 0 — Setup no Unity Catalog (`00_criar_estrutura_uc.sql`)
- **O que faz:** cria os 4 esquemas da Arquitetura Medalhão (`ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold`) com descrições e o Volume gerenciado `landing`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/00_setup/00_criar_estrutura_uc`.
  2. Mantenha os widgets padrão (`catalog = workspace`, `raw_schema = ft_raw`, `bronze_schema = ft_bronze`, `silver_schema = ft_silver`, `gold_schema = ft_gold`).
  3. Clique em **Run all** (compute Serverless).
- **Como validar (SQL Editor ou no final do notebook):**
  ```sql
  SHOW SCHEMAS IN workspace LIKE 'ft_*';
  SHOW VOLUMES IN workspace.ft_raw;
  ```
- **Resultado esperado:** aparecem os 4 esquemas (`ft_bronze`, `ft_gold`, `ft_raw`, `ft_silver`) e o volume `landing`.

---

### Parte 1 — Ingestão via APIs REST para Landing (`01_ingestao_apis_landing.py`)
- **O que faz:**
  1. Valida conectividade HTTPS porta 443 nas duas APIs (`check_connectivity`).
  2. Coleta trabalhos brasileiros (`2023–2025`, 100/ano por padrão) com rate limit, timeout, retentativas logadas (`src/http_client.py`) e **guardrails de contrato de API** (`ApiContractError` em `src/pipeline_logging.py`).
  3. Expande automaticamente trabalhos com 100+ autores (`GET /works/{id}`) para não perder afiliações brasileiras cortadas na listagem.
  4. Busca detalhes das instituições brasileiras em lotes de 50 e baixa todos os municípios do IBGE (exigindo ≥ 5.500 registros e hierarquia UF/região intacta).
  5. Grava os 4 JSONs brutos em `year=YYYY/month=MM/day=DD`, releio cada arquivo para confirmar integridade, gravo o log em `gold_pipeline_step_log` e publico `run_id` + `extract_date` via `taskValues`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/01_ingestao/01_ingestao_apis_landing`.
  2. Confira os widgets: `start_year = 2023`, `end_year = 2025`, `max_pages = 1`, `per_page = 100`, `interval = 1.0`, `extract_date = ""` (vazio usa a data UTC de hoje).
  3. Clique em **Run all**.
- **Como validar (SQL Editor ou Catalog → `workspace.ft_raw` → Volumes → `landing`):**
  ```sql
  LIST '/Volumes/workspace/ft_raw/landing/works/year=2026/month=12/day=24';
  LIST '/Volumes/workspace/ft_raw/landing/institutions/year=2026/month=12/day=24';
  LIST '/Volumes/workspace/ft_raw/landing/municipalities/year=2026/month=12/day=24';
  LIST '/Volumes/workspace/ft_raw/landing/coverage_manifest/year=2026/month=12/day=24';
  ```
- **Resultado esperado:** arquivos `<entidade>_<run_id>.json` gravados em cada entidade na partição do dia; saída do notebook exibindo `"status": "ok"` (`works: 300`, `municipalities: 5571`, `coverage_manifest: 3`) e registro `SUCCESS` em `gold_pipeline_step_log`.

---

### Parte 2 — Camada Bronze em PySpark (`02_landing_para_bronze.py`)
- **O que faz:** lê os JSONs da partição do dia no Volume usando **PySpark** (com schemas explícitos preservando structs e arrays), aplica guardrail de volume mínimo por entidade (`municipalities >= 5500`, demais `>= 1`), grava como tabelas Delta gerenciadas em `workspace.ft_bronze` com `_ingested_at`, `_source_file`, `_extract_date` e `_run_id`, e registra o resultado de cada entidade em `gold_pipeline_step_log`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/02_bronze/02_landing_para_bronze`.
  2. Widgets padrão: `load_mode = append` (preserva histórico de execuções); `extract_date` e `run_id` ficam vazios quando rodado no Workflow (herdam via `taskValues`).
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  SELECT 'works' AS tabela, count(*) AS linhas FROM workspace.ft_bronze.works
  UNION ALL SELECT 'institutions', count(*) FROM workspace.ft_bronze.institutions
  UNION ALL SELECT 'municipalities', count(*) FROM workspace.ft_bronze.municipalities
  UNION ALL SELECT 'coverage_manifest', count(*) FROM workspace.ft_bronze.coverage_manifest;

  SELECT
      count(*) AS total_linhas,
      count(DISTINCT _run_id) AS execucoes_acumuladas,
      count_if(_ingested_at IS NULL OR _source_file IS NULL OR _extract_date IS NULL OR _run_id IS NULL) AS auditoria_nula,
      count_if(size(authorships) > 0) AS com_authorships_aninhado
  FROM workspace.ft_bronze.works;
  ```
- **Resultado esperado:** `auditoria_nula = 0`, `com_authorships_aninhado = total_linhas`, e em reexecuções `execucoes_acumuladas` sobe (após 4 runs: `works = 1.200` e `execucoes_acumuladas = 4`).

---

### Parte 3 — Camada Silver com Guardrails, Logs e `MERGE INTO` (`03_bronze_para_silver.py`)
- **O que faz:**
  1. Limpa textos, converte tipos (`DATE`, `INT`, `BIGINT`, `BOOLEAN`) e padroniza colunas em `snake_case`.
  2. Desaninha `authorships` → `institutions` com `explode` em PySpark e deduplica vínculos por `(work_id, institution_id)`.
  3. Desaninha a hierarquia do IBGE (`regiao-imediata.regiao-intermediaria.UF.regiao`) e cruza cidade + UF com `COLLATE UNICODE_CI_AI` + tradução explícita `Federal District` → `Distrito Federal`.
  4. Aplica **`MERGE INTO` com `IS DISTINCT FROM`** — só atualiza registros que realmente mudaram e preserva todos os dados anteriores sem duplicar.
  5. Roda guardrails de descarte (bloqueia se > 20% descartados), cobertura IBGE (alerta > 10%, bloqueia > 50%) e 7 checagens de integridade.
  6. Grava o log consolidado em `gold_pipeline_execution_log`, o log da etapa em `gold_pipeline_step_log` e publica `has_changes` para o `If/Else` do Workflow.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/03_silver/03_bronze_para_silver`.
  2. Widgets padrão: `catalog = workspace`, `bronze_schema = ft_bronze`, `silver_schema = ft_silver`, `gold_schema = ft_gold`, `force_gold = false`.
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- 1) Prova de idempotência: mesmo com 1.200 linhas na Bronze (4 runs), Silver mantém 300 trabalhos únicos
  SELECT 'bronze_works' AS origem, count(*) AS linhas FROM workspace.ft_bronze.works
  UNION ALL SELECT 'silver_works', count(*) FROM workspace.ft_silver.works
  UNION ALL SELECT 'silver_work_affiliations', count(*) FROM workspace.ft_silver.work_affiliations;

  -- 2) Qualidade de chaves e conciliação geográfica IBGE
  SELECT geo_status, count(*) AS vinculos
  FROM workspace.ft_silver.work_affiliations
  GROUP BY geo_status;

  -- 3) Logs gravados automaticamente no Unity Catalog
  SELECT * FROM workspace.ft_gold.gold_pipeline_execution_log ORDER BY executed_at_utc DESC LIMIT 5;
  SELECT stage, step_name, status, records_in, records_out, records_rejected, duration_ms, message
  FROM workspace.ft_gold.gold_pipeline_step_log ORDER BY logged_at_utc DESC LIMIT 10;
  ```
- **Resultado esperado:** `silver_works = 300`, `silver_work_affiliations = 562` (`539` `correspondencia_exata` + `23` `correspondencia_uf_traduzida`, 0 sem município) e logs registrados com `status = SUCCESS` / `NO_CHANGES` (ou `UPDATED`).

---

### Parte 4 — Camada Gold: Star Schema, 6 Data Marts e Comentários UC (`04_silver_para_gold.sql`)
- **O que faz:**
  1. Cria as **4 dimensões** (`dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`) e a **tabela fato** (`fct_producao_cientifica`, com `work_fractional_weight = 1 / instituições_no_trabalho`).
  2. Cria os **6 Data Marts analíticos** (`gold_annual_production`, `gold_institution_ranking`, `gold_geographic_distribution`, `gold_topic_trends`, `gold_collaboration_network` e `gold_regional_drivers`).
  3. Registra `COMMENT` nas tabelas e colunas principais da Gold no Unity Catalog (junto com as 2 tabelas de log, são **13 tabelas Gold** e **53 colunas** comentadas).
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/04_gold/04_silver_para_gold`.
  2. Widgets padrão: `catalog = workspace`, `silver_schema = ft_silver`, `gold_schema = ft_gold`.
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- 1) Integridade matemática do Star Schema (0 chaves órfãs e soma fracionária = 300.00)
  SELECT
      count(*) AS linhas_fato,
      count(DISTINCT f.work_id) AS trabalhos_distintos,
      round(sum(f.work_fractional_weight), 2) AS soma_peso_fracionario,
      count_if(t.year_key IS NULL) AS orfaos_tempo,
      count_if(i.institution_key IS NULL) AS orfaos_instituicao,
      count_if(tm.topic_key IS NULL) AS orfaos_tema,
      count_if(f.geo_key IS NOT NULL AND g.geo_key IS NULL) AS orfaos_geografia
  FROM workspace.ft_gold.fct_producao_cientifica f
  LEFT JOIN workspace.ft_gold.dim_tempo t ON t.year_key = f.year_key
  LEFT JOIN workspace.ft_gold.dim_instituicao i ON i.institution_key = f.institution_key
  LEFT JOIN workspace.ft_gold.dim_tema tm ON tm.topic_key = f.topic_key
  LEFT JOIN workspace.ft_gold.dim_geografia g ON g.geo_key = f.geo_key;

  -- 2) Série anual nacional vs. recorte coletado
  SELECT year, source_available_works, collected_works, national_growth_rate,
         oa_share, total_citations, multi_institution_share
  FROM workspace.ft_gold.gold_annual_production
  ORDER BY year;

  -- 3) Conferir comentários no Unity Catalog (esperado: 13 tabelas e 53 colunas)
  SELECT
      (SELECT count(*) FROM workspace.information_schema.tables
       WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS tabelas_comentadas,
      (SELECT count(*) FROM workspace.information_schema.columns
       WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS colunas_comentadas;
  ```
- **Resultado esperado:** `linhas_fato = 562`, `trabalhos_distintos = 300`, `soma_peso_fracionario = 300.00`, todos os órfãos = `0`, `tabelas_comentadas = 13` e `colunas_comentadas = 53`.

---

### Parte 5 — Recursos Delta Lake e Governança (`05_delta_timetravel_otimizacao.sql`)
- **O que faz:** exibe `DESCRIBE HISTORY`, compara snapshots via **Time Travel (`VERSION AS OF 0`, `1` e atual)**, compacta arquivos com `OPTIMIZE + ZORDER BY`, aplica `VACUUM RETAIN 168 HOURS` (7 dias) e audita os comentários via `information_schema`.
- **Como executar no Databricks:** abra `databricks/notebooks/05_governanca/05_delta_timetravel_otimizacao` e clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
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
- **Resultado esperado:** `versao_0_inicial` = `0`; `versao_1_primeiro_merge` = `300` trabalhos / `33.172` citações; `versao_atual` = `300` trabalhos / `33.172` citações (histórico Delta `v0 → v8`).

---

## 3. Como executar e validar o fluxo completo (Workflow + Dashboard + Terminal)

### Opção A — Pela interface do Databricks
1. **Executar o Workflow (atualização automatizada com `If/Else`):** abra **Workflows → Jobs → `fast-track-dados-pipeline-medalhao`** (`job_id = 593704773841371`).
   - O Job tem um **agendamento diário às 06:00 (Brasília)** salvo como **`PAUSED`** para demonstração (basta ativar em *Schedules & Triggers* quando quiser rodar diariamente).
   - Clique em **Run now**: a Silver compara os dados com `IS DISTINCT FROM` e grava `gold_pipeline_execution_log` e `gold_pipeline_step_log`.
   - Se houver novidades (ou passando `force_gold = true`), `verificar_novos_dados` dispara `silver_para_gold` → `governanca_delta`. Se não houver atualizações, registra **`NO_CHANGES`**, pula Gold/Governança (`SKIPPED`) preservando tudo e fecha o Job como **`SUCCESS`**.
2. **Abrir o AI/BI Dashboard:** abra **Dashboards → `Producao Cientifica Brasileira - Gold (Medalhao)`**.
   - No topo: filtro de **Ano**, KPIs de volume e os **3 KPIs de frescor** (**Última Execução (BRT)**, **Data Mais Recente nos Dados** e **Status `UPDATED / NO_CHANGES`**).
   - No corpo: evolução nacional, regiões (IBGE), top instituições, perfil de colaboração, **gráficos de temas e grandes áreas**, tabela de temas, **gráfico final de conclusão regional + síntese executiva** e tabela **Log de Execuções da Pipeline** no rodapé.

### Opção B — Pelo terminal (reprodução completa e auditoria automatizada)

Execute na raiz do repositório:

```bash
# 1. Rodar todos os 37 testes unitários offline (coleta, HTTP, guardrails, widgets, Star Schema e links)
.venv/bin/python -m unittest discover -s tests -v

# 2. Autenticar via OAuth no navegador (sem tokens nem senhas no repositório)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 3. Subir código/notebooks, atualizar o Workflow, publicar o AI/BI Dashboard e rodar o pipeline
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run

# 4. Rodar a auditoria automatizada de TODAS as camadas + todos os 10 datasets do Dashboard (23 checks)
.venv/bin/python databricks/scripts/validar_todas_camadas.py --profile fast-track

# 5. Exportar evidências de contagens, Time Travel e logs (execução + etapas)
.venv/bin/python databricks/scripts/coletar_evidencias.py --profile fast-track
```

**O que esperar em cada comando:**
- Comando 1: `Ran 37 tests ... OK`.
- Comando 3: Workflow conclui com `TERMINATED / SUCCESS` (atualizando Gold se houver novidades ou pulando com `NO_CHANGES`) e salva `workflow_run_evidencia.json` + `dashboard_evidencia.json`.
- Comando 4: imprime `"status": "passed"` com **23/23 checks `true`** (Landing, Bronze, Silver, Star Schema e 10/10 datasets do Dashboard) e salva `validacao_camadas_completa.json`.
- Comando 5: atualiza `auditoria_medalhao.json`, `logs_execucao_pipeline.json` e `logs_etapas_pipeline.json`.

---

## 4. Conclusão de negócio: o que os dados explicam sobre as diferenças regionais

O objetivo final do painel (fechado no gráfico de dispersão **`gold_regional_drivers`**) é responder **o que está por trás da concentração de publicações em certas regiões e universidades**:

1. **Densidade do ecossistema institucional (principal fator):** o volume de publicações por estado cresce quase linearmente com o número de **instituições ativas** (SP: 56 instituições → 119 trabalhos; RJ: 28 → 59; Sul/Nordeste com 6–19 instituições por estado). A produtividade média por instituição em estados do Nordeste e Norte (CE: 2,13; PE: 2,17; AM: 3,33) equivale ou supera a de SP (2,13).
2. **Efeito polo-âncora:** em estados com menos instituições, uma única universidade pública concentra grande parte do volume (BA e SC: 73,3%; CE: 70,6%; DF: 65,0%), enquanto polos mais densos como o RJ distribuem melhor a produção (27,1% na líder).
3. **Colaboração interestadual como alavanca:** regiões com menos instituições compensam atuando em rede — **66,7%** dos trabalhos do Centro-Oeste e **55,6%** do Norte envolvem coautoria com outros estados (contra **33,5%** no Sudeste), mantendo citações médias próximas às do Sudeste.
4. **Limite metodológico assumido:** os dados do OpenAlex + IBGE explicam estrutura institucional e colaboração em rede; para medir efeito de orçamento ou bolsas, seria necessário cruzar uma fonte específica de fomento (como CAPES/CNPq).

### Hipóteses explicativas e evoluções futuras (do macro ao micro)

Os resultados acima já mostram **o que acontece** na estrutura institucional do país, mas também abrem perguntas sobre **por que** determinados polos se concentraram em certas regiões. Como OpenAlex e IBGE Localidades não trazem orçamento, bolsas ou renda, deixo registradas as hipóteses que eu testaria nas próximas evoluções — aproveitando a própria Arquitetura Medalhão para plugar novas fontes sem refazer o pipeline:

- **Hipóteses macro para investigar:**
  - **Fomento estadual e federal:** estados com fundações de amparo bem financiadas (como FAPESP, FAPERJ e FAPEMIG) e maior participação em verbas CAPES/CNPq tendem a sustentar mais laboratórios e continuidade de pesquisa.
  - **Bolsistas e docentes com dedicação exclusiva:** universidades com mais pesquisadores em dedicação exclusiva têm mais tempo dedicado à pesquisa e maior cadência de publicações relevantes ao ano.
  - **Escala econômica e demográfica regional:** estados com maior PIB e população tendem a concentrar mais instituições e parceiros locais.
- **Roadmap natural de evolução dos dados:**
  1. **Macro enriquecido:** adicionar **IBGE SIDRA** (população e PIB por UF/município → *publicações por milhão de habitantes* e *por PIB*) e **Dados Abertos CAPES (Sucupira) / CNPq** (bolsas e fomento → *publicações por bolsista* e *por R$ investido*) como novas entidades na Landing → Bronze → Silver → Gold.
  2. **Micro (por universidade e cidade):** aprofundar em uma instituição ou cidade específica cruzando **Censo da Educação Superior / ENADE (INEP)** (docentes em dedicação exclusiva, bolsas de permanência e perfil socioeconômico dos alunos) com **IPCA regional / DIEESE** (custo de vida na cidade do campus).

---

## 5. Resumo dos resultados reais validados (`24/12/2026`)

| Dimensão validada | Resultado comprovado |
|---|---|
| **Workflow (`593704773841371`)** | 4 execuções `SUCCESS`: `239122077021383` (4m42s), `229986421438577` (3m49s), `176771330083717` (2m49s, `If/Else`) e `32764992518544` (3m19s, guardrails + logs) |
| **Landing (`ft_raw.landing`)** | 4 entidades × 4 arquivos em `year=2026/month=12/day=24/` |
| **Bronze (`ft_bronze`)** | `works`: 1.200 · `institutions`: 848 · `municipalities`: 22.284 · `coverage_manifest`: 12 · 0 nulos de auditoria |
| **Silver (`ft_silver`)** | `works`: 300 · `institutions`: 212 · `municipalities`: 5.571 · `work_affiliations`: 562 (100% IBGE) · `annual_coverage`: 3 |
| **Gold (`ft_gold`)** | **13 tabelas Delta** (4 dimensões + 1 fato com 0 órfãos e soma fracionária `300.00` + 6 Data Marts + 2 tabelas de log) |
| **Governança UC & Delta** | **13/13 tabelas** e **53 colunas** Gold comentadas; histórico `v0 → v8` com Time Travel e `VACUUM 168h` validados |
| **AI/BI Dashboard** | `Producao Cientifica Brasileira - Gold (Medalhao)` (`01f1ff9cc9591c72bf0cbd2c46fb9df6`) publicado com **10/10 datasets** válidos |
| **Qualidade & Segurança** | **37/37** testes locais `OK`, **23/23** checks ao vivo `passed`, zero credenciais expostas |
