# Apresentação Simples — Pipeline End-to-End Medalhão no Databricks

**Autor:** Pedro Palmieri  
**Projeto:** Produção Científica Brasileira (OpenAlex + IBGE)  
**Ambiente:** Databricks Free Edition (Serverless, Unity Catalog, Delta Lake, Workflows e AI/BI Dashboard)

Aqui eu resumi, **de ponta a ponta e parte por parte**, como organizei o projeto, como cada camada funciona, **como executar** (no Databricks ou pelo terminal) e **como validar cada etapa**.

---

## 1. Visão geral de ponta a ponta (como ficou)

O pipeline integra **duas APIs REST públicas (HTTPS porta 443)**:
- **OpenAlex** (`/works`, `/works/{id}`, `/institutions`): trabalhos científicos vinculados a instituições brasileiras, listas aninhadas de autores/instituições, citações, acesso aberto, tema principal e total nacional anual (`meta.count`).
- **IBGE Localidades** (`/municipios`, `/regioes`): tabela oficial de municípios brasileiros com hierarquia de estado (UF) e macrorregião.

O dado percorre **6 etapas encadeadas** dentro do catálogo **`workspace`** do Unity Catalog, sem depender de clusters clássicos (100% **Serverless**) e sem nenhuma credencial fixa no código:

```mermaid
flowchart LR
    API["APIs REST (HTTPS/443)\nOpenAlex + IBGE"] --> S0["00. Setup UC\nSchemas + Volume"]
    S0 --> S1["01. Landing / Raw\nVolume: ft_raw.landing\n(JSON por entidade/ano/mês/dia)"]
    S1 --> S2["02. Bronze (Delta)\nworkspace.ft_bronze\n(dados brutos fiéis + auditoria)"]
    S2 --> S3["03. Silver (Delta)\nworkspace.ft_silver\n(limpeza, explode, IBGE, MERGE)"]
    S3 --> S4["04. Gold (Delta + UC)\nworkspace.ft_gold\n(Star Schema + 5 Data Marts)"]
    S4 --> S5["05. Governança Delta\nHistory, Time Travel,\nOPTIMIZE, VACUUM, Comments"]
    S4 --> BI["AI/BI Dashboard\nLakeview sobre ft_gold"]
```

### Mapa completo de entrada → saída por camada

| Etapa | Notebook / Artefato | Entrada | Saída no Databricks (`workspace`) |
|---|---|---|---|
| **00. Setup UC** | `databricks/notebooks/00_setup/00_criar_estrutura_uc.sql` | Parâmetros (`catalog`, nomes dos esquemas) | Esquemas `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` e Volume `ft_raw.landing` |
| **01. Ingestão** | `databricks/notebooks/01_ingestao/01_ingestao_apis_landing.py` | APIs OpenAlex + IBGE (HTTPS) | JSONs em `/Volumes/workspace/ft_raw/landing/<entidade>/year=YYYY/month=MM/day=DD/<entidade>_<run_id>.json` |
| **02. Bronze** | `databricks/notebooks/02_bronze/02_landing_para_bronze.py` | JSONs do Volume `landing` | 4 tabelas Delta em `ft_bronze`: `works`, `institutions`, `municipalities`, `coverage_manifest` |
| **03. Silver** | `databricks/notebooks/03_silver/03_bronze_para_silver.py` | 4 tabelas da `ft_bronze` | 5 tabelas Delta em `ft_silver` (`MERGE INTO`): `works`, `institutions`, `municipalities`, `work_affiliations`, `annual_coverage` |
| **04. Gold** | `databricks/notebooks/04_gold/04_silver_para_gold.sql` | 5 tabelas da `ft_silver` | 10 tabelas Delta em `ft_gold`: 4 dimensões + 1 fato + 5 Data Marts (todas comentadas no UC) |
| **05. Governança** | `databricks/notebooks/05_governanca/05_delta_timetravel_otimizacao.sql` | Tabelas `ft_silver` e `ft_gold` | Histórico Delta, Time Travel, arquivos compactados (`OPTIMIZE/ZORDER`), `VACUUM 168h` e auditoria UC |
| **Orquestração** | `databricks/workflows/pipeline_medalhao_job.json` | Parâmetros globais do Job | Workflow `fast-track-dados-pipeline-medalhao` (`job_id = 593704773841371`) |
| **Dashboard** | `databricks/dashboard/producao_cientifica_br.lvdash.json` | 5 Data Marts de `ft_gold` | AI/BI Dashboard `Producao Cientifica Brasileira - Gold (Medalhao)` |

---

## 2. Como executar e validar — Parte por Parte

Você pode executar **tudo de uma vez** pelo Workflow (Seção 3) ou **etapa por etapa** diretamente nos notebooks do Databricks. Abaixo está o guia individual de cada parte.

---

### Parte 0 — Setup no Unity Catalog (`00_criar_estrutura_uc.sql`)
- **O que faz:** cria os 4 esquemas dedicados da Arquitetura Medalhão (`ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold`) com descrições e o Volume gerenciado `landing`.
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
  2. Coleta trabalhos brasileiros (`2023–2025`, 100/ano por padrão) com rate limit, timeout e retry (`src/http_client.py`).
  3. Expande automaticamente trabalhos com 100+ autores (`GET /works/{id}`) para não perder afiliações brasileiras cortadas na listagem.
  4. Busca detalhes das instituições brasileiras em lotes de 50 e baixa a tabela oficial de municípios do IBGE.
  5. Grava os 4 JSONs brutos particionados por **entidade e data (`year=YYYY/month=MM/day=DD`)** e publica `run_id` + `extract_date` via `dbutils.jobs.taskValues`.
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
- **Resultado esperado:** arquivos `<entidade>_<run_id>.json` gravados em cada entidade dentro da partição do dia; saída do notebook exibindo `"status": "ok"` e contagens (`works: 300`, `municipalities: 5571`, `coverage_manifest: 3`).

---

### Parte 2 — Camada Bronze em PySpark (`02_landing_para_bronze.py`)
- **O que faz:** lê os JSONs da partição do dia no Volume usando **PySpark** (com schemas explícitos preservando structs e arrays) e grava como tabelas Delta gerenciadas em `workspace.ft_bronze`, adicionando 4 colunas técnicas de auditoria: `_ingested_at`, `_source_file`, `_extract_date` e `_run_id`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/02_bronze/02_landing_para_bronze`.
  2. Widgets padrão: `load_mode = append` (preserva histórico de execuções); `extract_date` e `run_id` podem ficar vazios quando rodado no Workflow (herdam via `taskValues`) ou preenchidos manualmente.
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- Confere contagens nas 4 tabelas Bronze
  SELECT 'works' AS tabela, count(*) AS linhas FROM workspace.ft_bronze.works
  UNION ALL SELECT 'institutions', count(*) FROM workspace.ft_bronze.institutions
  UNION ALL SELECT 'municipalities', count(*) FROM workspace.ft_bronze.municipalities
  UNION ALL SELECT 'coverage_manifest', count(*) FROM workspace.ft_bronze.coverage_manifest;

  -- Confere colunas técnicas de auditoria e preservação dos arrays aninhados
  SELECT
      count(*) AS total_linhas,
      count(DISTINCT _run_id) AS execucoes_acumuladas,
      count_if(_ingested_at IS NULL OR _source_file IS NULL OR _extract_date IS NULL OR _run_id IS NULL) AS auditoria_nula,
      count_if(size(authorships) > 0) AS com_authorships_aninhado
  FROM workspace.ft_bronze.works;
  ```
- **Resultado esperado:** `auditoria_nula = 0`, `com_authorships_aninhado = total_linhas`, e em reexecuções `execucoes_acumuladas` aumenta (ex.: após 2 runs, `works = 600` e `execucoes_acumuladas = 2`).

---

### Parte 3 — Camada Silver com Qualidade e `MERGE INTO` Idempotente (`03_bronze_para_silver.py`)
- **O que faz:**
  1. Limpa textos, converte tipos (`DATE`, `INT`, `BIGINT`, `BOOLEAN`) e padroniza colunas em `snake_case`.
  2. Desaninha `authorships` → `institutions` com `explode` em PySpark e deduplica vínculos por `(work_id, institution_id)`.
  3. Desaninha a hierarquia do IBGE (`regiao-imediata.regiao-intermediaria.UF.regiao`) e cruza cidade + UF com `COLLATE UNICODE_CI_AI` + tradução explícita `Federal District` → `Distrito Federal`.
  4. Aplica **`MERGE INTO`** em todas as 5 tabelas Silver (idempotência: atualiza existentes e insere apenas novos).
  5. Executa 7 regras automáticas de qualidade no fim; falha o notebook se houver chave duplicada, data inválida ou trabalho sem afiliação brasileira.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/03_silver/03_bronze_para_silver`.
  2. Widgets padrão: `catalog = workspace`, `bronze_schema = ft_bronze`, `silver_schema = ft_silver`, `run_id = ""` (vazio lê o `taskValue` da Bronze ou todos os registros).
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- 1) Prova de idempotência: mesmo com 600 linhas na Bronze (2 runs), Silver mantém 300 trabalhos únicos
  SELECT 'bronze_works' AS origem, count(*) AS linhas FROM workspace.ft_bronze.works
  UNION ALL SELECT 'silver_works', count(*) FROM workspace.ft_silver.works
  UNION ALL SELECT 'silver_work_affiliations', count(*) FROM workspace.ft_silver.work_affiliations;

  -- 2) Qualidade de chaves e conciliação geográfica IBGE
  SELECT
      count(*) AS total_vinculos,
      count(DISTINCT struct(work_id, institution_id)) AS chaves_unicas,
      count_if(municipality_id IS NULL) AS sem_municipio_ibge
  FROM workspace.ft_silver.work_affiliations;

  SELECT geo_status, count(*) AS vinculos
  FROM workspace.ft_silver.work_affiliations
  GROUP BY geo_status;
  ```
- **Resultado esperado:** `silver_works = 300`, `total_vinculos = chaves_unicas = 562`, `sem_municipio_ibge = 0` (`539` `correspondencia_exata` + `23` `correspondencia_uf_traduzida`).

---

### Parte 4 — Camada Gold: Star Schema, 5 Perguntas de Negócio e Comentários UC (`04_silver_para_gold.sql`)
- **O que faz:**
  1. Cria as **4 dimensões** (`dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`) e a **tabela fato** (`fct_producao_cientifica`, com `work_fractional_weight = 1 / instituições_no_trabalho`).
  2. Cria os **6 Data Marts analíticos** (`gold_annual_production`, `gold_institution_ranking`, `gold_geographic_distribution`, `gold_topic_trends`, `gold_collaboration_network` e `gold_regional_drivers`).
  3. Registra `COMMENT` em todas as 11 tabelas e nas 51 colunas principais da Gold no Unity Catalog.
  4. Roda ao final as 5 consultas respondendo às 5 perguntas de negócio.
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

  -- 2) Pergunta 1: série anual nacional vs. recorte coletado
  SELECT year, source_available_works, collected_works, national_growth_rate,
         oa_share, total_citations, multi_institution_share
  FROM workspace.ft_gold.gold_annual_production
  ORDER BY year;

  -- 3) Conferir comentários no Unity Catalog (esperado: 10 tabelas e 47 colunas)
  SELECT
      (SELECT count(*) FROM workspace.information_schema.tables
       WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS tabelas_comentadas,
      (SELECT count(*) FROM workspace.information_schema.columns
       WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS colunas_comentadas;
  ```
- **Resultado esperado:** `linhas_fato = 562`, `trabalhos_distintos = 300`, `soma_peso_fracionario = 300.00`, todos os órfãos = `0`, `tabelas_comentadas = 10` e `colunas_comentadas = 47`.

---

### Parte 5 — Recursos Delta Lake e Governança (`05_delta_timetravel_otimizacao.sql`)
- **O que faz:** exibe `DESCRIBE HISTORY`, compara snapshots via **Time Travel (`VERSION AS OF`)**, compacta arquivos com `OPTIMIZE + ZORDER BY`, aplica `VACUUM RETAIN 168 HOURS` (retenção segura de 7 dias) e lista os metadados do catálogo.
- **Como executar no Databricks:** abra `databricks/notebooks/05_governanca/05_delta_timetravel_otimizacao` e clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- Histórico de transações (mostra CREATE TABLE, 1º MERGE, VACUUM, 2º MERGE, VACUUM)
  DESCRIBE HISTORY workspace.ft_silver.works;

  -- Time Travel comparando v0 (criação), v1 (1º MERGE) e versão atual (após 2º MERGE)
  SELECT 'versao_0_inicial' AS snapshot, count(*) AS trabalhos, coalesce(sum(citations), 0) AS citacoes
  FROM workspace.ft_silver.works VERSION AS OF 0
  UNION ALL
  SELECT 'versao_1_primeiro_merge', count(*), coalesce(sum(citations), 0)
  FROM workspace.ft_silver.works VERSION AS OF 1
  UNION ALL
  SELECT 'versao_atual', count(*), coalesce(sum(citations), 0)
  FROM workspace.ft_silver.works;
  ```
- **Resultado esperado:** `versao_0_inicial` = `0` trabalhos; `versao_1_primeiro_merge` = `300` trabalhos / `33.172` citações; `versao_atual` = `300` trabalhos / `33.172` citações (e no `DESCRIBE HISTORY`, versão 1 com `numTargetRowsInserted = 300` e versão 4 com `numTargetRowsInserted = 0, numTargetRowsUpdated = 300`).

---

## 3. Como executar e validar o fluxo completo (Workflow + Dashboard + Terminal)

### Opção A — Pela interface do Databricks
1. **Executar o Workflow (atualização automatizada com `If/Else`):** abra **Workflows → Jobs → `fast-track-dados-pipeline-medalhao`** (`job_id = 593704773841371`).
   - O Job já tem um **agendamento diário às 06h (Brasília)** configurado em modo **`PAUSED`** para demonstração (basta clicar em *Unpause* para rodar automaticamente todo dia).
   - Clique em **Run now**: a tarefa `bronze_para_silver` compara os dados recebidos com `IS DISTINCT FROM` e grava o log em **`workspace.ft_gold.gold_pipeline_execution_log`**.
   - Se houver novidades (ou se passar `force_gold = true`), a condição **`verificar_novos_dados`** dispara `silver_para_gold` → `governanca_delta` sem perder os dados antigos. Se não houver atualizações, ela registra **`NO_CHANGES`**, pula Gold/Governança (`SKIPPED`) mantendo os dados intactos e fecha o Job como **`SUCCESS`**.
2. **Abrir o AI/BI Dashboard:** abra **Dashboards → `Producao Cientifica Brasileira - Gold (Medalhao)`**.
   - Logo no topo, verifique os KPIs de frescor: **Última Execução da Pipeline (BRT)**, **Data Mais Recente Encontrada nos Dados** e **Status (`UPDATED` / `NO_CHANGES`)**.
   - No rodapé do painel, confira a tabela **Log de Execuções da Pipeline** (também espelhada no repositório em `databricks/evidencias/logs_execucao_pipeline.json`).

### Opção B — Pelo terminal (reprodução completa e auditoria automatizada)

Execute na raiz do repositório:

```bash
# 1. Rodar todos os 30 testes unitários offline (coleta, HTTP, widgets, Star Schema e evidências)
.venv/bin/python -m unittest discover -s tests -v

# 2. Autenticar via OAuth no navegador (sem tokens nem senhas no repositório)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 3. Subir código/notebooks, atualizar o Workflow, publicar o AI/BI Dashboard e rodar o pipeline
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run

# 4. Rodar a auditoria automatizada de TODAS as camadas + todas as 6 queries do Dashboard (19 checks)
.venv/bin/python databricks/scripts/validar_todas_camadas.py --profile fast-track

# 5. Atualizar os arquivos de evidência de contagens, Time Travel e comentários do Unity Catalog
.venv/bin/python databricks/scripts/coletar_evidencias.py --profile fast-track
```

**O que esperar em cada comando:**
- Comando 1: `Ran 30 tests ... OK`.
- Comando 3: todas as 6 tarefas do Workflow terminam com `TERMINATED / SUCCESS` e salva `databricks/evidencias/workflow_run_evidencia.json` + `dashboard_evidencia.json`.
- Comando 4: imprime `"status": "passed"` com **19/19 checks `true`** (Landing, Bronze, Silver, Star Schema e os 6 datasets do AI/BI Dashboard) e salva `databricks/evidencias/validacao_camadas_completa.json`.
- Comando 5: salva `databricks/evidencias/auditoria_medalhao.json`.

---

## 5. Conclusão de negócio: o que os dados explicam sobre as diferenças regionais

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

## 6. Resumo dos resultados reais validados (`24/12/2026`)

| Dimensão validada | Resultado comprovado |
|---|---|
| **Workflow (`593704773841371`)** | 2 execuções completas `SUCCESS`: `239122077021383` (4m42s) e `229986421438577` (3m49s) |
| **Landing (`ft_raw.landing`)** | 4 entidades × 2 arquivos em `year=2026/month=12/day=24/` |
| **Bronze (`ft_bronze`)** | `works`: 600 · `institutions`: 424 · `municipalities`: 11.142 · `coverage_manifest`: 6 · 0 nulos de auditoria |
| **Silver (`ft_silver`)** | `works`: 300 · `institutions`: 212 · `municipalities`: 5.571 · `work_affiliations`: 562 (100% IBGE) · `annual_coverage`: 3 |
| **Gold (`ft_gold`)** | 10 tabelas Delta (4 dimensões + 1 fato com 0 órfãos e soma fracionária `300.00` + 5 Data Marts) |
| **Governança UC & Delta** | 10/10 tabelas e 47 colunas Gold comentadas; histórico v0→v6 com Time Travel e `VACUUM 168h` validados |
| **AI/BI Dashboard** | `Producao Cientifica Brasileira - Gold (Medalhao)` (`01f1ff9cc9591c72bf0cbd2c46fb9df6`) com 6/6 queries válidas |
| **Qualidade & Segurança** | **30/30** testes locais `OK`, **19/19** checks ao vivo `passed`, zero credenciais expostas |
