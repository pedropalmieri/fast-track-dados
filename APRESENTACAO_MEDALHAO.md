# Apresentação do Projeto: Pipeline Medalhão no Databricks

**Autor:** Pedro Palmieri  
**Tema:** Produção Científica Brasileira (OpenAlex + IBGE)  
**Ambiente:** Databricks Free Edition (Serverless, Unity Catalog, Delta Lake, Workflows e AI/BI Dashboard)

Escrevi este guia para apresentar o projeto de ponta a ponta: como organizei cada camada, como rodar tudo (pelo Databricks ou pelo terminal), como validar cada etapa e o que consegui concluir olhando os dados finais.

---

## 1. Como o projeto ficou de ponta a ponta

O pipeline junta duas APIs públicas acessadas por HTTPS (porta 443):
- **OpenAlex** (`/works`, `/works/{id}` e `/institutions`): trabalhos científicos com afiliação brasileira, listas aninhadas de autores e instituições, citações, acesso aberto, tema principal e total nacional anual (`meta.count`).
- **IBGE Localidades** (`/municipios` e `/regioes`): lista oficial de municípios brasileiros com estado (UF) e região.

Os dados passam por **7 etapas orquestradas** (6 notebooks e 1 etapa de decisão `If/Else`) dentro do catálogo `workspace` no Unity Catalog, tudo rodando em Serverless, com logs registrados em cada camada e sem nenhuma senha ou token fixo no código:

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

### Entrada e saída de cada etapa

| Etapa | Arquivo | Entrada | Saída no Databricks (`workspace`) |
|---|---|---|---|
| **00. Setup UC** | [`00_criar_estrutura_uc.sql`](databricks/notebooks/00_setup/00_criar_estrutura_uc.sql) | Parâmetros (`catalog`, nomes dos esquemas) | Esquemas `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` e Volume `ft_raw.landing` |
| **01. Ingestão** | [`01_ingestao_apis_landing.py`](databricks/notebooks/01_ingestao/01_ingestao_apis_landing.py) | APIs OpenAlex e IBGE (HTTPS) | JSONs em `/Volumes/workspace/ft_raw/landing/<entidade>/year=YYYY/month=MM/day=DD/<entidade>_<run_id>.json` + log em `gold_pipeline_step_log` |
| **02. Bronze** | [`02_landing_para_bronze.py`](databricks/notebooks/02_bronze/02_landing_para_bronze.py) | JSONs do Volume `landing` | 4 tabelas Delta em `ft_bronze`: `works`, `institutions`, `municipalities`, `coverage_manifest` + log por entidade |
| **03. Silver** | [`03_bronze_para_silver.py`](databricks/notebooks/03_silver/03_bronze_para_silver.py) | 4 tabelas da `ft_bronze` | 5 tabelas Delta em `ft_silver` (`MERGE INTO` com `IS DISTINCT FROM`) + `gold_pipeline_execution_log` e `gold_pipeline_step_log` |
| **Decisão `If/Else`** | `verificar_novos_dados` (no Job) | `taskValue: has_changes` | Só executa Gold e Governança se houver novidade (ou se `force_gold = true`) |
| **04. Gold** | [`04_silver_para_gold.sql`](databricks/notebooks/04_gold/04_silver_para_gold.sql) | 5 tabelas da `ft_silver` | 13 tabelas Delta em `ft_gold`: 4 dimensões, 1 fato, 6 Data Marts e 2 tabelas de log (todas com `COMMENT` no UC) |
| **05. Governança** | [`05_delta_timetravel_otimizacao.sql`](databricks/notebooks/05_governanca/05_delta_timetravel_otimizacao.sql) | Tabelas `ft_silver` e `ft_gold` | Histórico Delta, Time Travel (`VERSION AS OF`), `OPTIMIZE/ZORDER`, `VACUUM 168h` e conferência no `information_schema` |
| **Workflow** | [`pipeline_medalhao_job.json`](databricks/workflows/pipeline_medalhao_job.json) | Parâmetros globais + cron `06:00 BRT` (`PAUSED`) | Workflow `fast-track-dados-pipeline-medalhao` (`job_id = 593704773841371`, `max_retries: 2`, `timeout_seconds: 600`) |
| **Dashboard** | [`producao_cientifica_br.lvdash.json`](databricks/dashboard/producao_cientifica_br.lvdash.json) | 10 datasets sobre `ft_gold` | AI/BI Dashboard `Producao Cientifica Brasileira - Gold (Medalhao)` |

---

## 2. Como executar e validar parte por parte

O projeto pode ser rodado inteiro de uma vez pelo Workflow (Seção 3) ou notebook por notebook no Databricks. Abaixo está o roteiro de cada etapa.

---

### Parte 0: Setup no Unity Catalog (`00_criar_estrutura_uc.sql`)
- **O que faz:** cria os 4 esquemas (`ft_raw`, `ft_bronze`, `ft_silver` e `ft_gold`) com descrições e cria o Volume gerenciado `landing`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/00_setup/00_criar_estrutura_uc`.
  2. Mantenha os valores padrão nos widgets (`catalog = workspace`, `raw_schema = ft_raw`, `bronze_schema = ft_bronze`, `silver_schema = ft_silver`, `gold_schema = ft_gold`).
  3. Clique em **Run all** usando compute Serverless.
- **Como validar (SQL Editor ou ao final do notebook):**
  ```sql
  SHOW SCHEMAS IN workspace LIKE 'ft_*';
  SHOW VOLUMES IN workspace.ft_raw;
  ```
- **Resultado esperado:** aparecem os 4 esquemas (`ft_bronze`, `ft_gold`, `ft_raw`, `ft_silver`) e o volume `landing`.

---

### Parte 1: Ingestão das APIs para a Landing (`01_ingestao_apis_landing.py`)
- **O que faz:**
  1. Testa a conexão HTTPS (porta 443) nas duas APIs com `check_connectivity`.
  2. Coleta trabalhos brasileiros (`2023–2025`, 100 por ano no padrão) com intervalo entre chamadas, timeout, retentativas registradas em log (`src/http_client.py`) e validação do formato retornado pelas APIs (`ApiContractError` em `src/pipeline_logging.py`).
  3. Consulta `GET /works/{id}` quando um trabalho chega com 100 autores na listagem, evitando perder instituições brasileiras que ficam depois desse corte.
  4. Busca detalhes das instituições brasileiras em lotes de 50 e baixa todos os municípios do IBGE (conferindo se vieram ao menos 5.500 municípios e se a hierarquia de UF/região está presente).
  5. Salva os 4 JSONs brutos em `year=YYYY/month=MM/day=DD`, releio cada arquivo logo depois da gravação para garantir que está íntegro, gravo o log em `gold_pipeline_step_log` e envio `run_id` e `extract_date` via `taskValues`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/01_ingestao/01_ingestao_apis_landing`.
  2. Confira os widgets: `start_year = 2023`, `end_year = 2025`, `max_pages = 1`, `per_page = 100`, `interval = 1.0`, `extract_date = ""` (em branco usa a data UTC do dia).
  3. Clique em **Run all**.
- **Como validar (SQL Editor ou em Catalog → `workspace.ft_raw` → Volumes → `landing`):**
  ```sql
  LIST '/Volumes/workspace/ft_raw/landing/works/year=2026/month=12/day=24';
  LIST '/Volumes/workspace/ft_raw/landing/institutions/year=2026/month=12/day=24';
  LIST '/Volumes/workspace/ft_raw/landing/municipalities/year=2026/month=12/day=24';
  LIST '/Volumes/workspace/ft_raw/landing/coverage_manifest/year=2026/month=12/day=24';
  ```
- **Resultado esperado:** arquivos `<entidade>_<run_id>.json` criados em cada entidade na pasta do dia; saída final do notebook mostrando `"status": "ok"` (`works: 300`, `municipalities: 5571`, `coverage_manifest: 3`) e registro `SUCCESS` em `gold_pipeline_step_log`.

---

### Parte 2: Camada Bronze em PySpark (`02_landing_para_bronze.py`)
- **O que faz:** lê os JSONs da partição do dia no Volume usando PySpark (com schemas explícitos que preservam structs e arrays), confere o volume mínimo por entidade (`municipalities >= 5500`, demais `>= 1`), grava em tabelas Delta gerenciadas no esquema `workspace.ft_bronze` com `_ingested_at`, `_source_file`, `_extract_date` e `_run_id`, e grava o log de cada entidade em `gold_pipeline_step_log`.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/02_bronze/02_landing_para_bronze`.
  2. Widgets padrão: `load_mode = append` (mantém o histórico de cargas); `extract_date` e `run_id` ficam vazios quando o Job roda, pois chegam por `taskValues`.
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
- **Resultado esperado:** `auditoria_nula = 0`, `com_authorships_aninhado = total_linhas`, e a cada nova execução `execucoes_acumuladas` sobe (após 4 execuções: `works = 1.200` e `execucoes_acumuladas = 4`).

---

### Parte 3: Camada Silver com validações, logs e `MERGE INTO` (`03_bronze_para_silver.py`)
- **O que faz:**
  1. Limpa textos, converte tipos (`DATE`, `INT`, `BIGINT`, `BOOLEAN`) e padroniza os nomes das colunas em `snake_case`.
  2. Desaninha `authorships` e `institutions` com `explode` em PySpark e remove vínculos duplicados por `(work_id, institution_id)`.
  3. Desaninha a hierarquia do IBGE (`regiao-imediata.regiao-intermediaria.UF.regiao`) e cruza cidade + UF usando `COLLATE UNICODE_CI_AI`, além da tradução explícita de `Federal District` para `Distrito Federal`.
  4. Executa `MERGE INTO` comparando os campos com `IS DISTINCT FROM`, atualizando apenas o que mudou de verdade e mantendo o que já estava salvo sem duplicar.
  5. Roda checagens automáticas: bloqueia se mais de 20% dos registros forem descartados, alerta se mais de 10% ficarem sem município IBGE (e bloqueia acima de 50%) e faz 7 testes de integridade antes de seguir.
  6. Grava o resumo em `gold_pipeline_execution_log`, o detalhe da etapa em `gold_pipeline_step_log` e envia `has_changes` para a condição `If/Else` do Workflow.
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/03_silver/03_bronze_para_silver`.
  2. Widgets padrão: `catalog = workspace`, `bronze_schema = ft_bronze`, `silver_schema = ft_silver`, `gold_schema = ft_gold`, `force_gold = false`.
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- 1) Prova de idempotência: mesmo com 1.200 linhas na Bronze (4 execuções), a Silver mantém 300 trabalhos únicos
  SELECT 'bronze_works' AS origem, count(*) AS linhas FROM workspace.ft_bronze.works
  UNION ALL SELECT 'silver_works', count(*) FROM workspace.ft_silver.works
  UNION ALL SELECT 'silver_work_affiliations', count(*) FROM workspace.ft_silver.work_affiliations;

  -- 2) Resultado do cruzamento geográfico com o IBGE
  SELECT geo_status, count(*) AS vinculos
  FROM workspace.ft_silver.work_affiliations
  GROUP BY geo_status;

  -- 3) Logs salvos automaticamente no Unity Catalog
  SELECT * FROM workspace.ft_gold.gold_pipeline_execution_log ORDER BY executed_at_utc DESC LIMIT 5;
  SELECT stage, step_name, status, records_in, records_out, records_rejected, duration_ms, message
  FROM workspace.ft_gold.gold_pipeline_step_log ORDER BY logged_at_utc DESC LIMIT 10;
  ```
- **Resultado esperado:** `silver_works = 300`, `silver_work_affiliations = 562` (`539` em `correspondencia_exata` e `23` em `correspondencia_uf_traduzida`, zero sem município) e logs com `status = SUCCESS` / `NO_CHANGES` (ou `UPDATED`).

---

### Parte 4: Camada Gold com Star Schema, 6 Data Marts e comentários no UC (`04_silver_para_gold.sql`)
- **O que faz:**
  1. Cria as 4 dimensões (`dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`) e a tabela fato (`fct_producao_cientifica`, incluindo `work_fractional_weight = 1 / instituições_no_trabalho`).
  2. Cria os 6 Data Marts analíticos (`gold_annual_production`, `gold_institution_ranking`, `gold_geographic_distribution`, `gold_topic_trends`, `gold_collaboration_network` e `gold_regional_drivers`).
  3. Adiciona `COMMENT` nas tabelas e colunas principais da Gold no Unity Catalog (junto com as 2 tabelas de log, ficam 13 tabelas Gold e 53 colunas comentadas).
- **Como executar no Databricks:**
  1. Abra `databricks/notebooks/04_gold/04_silver_para_gold`.
  2. Widgets padrão: `catalog = workspace`, `silver_schema = ft_silver`, `gold_schema = ft_gold`.
  3. Clique em **Run all**.
- **Como validar (SQL Editor):**
  ```sql
  -- 1) Integridade do Star Schema (0 chaves órfãs e soma dos pesos fracionários igual a 300.00)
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

  -- 2) Série anual nacional comparada ao recorte coletado
  SELECT year, source_available_works, collected_works, national_growth_rate,
         oa_share, total_citations, multi_institution_share
  FROM workspace.ft_gold.gold_annual_production
  ORDER BY year;

  -- 3) Conferir comentários gravados no Unity Catalog (esperado: 13 tabelas e 53 colunas)
  SELECT
      (SELECT count(*) FROM workspace.information_schema.tables
       WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS tabelas_comentadas,
      (SELECT count(*) FROM workspace.information_schema.columns
       WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS colunas_comentadas;
  ```
- **Resultado esperado:** `linhas_fato = 562`, `trabalhos_distintos = 300`, `soma_peso_fracionario = 300.00`, zero órfãos em todas as dimensões, `tabelas_comentadas = 13` e `colunas_comentadas = 53`.

---

### Parte 5: Delta Lake e Governança (`05_delta_timetravel_otimizacao.sql`)
- **O que faz:** consulta `DESCRIBE HISTORY`, compara versões antigas usando Time Travel (`VERSION AS OF 0`, `1` e versão atual), compacta arquivos com `OPTIMIZE + ZORDER BY`, executa `VACUUM RETAIN 168 HOURS` (7 dias) e confere os comentários no `information_schema`.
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
- **Resultado esperado:** `versao_0_inicial` = `0`; `versao_1_primeiro_merge` = `300` trabalhos e `33.172` citações; `versao_atual` = `300` trabalhos e `33.172` citações (histórico Delta indo da versão `0` até a `8`).

---

## 3. Como rodar e validar o fluxo completo

### Opção A: Pela interface do Databricks
1. **Executar o Workflow:** vá em **Workflows → Jobs → `fast-track-dados-pipeline-medalhao`** (`job_id = 593704773841371`).
   - O Job tem um agendamento diário às `06:00 (Brasília)` salvo como `PAUSED` para demonstração (basta ativar em *Schedules & Triggers* caso queira deixar rodando diariamente).
   - Clique em **Run now**: a Silver compara os registros usando `IS DISTINCT FROM` e grava `gold_pipeline_execution_log` e `gold_pipeline_step_log`.
   - Se existirem novidades (ou se passar `force_gold = true`), a etapa `verificar_novos_dados` chama `silver_para_gold` e `governanca_delta`. Se nada mudou, registra `NO_CHANGES`, pula Gold e Governança (`SKIPPED`) preservando tudo e finaliza o Job com `SUCCESS`.
2. **Abrir o AI/BI Dashboard:** vá em **Dashboards → `Producao Cientifica Brasileira - Gold (Medalhao)`**.
   - No topo ficam o filtro de ano, os números principais do recorte e os 3 indicadores de atualização (última execução em BRT, data mais recente encontrada nos dados e status `UPDATED / NO_CHANGES`).
   - Abaixo aparecem a evolução nacional, a distribuição por região (IBGE), o ranking das instituições, o perfil de colaboração, os gráficos de temas e grandes áreas, a tabela detalhada de temas, o gráfico de conclusão regional com o resumo das observações e, no rodapé, a tabela com o log das execuções.

### Opção B: Pelo terminal (reprodução completa e conferência automática)

Na raiz do repositório:

```bash
# 1. Rodar todos os 37 testes unitários offline (coleta, HTTP, validações, widgets, Star Schema e links)
.venv/bin/python -m unittest discover -s tests -v

# 2. Autenticar via OAuth no navegador (sem tokens nem senhas no repositório)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 3. Subir código e notebooks, atualizar o Workflow, publicar o Dashboard e rodar o pipeline
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run

# 4. Rodar a conferência automática de todas as camadas e dos 10 datasets do Dashboard (23 checks)
.venv/bin/python databricks/scripts/validar_todas_camadas.py --profile fast-track

# 5. Exportar evidências de contagens, Time Travel e logs (execução e etapas)
.venv/bin/python databricks/scripts/coletar_evidencias.py --profile fast-track
```

**O que esperar de cada comando:**
- Comando 1: `Ran 37 tests ... OK`.
- Comando 3: Workflow termina em `TERMINATED / SUCCESS` (atualizando a Gold se houver novidades ou pulando com `NO_CHANGES`) e grava `workflow_run_evidencia.json` e `dashboard_evidencia.json`.
- Comando 4: retorna `"status": "passed"` com 23/23 checks `true` (Landing, Bronze, Silver, Star Schema e 10/10 datasets do Dashboard) e salva `validacao_camadas_completa.json`.
- Comando 5: atualiza `auditoria_medalhao.json`, `logs_execucao_pipeline.json` e `logs_etapas_pipeline.json`.

---

## 4. O que os dados mostraram sobre as diferenças entre regiões

No gráfico final do painel (baseado em `gold_regional_drivers`), eu quis ir além de apenas contar publicações por estado e entender o que está ligado a essas diferenças:

1. **Quantidade de instituições ativas no estado (principal fator observado):** o volume de publicações cresce quase em linha reta com o número de instituições ativas (SP tem 56 instituições e 119 trabalhos; RJ tem 28 e 59; estados do Sul e Nordeste ficam entre 6 e 19 instituições). Quando divido trabalhos por instituição, estados do Nordeste e do Norte (CE: 2,13; PE: 2,17; AM: 3,33) empatam ou ficam acima de SP (2,13).
2. **Concentração na universidade líder:** em estados com poucas instituições, uma única universidade pública concentra grande parte do volume (BA e SC: 73,3%; CE: 70,6%; DF: 65,0%). Já em estados com mais instituições, como o RJ, a produção fica mais espalhada (27,1% na líder).
3. **Colaboração entre estados compensa o menor número de instituições locais:** 66,7% dos trabalhos do Centro-Oeste e 55,6% do Norte têm coautoria com outros estados (contra 33,5% no Sudeste), o que ajuda a manter a média de citações próxima à do Sudeste.
4. **Limite desta análise:** OpenAlex e IBGE explicam a distribuição institucional e a colaboração em rede, mas não trazem dados de orçamento, bolsas ou renda.

### Hipóteses e próximos passos para evoluir o estudo

Os números acima mostram o que acontece na distribuição das instituições, mas também levantam perguntas sobre o porquê dessa concentração. Como a Arquitetura Medalhão facilita acrescentar novas fontes sem refazer o que já existe, deixei mapeadas as hipóteses que eu gostaria de testar em uma próxima etapa:

- **Fatores macro para cruzar no futuro:**
  - **Investimento estadual e federal:** estados com fundações de amparo mais fortes (como FAPESP, FAPERJ e FAPEMIG) e maior volume de recursos CAPES/CNPq tendem a manter mais laboratórios e projetos contínuos.
  - **Bolsistas e professores com dedicação exclusiva:** universidades com mais pesquisadores em dedicação exclusiva conseguem dedicar mais tempo à pesquisa ao longo do ano.
  - **Tamanho econômico e população:** estados com maior PIB e mais habitantes costumam concentrar mais universidades e centros de pesquisa.
- **Como evoluir as fontes (do macro ao micro):**
  1. **Visão macro:** incluir **IBGE SIDRA** (população e PIB por estado/município, para calcular publicações por milhão de habitantes e por PIB) e **Dados Abertos CAPES (Sucupira) / CNPq** (bolsas e fomento, para relacionar publicações por bolsista ou por recurso investido) como novas entidades passando por Landing, Bronze, Silver e Gold.
  2. **Visão micro (por universidade e cidade):** olhar para uma universidade ou cidade específica cruzando **Censo da Educação Superior / ENADE (INEP)** (professores em dedicação exclusiva, bolsas de permanência e perfil dos alunos) com **IPCA regional / DIEESE** (custo de vida na cidade do campus).

---

## 5. Problemas que encontrei na prática e como resolvi

Assim como fiz no [APRENDIZADOS.md](APRENDIZADOS.md) na primeira versão do projeto, deixei anotados aqui os principais perrengues que apareceram enquanto eu montava a versão Medalhão no Databricks:

1. **Corte de 100 autores na listagem do OpenAlex:** a rota `/works` só devolve os 100 primeiros autores. Em artigos grandes com vários países, a instituição brasileira podia ficar depois desse limite. Mantive no `src/medalhao_ingest.py` a regra de consultar `GET /works/{id}` sempre que o trabalho bate 100 autores.
2. **Brasília sem correspondência no cruzamento com o IBGE:** o OpenAlex traz `Federal District`, enquanto o IBGE usa `Distrito Federal`. Em vez de apagar essas linhas na Silver, traduzi esse caso de forma explícita e marquei como `correspondencia_uf_traduzida`, fechando 100% dos 562 vínculos.
3. **Reprocessamento desnecessário da Gold quando nada mudou:** nas primeiras reexecuções do `MERGE INTO` na Silver, o comando atualizava as 300 linhas mesmo sem mudança nos valores. Ajustei o `MERGE` para comparar os campos de negócio com `IS DISTINCT FROM` e liguei o resultado (`has_changes`) na condição `If/Else` do Workflow; agora, quando a coleta não traz novidade, o Job registra `NO_CHANGES`, preserva a Gold e termina como `SUCCESS`.
4. **Erro nas tabelas do AI/BI Dashboard (Lakeview):** quando importei o painel com o formato antigo de tabela (`version: 1`), o Databricks acusou `spec must have required property 'allowHTMLByDefault'` e depois mostrou a tabela vazia (`Select fields to visualize`). Reescrevi os widgets de tabela diretamente no formato nativo `version: 2` (`encodings.columns`) e acrescentei um teste em `tests/test_databricks_assets.py` para não regredir.

---

## 6. Resumo dos resultados validados (`24/12/2026`)

| Item verificado | Resultado encontrado |
|---|---|
| **Workflow (`593704773841371`)** | 4 execuções `SUCCESS`: `239122077021383` (4m42s), `229986421438577` (3m49s), `176771330083717` (2m49s, `If/Else`) e `32764992518544` (3m19s, checagens de erro e logs) |
| **Landing (`ft_raw.landing`)** | 4 entidades × 4 arquivos em `year=2026/month=12/day=24/` |
| **Bronze (`ft_bronze`)** | `works`: 1.200 · `institutions`: 848 · `municipalities`: 22.284 · `coverage_manifest`: 12 · 0 nulos de auditoria |
| **Silver (`ft_silver`)** | `works`: 300 · `institutions`: 212 · `municipalities`: 5.571 · `work_affiliations`: 562 (100% IBGE) · `annual_coverage`: 3 |
| **Gold (`ft_gold`)** | 13 tabelas Delta (4 dimensões + 1 fato com 0 órfãos e soma fracionária `300.00` + 6 Data Marts + 2 tabelas de log) |
| **Governança UC e Delta** | 13/13 tabelas e 53 colunas Gold comentadas; histórico `v0 → v8` com Time Travel e `VACUUM 168h` validados |
| **AI/BI Dashboard** | `Producao Cientifica Brasileira - Gold (Medalhao)` (`01f1ff9cc9591c72bf0cbd2c46fb9df6`) publicado com 10/10 datasets válidos |
| **Testes e segurança** | 37/37 testes locais `OK`, 23/23 checks ao vivo `passed`, nenhuma credencial exposta |
