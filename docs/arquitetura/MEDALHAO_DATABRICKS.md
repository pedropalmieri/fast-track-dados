# Arquitetura Medalhão End-to-End no Databricks (Fast Track 3)

**Autor:** Pedro Palmieri  
**Ambiente alvo:** Databricks Free Edition (Computação Serverless + Unity Catalog + Delta Lake + Workflows + AI/BI Dashboard)  
**Stack:** Python, PySpark & Spark SQL

Neste documento eu registro o desenho técnico da evolução do meu projeto [`fast-track-dados`](../../README.md) para um pipeline end-to-end no Databricks, com **Arquitetura Medalhão**, **Star Schema**, carga incremental idempotente (`MERGE INTO`), governança Delta Lake e orquestração via **Databricks Workflows**.

---

## 1. Problema de Negócio e Perguntas Analíticas

Instituições brasileiras publicam centenas de milhares de trabalhos científicos por ano, mas os dados de produção acadêmica (OpenAlex) e os códigos oficiais de território brasileiro (IBGE) vivem em fontes separadas e com estruturas aninhadas complexas.

Neste pipeline eu integro as duas fontes para responder a **seis perguntas de negócio**:

1. **Evolução anual (`gold_annual_production`):** Como varia o total nacional de trabalhos indexados no Brasil (`meta.count` do OpenAlex) por ano e qual o perfil de acesso aberto, citações e colaboração no recorte coletado?
2. **Ranking institucional (`gold_institution_ranking`):** Quais instituições brasileiras lideram a produção científica (contagem integral, fracionada e acumulada), impacto em citações e acesso aberto?
3. **Distribuição territorial (`gold_geographic_distribution`):** Como os trabalhos coletados se distribuem entre macrorregiões, estados (UFs) e municípios oficiais do IBGE?
4. **Tendências temáticas (`gold_topic_trends`):** Quais temas científicos principais e grandes áreas concentram mais trabalhos por ano e qual sua taxa de acesso aberto?
5. **Rede de colaboração (`gold_collaboration_network`):** Qual a proporção de trabalhos produzidos por uma única instituição versus colaborações multi-institucionais (mesmo estado) e interestaduais?
6. **Fatores regionais (`gold_regional_drivers`):** Qual a relação entre volume de publicações, densidade de instituições ativas, concentração na universidade líder e colaboração interestadual por estado?

---

## 2. Fontes de Dados (APIs REST sobre HTTPS porta 443)

| API | Endpoints consumidos | Papel no pipeline | Requisitos atendidos |
|---|---|---|---|
| **OpenAlex** (`https://api.openalex.org`) | `GET /works`, `GET /works/{id}`, `GET /institutions` | Trabalhos com afiliação brasileira (`institutions.country_code:br`), listas aninhadas de `authorships`/`institutions`, temas, acesso aberto, citações e contagem nacional (`meta.count`) | Múltiplas entidades, JSON profundamente aninhado, paginação por cursor e filtro por ano |
| **IBGE Localidades** (`https://servicodados.ibge.gov.br/api/v1/localidades`) | `GET /municipios`, `GET /regioes` (probe HTTPS) | Base oficial de municípios com hierarquia aninhada (`regiao-imediata.regiao-intermediaria.UF.regiao`) | Entidade geográfica oficial para cruzamento cidade + UF |

### Resiliência e cuidados na extração
- **Validação de conectividade HTTPS (porta 443):** executada logo no início da ingestão ([`check_connectivity`](../../src/medalhao_ingest.py)) antes de iniciar a coleta principal.
- **Controle de taxa e retentativas:** [`HttpClient`](../../src/http_client.py) aplica intervalo configurável entre requisições, timeouts explícitos `(10s, 60s)`, backoff exponencial (até 4 tentativas) e respeito ao cabeçalho `Retry-After` para HTTP `429` e `5xx`, sem repetir erros `4xx` definitivos e sem expor URLs autenticadas ou credenciais.
- **Recuperação de autorias truncadas:** a listagem `/works` retorna até 100 autores por trabalho; quando `len(authorships) >= 100`, o coletor consulta automaticamente `GET /works/{id}` para não perder afiliações brasileiras posicionadas após o corte.
- **Credenciais seguras:** nenhuma chave fica no código ou nos JSONs. Para coletas com `max_pages > 1`, [`resolve_optional_api_key`](../../src/databricks_utils.py) lê opcionalmente de **Databricks Secrets** ou da variável de ambiente `OPENALEX_API_KEY`.

---

## 3. Diagrama da Arquitetura Medalhão no Unity Catalog

```mermaid
flowchart LR
    subgraph APIs["Fontes Externas (HTTPS / 443)"]
        OA["OpenAlex API\n/works, /works/{id}, /institutions"]
        IBGE["IBGE Localidades API\n/municipios, /regioes"]
    end

    subgraph UC["Unity Catalog (Catálogo: workspace)"]
        subgraph RAW["Landing / Raw (workspace.ft_raw)"]
            VOL["Volume: landing\n/{entidade}/year=YYYY/month=MM/day=DD/*.json"]
        end

        subgraph BRONZE["Camada Bronze (workspace.ft_bronze - Delta)"]
            B1["works\ninstitutions\nmunicipalities\ncoverage_manifest\n(+ _ingested_at, _source_file, _extract_date, _run_id)"]
        end

        subgraph SILVER["Camada Silver (workspace.ft_silver - Delta + MERGE)"]
            S1["works\ninstitutions\nmunicipalities\nwork_affiliations\nannual_coverage\n(Tipagem, Explode, IBGE Join, Quality Checks)"]
        end

        subgraph GOLD["Camada Gold (workspace.ft_gold - Delta + UC Comments)"]
            G1["Star Schema:\ndim_tempo, dim_geografia,\ndim_instituicao, dim_tema,\nfct_producao_cientifica"]
            G2["Data Marts & Logs (BI):\ngold_annual_production, gold_institution_ranking,\ngold_geographic_distribution, gold_topic_trends,\ngold_collaboration_network, gold_regional_drivers,\ngold_pipeline_execution_log, gold_pipeline_step_log"]
        end
    end

    subgraph GOV["Governança & Consumo"]
        DELTA["Delta Lake:\nDESCRIBE HISTORY\nTime Travel (VERSION AS OF)\nOPTIMIZE + ZORDER\nVACUUM RETAIN 168 HOURS"]
        DASH["AI/BI Dashboard\nproducao_cientifica_br.lvdash.json"]
    end

    OA --> VOL
    IBGE --> VOL
    VOL -->|"02_landing_para_bronze.py\n(PySpark)"| B1
    B1 -->|"03_bronze_para_silver.py\n(PySpark + Spark SQL MERGE)"| S1
    S1 -->|"04_silver_para_gold.sql\n(Spark SQL)"| G1
    G1 --> G2
    S1 --> DELTA
    G1 --> DELTA
    G2 --> DELTA
    G2 --> DASH
```

---

## 4. Orquestração, Automação e Atualização Condicional (Databricks Workflow DAG)

O Workflow [`fast-track-dados-pipeline-medalhao`](../../databricks/workflows/pipeline_medalhao_job.json) executa **7 etapas em computação Serverless**, com agendamento cron demonstrativo (`06:00 America/Sao_Paulo`, salvo como `PAUSED` para ativação sob demanda), parâmetros globais repassados via `base_parameters` e ramificação condicional **`If/Else`** (`condition_task`) guiada por `dbutils.jobs.taskValues`:

```mermaid
flowchart LR
    T0["1. setup_estrutura_uc\n00_criar_estrutura_uc.sql"] --> T1["2. ingestao_apis_landing\n01_ingestao_apis_landing.py"]
    T1 -->|"taskValues: run_id, extract_date"| T2["3. landing_para_bronze\n02_landing_para_bronze.py"]
    T2 -->|"taskValues: run_id, extract_date"| T3["4. bronze_para_silver\n03_bronze_para_silver.py\n(MERGE IS DISTINCT FROM + Log)"]
    T3 -->|"taskValue: has_changes"| C{"5. verificar_novos_dados\nhas_changes == true?"}
    C -->|"true (UPDATED)"| T4["6. silver_para_gold\n04_silver_para_gold.sql"]
    T4 --> T5["7. governanca_delta\n05_delta_timetravel_otimizacao.sql"]
    C -->|"false (NO_CHANGES)"| SKIP["Gold preservada sem reprocessar\n(Job conclui como SUCCESS)"]
```

### Como funciona a detecção de novos dados e o log de execuções
- **Sem reescrever o que não mudou:** na Silver (`03_bronze_para_silver.py`), os `MERGE INTO` em `works`, `work_affiliations` e `annual_coverage` comparam os campos de negócio com `IS DISTINCT FROM` e contabilizam `num_inserted_rows` e `num_updated_rows`. Os dados antigos nunca são perdidos.
- **Decisão condicional:** se houver qualquer inserção/alteração (ou primeira carga, ou `force_gold=true`), `has_changes` sai como `"true"` e dispara `silver_para_gold` → `governanca_delta`. Caso contrário, `has_changes` sai como `"false"`, a Gold permanece intacta e a pipeline evita reprocessamento desnecessário.
- **Rastreabilidade e frescor:** toda execução grava uma linha em `workspace.ft_gold.gold_pipeline_execution_log` com `executed_at_utc`, `latest_publication_date` (data de publicação mais recente encontrada), `status` (`UPDATED` ou `NO_CHANGES`), contagens e mensagem explicativa — exibida diretamente nos KPIs/tabela do AI/BI Dashboard e exportada no projeto em [`databricks/evidencias/logs_execucao_pipeline.json`](../../databricks/evidencias/logs_execucao_pipeline.json).

### Parâmetros dinâmicos (Widgets / Job Parameters)

| Parâmetro | Padrão | Função |
|---|---|---|
| `catalog` | `workspace` | Catálogo alvo no Unity Catalog |
| `raw_schema`, `bronze_schema`, `silver_schema`, `gold_schema` | `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` | Esquemas dedicados de cada camada Medalhão |
| `start_year`, `end_year` | `2023`, `2025` | Janela de anos encerrados para extração no OpenAlex |
| `max_pages`, `per_page`, `interval` | `1`, `100`, `1.0` | Controle de volume, paginação e rate limit da API |
| `extract_date` | vazio (hoje UTC) | Data da partição `year=YYYY/month=MM/day=DD` na Landing |
| `load_mode` | `append` | Estratégia de escrita na Bronze (`append` preserva histórico de cargas; `overwrite` recria) |
| `force_gold` | `false` | Quando `true`, força a atualização da Gold mesmo se a busca não trouxer novos dados |

---

## 5. Modelo Dimensional da Camada Gold (Star Schema)

```mermaid
erDiagram
    dim_tempo ||--o{ fct_producao_cientifica : "year_key"
    dim_instituicao ||--o{ fct_producao_cientifica : "institution_key"
    dim_geografia ||--o{ fct_producao_cientifica : "geo_key"
    dim_tema ||--o{ fct_producao_cientifica : "topic_key"

    dim_tempo {
        INT year_key PK
        INT year
        STRING decade_label
        BIGINT source_available_works
        BIGINT last_fetched_works
        BOOLEAN is_complete_collection
        DATE last_extract_date
    }

    dim_instituicao {
        STRING institution_key PK
        STRING institution_id
        STRING institution_name
        STRING country_code
        STRING city_source
        STRING state_source
        BIGINT municipality_id
        STRING municipality_name
        STRING state_code
        STRING state_name
        STRING region_name
        STRING geo_status
    }

    dim_geografia {
        BIGINT geo_key PK
        BIGINT municipality_id
        STRING municipality_name
        STRING state_code
        STRING state_name
        STRING region_name
    }

    dim_tema {
        STRING topic_key PK
        STRING topic_id
        STRING topic_name
        STRING topic_domain
    }

    fct_producao_cientifica {
        STRING work_id PK
        STRING institution_key PK
        INT year_key FK
        BIGINT geo_key FK
        STRING topic_key FK
        DATE publication_date
        BIGINT citations
        BOOLEAN is_oa
        STRING oa_status
        INT authors_count
        BIGINT institutions_in_work
        BIGINT states_in_work
        DOUBLE work_fractional_weight
        BOOLEAN is_multi_institutional
        BOOLEAN is_multi_state
        STRING geo_status
    }
```

### Regra de ouro de granularidade na Tabela Fato
- **Grão:** 1 linha = 1 vínculo único `(work_id, institution_id)` com instituição brasileira.
- **Prevenção de dupla contagem:** um mesmo trabalho científico em coautoria entre 3 universidades brasileiras gera 3 linhas na `fct_producao_cientifica`. Por isso:
  - Para totais de citações ou contagem de artigos do recorte, os marts `gold_annual_production`, `gold_topic_trends` e `gold_collaboration_network` **deduplicam por `work_id`** antes de agregar.
  - Em `gold_institution_ranking`, disponibilizei tanto `works_count` (contagem integral de vínculos distintos) quanto `fractional_works_count` (`SUM(work_fractional_weight)`), para conseguir fazer somas aditivas sem dupla contagem.
  - Em `gold_annual_production`, `source_available_works` vem exclusivamente de `meta.count` (total nacional indexado), mantendo separação explícita em relação a `collected_works` (recorte coletado).

---

## 6. Dicionário Resumido das Camadas

| Camada | Objeto | Chave de Negócio | Estratégia de Carga |
|---|---|---|---|
| **Landing** | `/Volumes/workspace/ft_raw/landing/{entidade}/year=YYYY/month=MM/day=DD/{entidade}_{run_id}.json` | Arquivo imutável por `run_id` | Escrita particionada com SHA-256 |
| **Bronze** | `ft_bronze.works`, `institutions`, `municipalities`, `coverage_manifest` | Append fiel + `_run_id` | Delta `append` (ou `overwrite`) com `_ingested_at`, `_source_file`, `_extract_date`, `_run_id` |
| **Silver** | `ft_silver.works` | `work_id` | `MERGE INTO` idempotente |
| **Silver** | `ft_silver.institutions` | `institution_id` | `MERGE INTO` idempotente |
| **Silver** | `ft_silver.municipalities` | `municipality_id` | `MERGE INTO` idempotente |
| **Silver** | `ft_silver.work_affiliations` | `(work_id, institution_id)` | `MERGE INTO` idempotente após `explode` + JOIN IBGE (`UNICODE_CI_AI` + `Federal District` → `Distrito Federal`) |
| **Silver** | `ft_silver.annual_coverage` | `year` | `MERGE INTO` idempotente |
| **Gold** | `dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`, `fct_producao_cientifica` | Chaves dimensionais + `(work_id, institution_key)` | `CREATE OR REPLACE TABLE` + comentários Unity Catalog |
| **Gold** | `gold_annual_production`, `gold_institution_ranking`, `gold_geographic_distribution`, `gold_topic_trends`, `gold_collaboration_network`, `gold_regional_drivers` | Granularidade analítica por mart | `CREATE OR REPLACE TABLE` + comentários Unity Catalog |
| **Gold (Logs)** | `gold_pipeline_execution_log`, `gold_pipeline_step_log` | `run_id` + timestamp UTC | Delta `append` gravando resumo por execução (`UPDATED`/`NO_CHANGES`) e detalhes por camada/etapa (`SUCCESS`/`WARNING`/`FAILED`) |

---

## 7. Qualidade, Guardrails, Logs Estruturados e Governança Delta

1. **Logs estruturados em todo o processo (`src/pipeline_logging.py`):**
   - `PipelineLogger` emite JSON-lines padronizados em todas as camadas (`timestamp_utc`, `run_id`, `stage`, `step`, `level`, `status`, `duration_ms`, `metrics`, `error_type`) com mascaramento automático de credenciais (`api_key=***`, `token=***`).
   - Cada etapa persiste seu resultado (inclusive `FAILED` dentro de `try/except`) em **`workspace.ft_gold.gold_pipeline_step_log`** (espelhada em [`databricks/evidencias/logs_etapas_pipeline.json`](../../databricks/evidencias/logs_etapas_pipeline.json)), além do resumo consolidado em **`workspace.ft_gold.gold_pipeline_execution_log`**.
2. **Guardrails contra mudanças/indisponibilidade de APIs e inconsistência de dados:**
   - **Extração (`http_client.py` + `medalhao_ingest.py`):** retentativas com backoff exponencial e `Retry-After` logadas em JSON; `ApiContractError` se OpenAlex alterar `meta.count`/`results`/`authorships` ou se o IBGE devolver menos de 5.500 municípios ou mudar a hierarquia `regiao-imediata.regiao-intermediaria.UF.regiao`; releitura de integridade de cada arquivo gravado na Landing; `max_retries: 2` (30s) e `timeout_seconds: 600` no Workflow.
   - **Bronze (`02_landing_para_bronze.py`):** valida volume mínimo por entidade (`municipalities >= 5500`, demais `>= 1`) antes de gravar Delta.
   - **Silver (`03_bronze_para_silver.py`):** `check_rejection_threshold` bloqueia a carga se mais de 20% dos trabalhos forem descartados por inconsistência; guardrail geográfico alerta se > 10% ficarem sem município IBGE e bloqueia se > 50%; valida unicidade de chaves, datas, citações e integridade referencial antes de liberar a Gold.
3. **Versionamento e Time Travel (`05_delta_timetravel_otimizacao.sql`):**
   - `DESCRIBE HISTORY` auditando criação, `MERGE INTO`, `OPTIMIZE` e `VACUUM`.
   - Consulta explícita comparando `VERSION AS OF 0`, `VERSION AS OF 1` e a versão atual de `ft_silver.works`, comprovando rastreabilidade histórica e idempotência após múltiplas execuções.
4. **Otimização e Retenção:**
   - `OPTIMIZE ... ZORDER BY (...)` nas chaves de filtro/junção mais usadas na Silver e na Gold.
   - `VACUUM ... RETAIN 168 HOURS` (7 dias), equilibrando limpeza de arquivos órfãos e preservação segura do Time Travel.
5. **Catálogo Documentado:**
   - Todas as **13 tabelas Gold** e suas **53 colunas principais** possuem `COMMENT` no Unity Catalog, auditáveis via `workspace.information_schema.tables` e `workspace.information_schema.columns`.

---

## 8. Como Executar no Databricks Free Edition

### Opção A — Deploy e execução automatizados via Databricks CLI
```bash
# 1. Autenticar via OAuth no navegador (sem tokens fixos no código)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 2. Publicar módulos, notebooks, criar o Workflow, importar o AI/BI Dashboard e rodar o pipeline
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run
```

### Opção B — Execução manual pela interface do Databricks
1. Importe o repositório (ou a pasta `databricks/` + `src/`) no seu Workspace do Databricks.
2. Em **Workflows → Jobs**, importe/configure o job usando [`databricks/workflows/pipeline_medalhao_job.json`](../../databricks/workflows/pipeline_medalhao_job.json) apontando para os notebooks no seu Workspace (compute Serverless).
3. Clique em **Run now** (opcionalmente ajustando parâmetros como `start_year`, `end_year` ou `per_page`).
4. Abra o AI/BI Dashboard importado a partir de [`databricks/dashboard/producao_cientifica_br.lvdash.json`](../../databricks/dashboard/producao_cientifica_br.lvdash.json) conectado às tabelas de `workspace.ft_gold`.

### Testes unitários locais (sem dependência de rede ou credenciais)
```bash
.venv/bin/python -m unittest discover -s tests -v
```
