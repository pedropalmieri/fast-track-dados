# Arquitetura Medalhão no Databricks (Fast Track 3)

**Autor:** Pedro Palmieri  
**Ambiente:** Databricks Free Edition (Computação Serverless, Unity Catalog, Delta Lake, Workflows e AI/BI Dashboard)  
**Ferramentas:** Python, PySpark e Spark SQL

Neste documento eu reuni o desenho técnico da evolução do meu projeto [`fast-track-dados`](../../README.md) para um pipeline completo no Databricks, usando Arquitetura Medalhão, Star Schema, carga incremental idempotente (`MERGE INTO`), recursos do Delta Lake e orquestração com Databricks Workflows.

---

## 1. Problema e perguntas que o pipeline responde

Instituições brasileiras publicam centenas de milhares de trabalhos científicos por ano, mas os dados de produção acadêmica (OpenAlex) e os códigos oficiais de território brasileiro (IBGE) ficam em APIs separadas e chegam em JSONs aninhados.

Neste pipeline eu integro as duas fontes para responder a seis perguntas:

1. **Evolução anual (`gold_annual_production`):** como variou o total nacional de trabalhos ligados ao Brasil (`meta.count` do OpenAlex) por ano, e qual é o perfil de acesso aberto, citações e colaboração no recorte coletado?
2. **Ranking de instituições (`gold_institution_ranking`):** quais instituições brasileiras lideram a produção científica (contagem integral, fracionada e acumulada), as citações e o acesso aberto?
3. **Distribuição geográfica (`gold_geographic_distribution`):** como os trabalhos se distribuem entre macrorregiões, estados (UFs) e municípios oficiais do IBGE?
4. **Temas de pesquisa (`gold_topic_trends`):** quais temas principais e grandes áreas concentram mais trabalhos por ano e qual é a taxa de acesso aberto de cada um?
5. **Colaboração (`gold_collaboration_network`):** qual é a proporção de trabalhos feitos por uma única instituição frente às colaborações entre instituições no mesmo estado e entre estados diferentes?
6. **Diferenças regionais (`gold_regional_drivers`):** qual é a relação entre volume de publicações, quantidade de instituições ativas, concentração na universidade líder e colaboração interestadual por estado?

---

## 2. Fontes de dados (APIs REST via HTTPS porta 443)

| API | Endpoints usados | Papel no projeto | Pontos do desafio atendidos |
|---|---|---|---|
| **OpenAlex** (`https://api.openalex.org`) | `GET /works`, `GET /works/{id}`, `GET /institutions` | Trabalhos com afiliação brasileira (`institutions.country_code:br`), listas aninhadas de `authorships`/`institutions`, temas, acesso aberto, citações e total nacional (`meta.count`) | Múltiplas entidades, JSON aninhado, paginação por cursor e filtro por ano |
| **IBGE Localidades** (`https://servicodados.ibge.gov.br/api/v1/localidades`) | `GET /municipios`, `GET /regioes` (teste HTTPS) | Lista oficial de municípios com hierarquia aninhada (`regiao-imediata.regiao-intermediaria.UF.regiao`) | Entidade geográfica oficial para cruzar cidade + UF |

### Cuidados tomados na extração
- **Teste de conexão HTTPS (porta 443):** roda logo no início da ingestão ([`check_connectivity`](../../src/medalhao_ingest.py)) antes de começar a baixar os dados.
- **Limite de taxa e retentativas:** o [`HttpClient`](../../src/http_client.py) respeita um intervalo entre chamadas, usa timeouts explícitos `(10s, 60s)`, tenta novamente com espera crescente (até 4 tentativas) e respeita o cabeçalho `Retry-After` em erros `429` e `5xx`, sem insistir em erros `4xx` definitivos e sem expor credenciais nos logs.
- **Autorias cortadas em 100 autores:** a listagem `/works` traz só os primeiros 100 autores; quando `len(authorships) >= 100`, o código consulta `GET /works/{id}` para não perder instituições brasileiras que ficam depois desse limite.
- **Credenciais fora do código:** nenhuma chave fica salva nos scripts ou nos JSONs. Se eu precisar rodar com `max_pages > 1`, a função [`resolve_optional_api_key`](../../src/databricks_utils.py) lê opcionalmente do Databricks Secrets ou da variável de ambiente `OPENALEX_API_KEY`.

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
            G2["Data Marts e Logs (BI):\ngold_annual_production, gold_institution_ranking,\ngold_geographic_distribution, gold_topic_trends,\ngold_collaboration_network, gold_regional_drivers,\ngold_pipeline_execution_log, gold_pipeline_step_log"]
        end
    end

    subgraph GOV["Governança e Consumo"]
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

## 4. Orquestração e atualização condicional (Databricks Workflow)

O Workflow [`fast-track-dados-pipeline-medalhao`](../../databricks/workflows/pipeline_medalhao_job.json) tem **7 etapas em computação Serverless**, com agendamento diário às `06:00 (America/Sao_Paulo)` salvo como `PAUSED` para demonstração, parâmetros globais via `base_parameters` e uma etapa `If/Else` (`condition_task`) controlada por `dbutils.jobs.taskValues`:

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

### Como funciona a detecção de novos dados e o log
- **Só altera o que mudou:** na Silver (`03_bronze_para_silver.py`), os `MERGE INTO` em `works`, `work_affiliations` e `annual_coverage` comparam os campos de negócio com `IS DISTINCT FROM` e contam `num_inserted_rows` e `num_updated_rows`. O histórico já carregado nunca é apagado.
- **Decisão `If/Else`:** se houver inserção ou mudança (ou na primeira carga, ou com `force_gold=true`), `has_changes` sai como `"true"` e roda `silver_para_gold` e `governanca_delta`. Se nada mudou, `has_changes` sai como `"false"`, a Gold continua intacta e o Job economiza reprocessamento.
- **Registro de execuções e datas:** toda execução grava uma linha em `workspace.ft_gold.gold_pipeline_execution_log` com `executed_at_utc`, `latest_publication_date` (data de publicação mais recente encontrada), `status` (`UPDATED` ou `NO_CHANGES`), contagens e mensagem. Esses campos aparecem no topo e no rodapé do AI/BI Dashboard e também ficam exportados em [`databricks/evidencias/logs_execucao_pipeline.json`](../../databricks/evidencias/logs_execucao_pipeline.json).

### Parâmetros configuráveis (Widgets / Job Parameters)

| Parâmetro | Padrão | Função |
|---|---|---|
| `catalog` | `workspace` | Catálogo alvo no Unity Catalog |
| `raw_schema`, `bronze_schema`, `silver_schema`, `gold_schema` | `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` | Esquemas de cada camada Medalhão |
| `start_year`, `end_year` | `2023`, `2025` | Anos fechados usados na extração do OpenAlex |
| `max_pages`, `per_page`, `interval` | `1`, `100`, `1.0` | Controle de volume, paginação e intervalo entre chamadas |
| `extract_date` | vazio (hoje UTC) | Data da partição `year=YYYY/month=MM/day=DD` na Landing |
| `load_mode` | `append` | Modo de escrita na Bronze (`append` acumula histórico; `overwrite` recria) |
| `force_gold` | `false` | Quando `true`, atualiza a Gold mesmo sem novos registros na busca |

---

## 5. Modelo dimensional da camada Gold (Star Schema)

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

### Cuidado com granularidade e dupla contagem na tabela fato
- **Grão:** 1 linha representa 1 vínculo único `(work_id, institution_id)` com uma instituição brasileira.
- **Como evitei dupla contagem:** se um artigo tem coautoria entre 3 universidades brasileiras, ele gera 3 linhas na `fct_producao_cientifica`. Por isso:
  - Nos marts `gold_annual_production`, `gold_topic_trends` e `gold_collaboration_network`, eu deduplico por `work_id` antes de somar citações ou contar artigos.
  - Em `gold_institution_ranking`, calculei tanto `works_count` (contagem integral de vínculos) quanto `fractional_works_count` (`SUM(work_fractional_weight)`), para conseguir somar sem contar o mesmo artigo mais de uma vez.
  - Em `gold_annual_production`, `source_available_works` vem só do `meta.count` do OpenAlex (total nacional indexado), separado de `collected_works` (recorte coletado).

---

## 6. Dicionário resumido das camadas

| Camada | Objeto | Chave de negócio | Forma de carga |
|---|---|---|---|
| **Landing** | `/Volumes/workspace/ft_raw/landing/{entidade}/year=YYYY/month=MM/day=DD/{entidade}_{run_id}.json` | Arquivo único por `run_id` | Gravação particionada com SHA-256 |
| **Bronze** | `ft_bronze.works`, `institutions`, `municipalities`, `coverage_manifest` | Append fiel + `_run_id` | Delta `append` (ou `overwrite`) com `_ingested_at`, `_source_file`, `_extract_date`, `_run_id` |
| **Silver** | `ft_silver.works` | `work_id` | `MERGE INTO` idempotente |
| **Silver** | `ft_silver.institutions` | `institution_id` | `MERGE INTO` idempotente |
| **Silver** | `ft_silver.municipalities` | `municipality_id` | `MERGE INTO` idempotente |
| **Silver** | `ft_silver.work_affiliations` | `(work_id, institution_id)` | `MERGE INTO` idempotente após `explode` + JOIN IBGE (`UNICODE_CI_AI` + `Federal District` → `Distrito Federal`) |
| **Silver** | `ft_silver.annual_coverage` | `year` | `MERGE INTO` idempotente |
| **Gold** | `dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`, `fct_producao_cientifica` | Chaves dimensionais + `(work_id, institution_key)` | `CREATE OR REPLACE TABLE` + comentários no Unity Catalog |
| **Gold** | `gold_annual_production`, `gold_institution_ranking`, `gold_geographic_distribution`, `gold_topic_trends`, `gold_collaboration_network`, `gold_regional_drivers` | Granularidade de cada pergunta | `CREATE OR REPLACE TABLE` + comentários no Unity Catalog |
| **Gold (Logs)** | `gold_pipeline_execution_log`, `gold_pipeline_step_log` | `run_id` + timestamp UTC | Delta `append` com resumo por execução (`UPDATED`/`NO_CHANGES`) e detalhes por camada/etapa (`SUCCESS`/`WARNING`/`FAILED`) |

---

## 7. Qualidade, proteção contra falhas, logs e governança Delta

1. **Logs estruturados em todas as etapas (`src/pipeline_logging.py`):**
   - `PipelineLogger` imprime linhas JSON padronizadas (`timestamp_utc`, `run_id`, `stage`, `step`, `level`, `status`, `duration_ms`, `metrics`, `error_type`) e mascara valores sensíveis (`api_key=***`, `token=***`) antes de registrar.
   - Cada etapa salva o seu resultado (incluindo `FAILED` dentro de `try/except`) em `workspace.ft_gold.gold_pipeline_step_log` (exportada em [`databricks/evidencias/logs_etapas_pipeline.json`](../../databricks/evidencias/logs_etapas_pipeline.json)), além do resumo em `workspace.ft_gold.gold_pipeline_execution_log`.
2. **Checagens contra mudanças nas APIs e dados corrompidos:**
   - **Extração (`http_client.py` e `medalhao_ingest.py`):** retentativas com espera crescente e `Retry-After` registradas em log; erro `ApiContractError` caso o OpenAlex mude `meta.count`/`results`/`authorships` ou o IBGE retorne menos de 5.500 municípios ou altere a hierarquia `regiao-imediata.regiao-intermediaria.UF.regiao`; releitura de integridade dos arquivos gravados na Landing; `max_retries: 2` (30s) e `timeout_seconds: 600` no Workflow.
   - **Bronze (`02_landing_para_bronze.py`):** confere o volume mínimo de cada entidade (`municipalities >= 5500`, demais `>= 1`) antes de gravar em Delta.
   - **Silver (`03_bronze_para_silver.py`):** `check_rejection_threshold` interrompe a execução se mais de 20% dos trabalhos forem descartados por problema nos dados; a regra do IBGE gera alerta acima de 10% sem correspondência e bloqueia acima de 50%; antes de liberar a Gold, confere unicidade de chaves, datas, citações e integridade referencial.
3. **Versionamento e Time Travel (`05_delta_timetravel_otimizacao.sql`):**
   - `DESCRIBE HISTORY` mostra criação, `MERGE INTO`, `OPTIMIZE` e `VACUUM`.
   - Consulta comparando `VERSION AS OF 0`, `VERSION AS OF 1` e a versão atual de `ft_silver.works`, comprovando rastreabilidade e idempotência.
4. **Otimização e retenção:**
   - `OPTIMIZE ... ZORDER BY (...)` nas colunas mais usadas em filtros e joins na Silver e na Gold.
   - `VACUUM ... RETAIN 168 HOURS` (7 dias) para limpar arquivos antigos sem comprometer o Time Travel recente.
5. **Catálogo documentado:**
   - Todas as 13 tabelas Gold e suas 53 colunas principais têm `COMMENT` no Unity Catalog, verificáveis via `workspace.information_schema.tables` e `workspace.information_schema.columns`.

---

## 8. Como executar no Databricks Free Edition

### Opção A: Deploy e execução pelo Databricks CLI
```bash
# 1. Autenticar via OAuth no navegador (sem tokens fixos no código)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 2. Subir módulos, notebooks, Workflow e AI/BI Dashboard, e rodar o pipeline
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run
```

### Opção B: Execução manual pela interface do Databricks
1. Importe o repositório (ou as pastas `databricks/` e `src/`) no seu Workspace do Databricks.
2. Em **Workflows → Jobs**, importe ou configure o job usando [`databricks/workflows/pipeline_medalhao_job.json`](../../databricks/workflows/pipeline_medalhao_job.json) apontando para os notebooks no seu Workspace (compute Serverless).
3. Clique em **Run now** (se quiser, ajuste `start_year`, `end_year` ou `per_page`).
4. Abra o AI/BI Dashboard importado de [`databricks/dashboard/producao_cientifica_br.lvdash.json`](../../databricks/dashboard/producao_cientifica_br.lvdash.json) conectado às tabelas de `workspace.ft_gold`.

### Testes unitários locais (sem depender de internet ou credenciais)
```bash
.venv/bin/python -m unittest discover -s tests -v
```
