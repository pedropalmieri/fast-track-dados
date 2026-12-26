# Evidências de Execução — Databricks Workflows, Delta Lake e AI/BI Dashboard

Guardei nesta pasta todas as evidências reais coletadas no meu workspace **Databricks Free Edition (Serverless)** durante as execuções e validações da Arquitetura Medalhão.

## 1. Configuração e Execuções do Databricks Workflow (Job)

- **Nome do Job:** `fast-track-dados-pipeline-medalhao`
- **Job ID:** `593704773841371`
- **Formato:** `MULTI_TASK` (**7 etapas** em computação Serverless: 6 notebooks + 1 condição `If/Else`)
- **Agendamento:** cron diário às `06:00 (America/Sao_Paulo)` salvo com `pause_status: PAUSED` para demonstração segura
- **Exportação da configuração atual do Job:** [`workflow_config_export.json`](workflow_config_export.json)
- **Exportação do último Run concluído com sucesso:** [`workflow_run_evidencia.json`](workflow_run_evidencia.json)
- **Logs de execução e por etapa no projeto:** [`logs_execucao_pipeline.json`](logs_execucao_pipeline.json) e [`logs_etapas_pipeline.json`](logs_etapas_pipeline.json)

### Histórico de execuções validadas

| Execução | Run ID | Status | Duração | O que validei |
|---|---|---|---|---|
| 1ª execução | `239122077021383` | `TERMINATED / SUCCESS` | 4m 42s | Criação de esquemas/Volume, conectividade HTTPS (OpenAlex + IBGE), carga inicial Bronze/Silver/Gold e governança Delta |
| 2ª execução | `229986421438577` | `TERMINATED / SUCCESS` | 3m 49s | Reexecução completa comprovando **idempotência do `MERGE INTO`** na Silver e novas versões para **Time Travel** |
| 3ª execução | `176771330083717` | `TERMINATED / SUCCESS` | 2m 49s | Execução condicional (`If/Else`): detectou **`NO_CHANGES`**, pulou Gold/Governança (`SKIPPED/EXCLUDED`) preservando os dados e gravou `gold_pipeline_execution_log` |
| 4ª execução | `32764992518544` | `TERMINATED / SUCCESS` | 3m 19s | Validação completa dos guardrails de contrato/volume/IBGE e dos 6 registros granulares em `gold_pipeline_step_log` |

### DAG condicional das 7 etapas

```mermaid
flowchart LR
    T0["setup_estrutura_uc\nSUCCESS"] --> T1["ingestao_apis_landing\nSUCCESS (retry 2x)"]
    T1 --> T2["landing_para_bronze\nSUCCESS"]
    T2 --> T3["bronze_para_silver\nSUCCESS + Logs"]
    T3 --> C{"verificar_novos_dados\nhas_changes == true?"}
    C -->|"Sim (UPDATED)"| T4["silver_para_gold"]
    T4 --> T5["governanca_delta"]
    C -->|"Não (NO_CHANGES)"| S["Gold preservada\n(SKIPPED / SUCCESS)"]
```

---

## 2. Comprovação de Idempotência (`MERGE INTO`) — Bronze vs. Silver

Após **quatro execuções completas** do Workflow (`2026-12-24`), a camada Bronze acumulou o histórico de todas as cargas (`append`), enquanto a Silver manteve exatamente a contagem única sem duplicidades graças ao `MERGE INTO` por chave de negócio ([`auditoria_medalhao.json`](auditoria_medalhao.json)):

| Entidade | Bronze após 4 runs (`append`) | Silver após 4 runs (`MERGE`) | Chave de Negócio |
|---|---:|---:|---|
| `works` | 1.200 | **300** | `work_id` |
| `institutions` | 848 | **212** | `institution_id` |
| `municipalities` | 22.284 | **5.571** | `municipality_id` |
| `work_affiliations` | — (gerado via `explode`) | **562** | `(work_id, institution_id)` |
| `annual_coverage` / `coverage_manifest` | 12 | **3** | `year` |

- **Conciliação geográfica IBGE na Silver (`work_affiliations`):** 100% dos 562 vínculos conciliados (**539** por `correspondencia_exata` e **23** por `correspondencia_uf_traduzida` — `Federal District` → `Distrito Federal`).

---

## 3. Evidência Delta Lake — Histórico e Time Travel (`workspace.ft_silver.works`)

### `DESCRIBE HISTORY workspace.ft_silver.works`

| Versão | Operação | Timestamp (UTC) |
|---:|---|---|
| 0 | `CREATE TABLE` | `2026-12-24T13:13:31.175Z` |
| 1 | `MERGE` (1ª execução — 300 inserções) | `2026-12-24T13:13:34.386Z` |
| 2–3 | `VACUUM START` / `VACUUM END` (`168h`) | `2026-12-24T13:15:39Z` |
| 4 | `MERGE` (2ª execução — 0 inserções, 300 updates) | `2026-12-24T13:21:42.073Z` |
| 5–6 | `VACUUM START` / `VACUUM END` (`168h`) | `2026-12-24T13:23:15Z` |
| 7 | `MERGE` (3ª execução — `IS DISTINCT FROM`, 0 alterados) | `2026-12-24T15:00:28.788Z` |
| 8 | `MERGE` (4ª execução — `IS DISTINCT FROM` + guardrails, 0 alterados) | `2026-12-24T16:19:12.174Z` |

### Consulta Time Travel (`VERSION AS OF`)

| Snapshot consultado | Total de trabalhos | Total de citações |
|---|---:|---:|
| `VERSION AS OF 0` (criação da tabela) | 0 | 0 |
| `VERSION AS OF 1` (após 1º `MERGE`) | 300 | 33.172 |
| Versão atual (após 4 execuções + `VACUUM`) | 300 | 33.172 |

---

## 4. Camada Gold (Star Schema, Data Marts e Logs) no Unity Catalog

| Objeto em `workspace.ft_gold` | Tipo | Linhas |
|---|---|---:|
| `dim_tempo` | Dimensão | 3 |
| `dim_geografia` | Dimensão | 5.571 |
| `dim_instituicao` | Dimensão | 212 |
| `dim_tema` | Dimensão | 221 |
| `fct_producao_cientifica` | Fato | 562 |
| `gold_annual_production` | Data Mart (P1) | 3 |
| `gold_institution_ranking` | Data Mart (P2) | 307 |
| `gold_geographic_distribution` | Data Mart (P3) | 230 |
| `gold_topic_trends` | Data Mart (P4) | 266 |
| `gold_collaboration_network` | Data Mart (P5) | 9 |
| `gold_regional_drivers` | Data Mart (Conclusão regional) | 24 |
| `gold_pipeline_execution_log` | Log consolidado de execuções | 2 |
| `gold_pipeline_step_log` | Log granular por camada/etapa | 6 |

- **Auditoria de comentários no Unity Catalog (`information_schema`):** **13 de 13 tabelas Gold** com descrição (`COMMENT`) e **53 colunas** documentadas.

### Resultados principais observados em `gold_annual_production` (`2026-12-24`)

| Ano | Total Nacional Indexado (OpenAlex) | Variação YoY Nacional | Recorte Coletado | Acesso Aberto | Citações no Recorte | % Multi-Institucional |
|---:|---:|---:|---:|---:|---:|---:|
| 2023 | 306.182 | — | 100 | 93% | 11.995 | 44% |
| 2024 | 319.802 | +4,45% | 100 | 95% | 13.499 | 47% |
| 2025 | 319.440 | -0,11% | 100 | 94% | 7.678 | 41% |

---

## 5. AI/BI Dashboard Publicado (Databricks Lakeview)

- **Nome:** `Producao Cientifica Brasileira - Gold (Medalhao)`
- **Dashboard ID:** `01f1ff9cc9591c72bf0cbd2c46fb9df6`
- **Warehouse ID:** `c9d3d3137b502291`
- **Metadados exportados:** [`dashboard_evidencia.json`](dashboard_evidencia.json)
- **Definição versionada:** [`../dashboard/producao_cientifica_br.lvdash.json`](../dashboard/producao_cientifica_br.lvdash.json)

---

## 6. Validação Ponta a Ponta de Todas as Camadas (23/23 checks aprovados)

Rodei a auditoria [`validacao_camadas_completa.json`](validacao_camadas_completa.json) ao vivo no SQL Warehouse conferindo todos os elos do pipeline (`status: passed`, **23 de 23 verificações aprovadas**):

- **Landing (Volume):** 4 arquivos particionados por entidade em `/Volumes/workspace/ft_raw/landing/<entidade>/year=2026/month=12/day=24/` (`works`, `institutions`, `municipalities`, `coverage_manifest`).
- **Bronze:** 1.200 linhas em `ft_bronze.works` distribuídas em 4 `_run_id` distintos, **0** colunas de auditoria nulas (`_ingested_at`, `_source_file`, `_extract_date`, `_run_id`) e 100% preservando `authorships` aninhado.
- **Silver (`MERGE INTO`):**
  - Versão 1 (1ª carga): `numTargetRowsInserted = 300`, `numTargetRowsUpdated = 0`, `numOutputRows = 300`.
  - Versão 4 (2ª carga): `numTargetRowsInserted = 0`, `numTargetRowsUpdated = 300`, `numOutputRows = 300`.
  - Versões 7 e 8 (`IS DISTINCT FROM`): `0` inseridos, `0` atualizados, `NO_CHANGES` gravado no log e Gold preservada sem reprocessamento.
- **Gold (Star Schema):** `fct_producao_cientifica` com 562 vínculos, 300 trabalhos distintos, soma dos pesos fracionários `sum_fractional_weight = 300.00` e **0 chaves órfãs** contra `dim_tempo`, `dim_instituicao`, `dim_tema` e `dim_geografia`.
- **AI/BI Dashboard:** todas as **10 consultas dos datasets** (`ds_annual`, `ds_institutions`, `ds_regions`, `ds_states`, `ds_topics`, `ds_topic_domains`, `ds_collab`, `ds_regional_drivers`, `ds_pipeline_latest` e `ds_pipeline_log`) executadas ao vivo no SQL Warehouse com retorno válido e não vazio.
