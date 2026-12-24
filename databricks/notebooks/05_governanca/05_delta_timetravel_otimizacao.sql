-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 - Recursos Delta Lake e Governança no Unity Catalog
-- MAGIC
-- MAGIC Este notebook demonstra e aplica os recursos avançados do **Delta Lake** e governança exigidos pelo desafio:
-- MAGIC 1. **Versionamento e Auditoria (`DESCRIBE HISTORY`)**: histórico completo de operações (`CREATE`, `MERGE`, `OPTIMIZE`) nas tabelas Silver e Gold.
-- MAGIC 2. **Time Travel (`VERSION AS OF`)**: consulta explícita comparando a versão inicial (`VERSION AS OF 0`) com a versão atual após operações de upsert/atualização.
-- MAGIC 3. **Otimização de Armazenamento (`OPTIMIZE` e `VACUUM`)**: compactação de pequenos arquivos com `ZORDER BY` nas chaves mais consultadas e gestão de retenção de arquivos antigos (`RETAIN 168 HOURS` — janela recomendada de 7 dias).
-- MAGIC 4. **Documentação no Unity Catalog**: conferência dos comentários registrados nas tabelas e colunas da camada Gold via `information_schema`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'workspace';
CREATE WIDGET TEXT silver_schema DEFAULT 'ft_silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'ft_gold';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.1. Histórico de Transações Delta (`DESCRIBE HISTORY`)

-- COMMAND ----------

DESCRIBE HISTORY ${catalog}.${silver_schema}.works;

-- COMMAND ----------

DESCRIBE HISTORY ${catalog}.${silver_schema}.work_affiliations;

-- COMMAND ----------

DESCRIBE HISTORY ${catalog}.${gold_schema}.fct_producao_cientifica;

-- COMMAND ----------

DESCRIBE HISTORY ${catalog}.${gold_schema}.gold_annual_production;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.2. Demonstração de Time Travel (`VERSION AS OF`)
-- MAGIC
-- MAGIC A consulta abaixo compara a **versão inicial (`VERSION AS OF 0`)** da tabela `silver.works` com o estado **atual** após operações de `MERGE INTO` / reexecução do Workflow. Em uma reexecução com os mesmos dados, a contagem permanece estável (idempotência), enquanto novas execuções ou atualizações de citações preservam o snapshot histórico na versão 0.

-- COMMAND ----------

SELECT
    'versao_0_inicial' AS snapshot,
    count(*) AS total_trabalhos,
    coalesce(sum(citations), 0) AS total_citacoes,
    max(updated_at) AS ultima_atualizacao
FROM ${catalog}.${silver_schema}.works VERSION AS OF 0

UNION ALL

SELECT
    'versao_1_primeiro_merge' AS snapshot,
    count(*) AS total_trabalhos,
    coalesce(sum(citations), 0) AS total_citacoes,
    max(updated_at) AS ultima_atualizacao
FROM ${catalog}.${silver_schema}.works VERSION AS OF 1

UNION ALL

SELECT
    'versao_atual' AS snapshot,
    count(*) AS total_trabalhos,
    coalesce(sum(citations), 0) AS total_citacoes,
    max(updated_at) AS ultima_atualizacao
FROM ${catalog}.${silver_schema}.works;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.3. Otimização de Armazenamento (`OPTIMIZE` + `ZORDER BY`) e Retenção (`VACUUM`)

-- COMMAND ----------

-- Compacta pequenos arquivos e organiza a localidade de dados nas chaves de consulta frequente.
OPTIMIZE ${catalog}.${silver_schema}.works ZORDER BY (year, work_id);
OPTIMIZE ${catalog}.${silver_schema}.work_affiliations ZORDER BY (year, institution_id, state_code);
OPTIMIZE ${catalog}.${gold_schema}.dim_tempo;
OPTIMIZE ${catalog}.${gold_schema}.dim_geografia ZORDER BY (state_code, municipality_id);
OPTIMIZE ${catalog}.${gold_schema}.dim_instituicao ZORDER BY (state_code, institution_key);
OPTIMIZE ${catalog}.${gold_schema}.dim_tema;
OPTIMIZE ${catalog}.${gold_schema}.fct_producao_cientifica ZORDER BY (year_key, institution_key, geo_key);
OPTIMIZE ${catalog}.${gold_schema}.gold_annual_production;
OPTIMIZE ${catalog}.${gold_schema}.gold_institution_ranking ZORDER BY (year, institution_id);
OPTIMIZE ${catalog}.${gold_schema}.gold_geographic_distribution ZORDER BY (year, geo_level, state_code);
OPTIMIZE ${catalog}.${gold_schema}.gold_topic_trends ZORDER BY (year, topic_name);
OPTIMIZE ${catalog}.${gold_schema}.gold_collaboration_network;

-- COMMAND ----------

-- Aplica limpeza segura respeitando a janela padrão de retenção de 7 dias (168 horas) para preservar Time Travel.
VACUUM ${catalog}.${silver_schema}.works RETAIN 168 HOURS;
VACUUM ${catalog}.${silver_schema}.work_affiliations RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.dim_tempo RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.dim_geografia RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.dim_instituicao RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.dim_tema RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.fct_producao_cientifica RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.gold_annual_production RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.gold_institution_ranking RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.gold_geographic_distribution RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.gold_topic_trends RETAIN 168 HOURS;
VACUUM ${catalog}.${gold_schema}.gold_collaboration_network RETAIN 168 HOURS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.4. Auditoria da Documentação no Unity Catalog (Camada Gold)

-- COMMAND ----------

SELECT
    table_catalog,
    table_schema,
    table_name,
    table_type,
    comment
FROM ${catalog}.information_schema.tables
WHERE table_schema = '${gold_schema}'
ORDER BY table_name;

-- COMMAND ----------

SELECT
    table_name,
    column_name,
    data_type,
    comment
FROM ${catalog}.information_schema.columns
WHERE table_schema = '${gold_schema}'
  AND comment IS NOT NULL
ORDER BY table_name, ordinal_position;
