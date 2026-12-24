-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 - Delta Lake e Governança no Unity Catalog
-- MAGIC
-- MAGIC **Pedro Palmieri.** Aqui eu confiro o versionamento das tabelas Delta, testo o Time Travel após os `MERGE`, rodo a manutenção de armazenamento e valido os comentários gravados no catálogo:
-- MAGIC 1. **Histórico (`DESCRIBE HISTORY`)**: acompanho `CREATE`, `MERGE`, `OPTIMIZE` e `VACUUM` na Silver e na Gold.
-- MAGIC 2. **Time Travel (`VERSION AS OF`)**: comparo a versão inicial (`0`), a versão do primeiro `MERGE` (`1`) e o estado atual para provar rastreabilidade e idempotência.
-- MAGIC 3. **Manutenção (`OPTIMIZE` e `VACUUM`)**: compacto pequenos arquivos com `ZORDER BY` nas chaves que mais filtro e mantenho 168 horas (7 dias) de retenção no `VACUUM`.
-- MAGIC 4. **Catálogo**: consulto `information_schema` para confirmar que todas as tabelas e colunas principais da Gold estão comentadas.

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
-- MAGIC Aqui eu comparo a **versão inicial (`VERSION AS OF 0`)**, o **primeiro `MERGE` (`VERSION AS OF 1`)** e a **versão atual** de `silver.works`. Em reexecuções com os mesmos dados, a contagem não muda (o `MERGE` é idempotente), enquanto snapshots antigos continuam acessíveis.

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

-- Compacto pequenos arquivos e aplico ZORDER nas colunas mais usadas em filtros e joins.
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
OPTIMIZE ${catalog}.${gold_schema}.gold_regional_drivers;

-- COMMAND ----------

-- Mantenho a retenção padrão de 7 dias (168 horas) para limpar arquivos antigos sem quebrar o Time Travel.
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
VACUUM ${catalog}.${gold_schema}.gold_regional_drivers RETAIN 168 HOURS;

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
