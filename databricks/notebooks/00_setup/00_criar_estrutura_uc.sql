-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 - Estrutura de Governança no Unity Catalog (Arquitetura Medalhão)
-- MAGIC
-- MAGIC Este notebook prepara os esquemas dedicados da **Arquitetura Medalhão** e o **Volume Landing/Raw** no Unity Catalog (`catalog.schema.object`), sem alterar as entregas anteriores do repositório.
-- MAGIC
-- MAGIC | Camada | Esquema padrão | Finalidade |
-- MAGIC |---|---|---|
-- MAGIC | Landing / Raw | `workspace.ft_raw` (Volume `landing`) | Persistência dos arquivos JSON originais por entidade e data de extração (`year/month/day`) |
-- MAGIC | Bronze | `workspace.ft_bronze` | Tabelas Delta gerenciadas fiéis aos JSONs brutos + metadados técnicos de auditoria |
-- MAGIC | Silver | `workspace.ft_silver` | Dados limpos, tipados, desaninhados, deduplicados e atualizados via `MERGE` idempotente |
-- MAGIC | Gold | `workspace.ft_gold` | Tabelas analíticas prontas para negócio e AI/BI Dashboard, documentadas no catálogo |

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'workspace';
CREATE WIDGET TEXT raw_schema DEFAULT 'ft_raw';
CREATE WIDGET TEXT bronze_schema DEFAULT 'ft_bronze';
CREATE WIDGET TEXT silver_schema DEFAULT 'ft_silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'ft_gold';

-- COMMAND ----------

-- Cria os esquemas dedicados por camada dentro do catálogo Unity Catalog.
CREATE SCHEMA IF NOT EXISTS ${catalog}.${raw_schema}
COMMENT 'Camada Landing/Raw: armazenamento dos arquivos JSON originais extraídos das APIs OpenAlex e IBGE.';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${bronze_schema}
COMMENT 'Camada Bronze: ingestão fiel dos JSONs brutos em tabelas Delta gerenciadas com metadados técnicos de auditoria.';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${silver_schema}
COMMENT 'Camada Silver: entidades limpas, tipadas, desaninhadas, validadas e atualizadas de forma incremental idempotente (MERGE).';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema}
COMMENT 'Camada Gold: tabelas analíticas de produção científica brasileira prontas para BI e perguntas de negócio.';

-- COMMAND ----------

-- Cria o Volume gerenciado que recebe os JSONs brutos organizados por entidade e data de extração.
CREATE VOLUME IF NOT EXISTS ${catalog}.${raw_schema}.landing
COMMENT 'Volume de aterrissagem (Landing/Raw) particionado por entidade e year=YYYY/month=MM/day=DD.';

-- COMMAND ----------

-- Confirma os esquemas e o volume criados no catálogo.
SHOW SCHEMAS IN ${catalog} LIKE 'ft_*';

-- COMMAND ----------

SHOW VOLUMES IN ${catalog}.${raw_schema};
