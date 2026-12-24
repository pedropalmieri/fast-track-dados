-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 - Estrutura no Unity Catalog (Arquitetura Medalhão)
-- MAGIC
-- MAGIC **Pedro Palmieri.** Aqui eu crio os quatro esquemas da Arquitetura Medalhão e o Volume `landing` dentro do catálogo `workspace`, mantendo intactas as entregas anteriores do repositório.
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

-- Separei um esquema por camada para deixar clara a evolução dos dados no catálogo.
CREATE SCHEMA IF NOT EXISTS ${catalog}.${raw_schema}
COMMENT 'Camada Landing/Raw: armazenamento dos arquivos JSON originais extraídos das APIs OpenAlex e IBGE.';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${bronze_schema}
COMMENT 'Camada Bronze: ingestão fiel dos JSONs brutos em tabelas Delta gerenciadas com metadados técnicos de auditoria.';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${silver_schema}
COMMENT 'Camada Silver: entidades limpas, tipadas, desaninhadas, validadas e atualizadas de forma incremental idempotente (MERGE).';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema}
COMMENT 'Camada Gold: tabelas analíticas de produção científica brasileira prontas para BI e perguntas de negócio.';

-- COMMAND ----------

-- Uso um Volume gerenciado do Unity Catalog em vez de caminhos legados do DBFS.
CREATE VOLUME IF NOT EXISTS ${catalog}.${raw_schema}.landing
COMMENT 'Volume de aterrissagem (Landing/Raw) particionado por entidade e year=YYYY/month=MM/day=DD.';

-- COMMAND ----------

-- Confiro no final se os esquemas e o volume foram criados no lugar certo.
SHOW SCHEMAS IN ${catalog} LIKE 'ft_*';

-- COMMAND ----------

SHOW VOLUMES IN ${catalog}.${raw_schema};
