-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Produção científica brasileira: leitura da entrega
-- MAGIC **Pedro Palmieri.** Execute as células em ordem usando um SQL Warehouse. Elas apenas leem a execução `267adc0cb454`; não criam tabelas nem refazem a coleta.
-- MAGIC A pergunta é: o que podemos afirmar sobre o total indexado no OpenAlex e o que só podemos afirmar sobre os trabalhos que baixamos?

-- COMMAND ----------

SELECT year AS ano, source_available_works AS disponiveis_na_fonte,
       works_count AS coletados, oa_known AS acesso_conhecido,
       oa_count AS acesso_aberto, citations AS citacoes_do_recorte
FROM workspace.fast_track_run_267adc0cb454.annual
ORDER BY ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Por que 300 trabalhos geram 592 linhas?** Cada linha de `production` liga um trabalho a uma instituição brasileira. Se dois autores têm a mesma instituição, esse vínculo só conta uma vez. Não some citações nessa tabela sem antes separar os trabalhos.

-- COMMAND ----------

SELECT count(*) AS vinculos, count(DISTINCT work_id) AS trabalhos,
       count(DISTINCT institution_id) AS instituicoes
FROM workspace.fast_track_run_267adc0cb454.production;

-- COMMAND ----------

-- Que tipo de correspondência foi possível fazer entre OpenAlex e IBGE?
SELECT geo_status, count(*) AS vinculos FROM workspace.fast_track_run_267adc0cb454.production
GROUP BY geo_status ORDER BY vinculos DESC;

-- COMMAND ----------

-- As dez instituições com mais trabalhos nesta coleta de 2025 (não é um ranking nacional).
SELECT institution_name, institution_id, works_count FROM workspace.fast_track_run_267adc0cb454.institution_annual
WHERE year = 2025 ORDER BY works_count DESC, institution_id LIMIT 10;

-- COMMAND ----------

-- Um trabalho com instituições em dois estados pode entrar em ambos.
SELECT location_name AS estado, works_count, share_of_collected_works
FROM workspace.fast_track_run_267adc0cb454.geography
WHERE year = 2025 AND level = 'estado' ORDER BY works_count DESC, location_id;

-- COMMAND ----------

SELECT topic, works_count, oa_share FROM workspace.fast_track_run_267adc0cb454.topics
WHERE year = 2025 ORDER BY works_count DESC, topic LIMIT 10;

-- COMMAND ----------

-- Conferência independente: ler o ano das pastas do Parquet, não das tabelas Delta.
SELECT year, count(DISTINCT work_id) AS trabalhos
FROM read_files('/Volumes/workspace/fast_track_run_267adc0cb454/arquivos/parquet/production',
                format => 'parquet', partitionColumns => 'year')
GROUP BY year ORDER BY year;
