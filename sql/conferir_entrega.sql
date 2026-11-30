-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Produção científica brasileira: leitura da entrega
-- MAGIC **Pedro Palmieri.** Fixei a execução `267adc0cb454` para que todas as células leiam a mesma entrega. Para acompanhar, execute-as em ordem com um SQL Warehouse. Não há criação de tabelas nem nova coleta.
-- MAGIC Começo separando duas perguntas: quantos trabalhos o OpenAlex indexou por ano e o que posso afirmar sobre os 100 que baixei de cada ano?

-- COMMAND ----------

SELECT year AS ano, source_available_works AS disponiveis_na_fonte,
       works_count AS coletados, oa_known AS acesso_conhecido,
       oa_count AS acesso_aberto, citations AS citacoes_do_recorte
FROM workspace.fast_track_run_267adc0cb454.annual
ORDER BY ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Por que 300 trabalhos geram 592 linhas?** Em `production`, guardei uma linha por trabalho e instituição brasileira. Conto dois autores da mesma instituição como um só vínculo. Para somar citações, separo os trabalhos primeiro; do contrário, um trabalho com duas instituições contaria duas vezes.

-- COMMAND ----------

SELECT count(*) AS vinculos, count(DISTINCT work_id) AS trabalhos,
       count(DISTINCT institution_id) AS instituicoes
FROM workspace.fast_track_run_267adc0cb454.production;

-- COMMAND ----------

-- Agrupo pelo resultado do cruzamento para distinguir a correspondência direta da tradução de UF.
SELECT geo_status, count(*) AS vinculos FROM workspace.fast_track_run_267adc0cb454.production
GROUP BY geo_status ORDER BY vinculos DESC;

-- COMMAND ----------

-- Limitei a lista às dez instituições com mais trabalhos do recorte de 2025; não é um ranking nacional.
SELECT institution_name, institution_id, works_count FROM workspace.fast_track_run_267adc0cb454.institution_annual
WHERE year = 2025 ORDER BY works_count DESC, institution_id LIMIT 10;

-- COMMAND ----------

-- Conto o trabalho em cada estado em que há vínculo; por isso as participações não precisam somar 100%.
SELECT location_name AS estado, works_count, share_of_collected_works
FROM workspace.fast_track_run_267adc0cb454.geography
WHERE year = 2025 AND level = 'estado' ORDER BY works_count DESC, location_id;

-- COMMAND ----------

-- Ao lado da contagem por tema, mostro a proporção aberta entre os trabalhos com acesso conhecido.
SELECT topic, works_count, oa_share FROM workspace.fast_track_run_267adc0cb454.topics
WHERE year = 2025 ORDER BY works_count DESC, topic LIMIT 10;

-- COMMAND ----------

-- Leio o ano das pastas do Parquet para conferir a contagem exportada sem consultar production.
SELECT year, count(DISTINCT work_id) AS trabalhos
FROM read_files('/Volumes/workspace/fast_track_run_267adc0cb454/arquivos/parquet/production',
                format => 'parquet', partitionColumns => 'year')
GROUP BY year ORDER BY year;
