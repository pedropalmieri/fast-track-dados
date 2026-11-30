-- Retiro os vinculos repetidos antes de calcular a participacao aberta por tema.
WITH works AS (
  SELECT DISTINCT year, work_id, topic_id, topic, is_oa FROM {{schema}}.production
)
SELECT year, topic_id, topic, count(*) AS works_count, avg(int(is_oa)) AS oa_share
FROM works GROUP BY year, topic_id, topic
