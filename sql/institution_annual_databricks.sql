-- Agrupo pelo ID porque o nome pode variar; uso um nome apenas para exibir o resultado.
SELECT year, institution_id, min(institution_name) AS institution_name,
       count(DISTINCT work_id) AS works_count
FROM {{schema}}.production
GROUP BY year, institution_id
