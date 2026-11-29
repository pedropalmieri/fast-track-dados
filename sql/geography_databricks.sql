WITH locations AS (
  SELECT year, work_id, 'municipio' AS level, string(municipality_id) AS location_id,
         municipality AS location_name FROM {{schema}}.production
  UNION ALL
  SELECT year, work_id, 'estado', state_code, state FROM {{schema}}.production
  UNION ALL
  SELECT year, work_id, 'regiao', region, region FROM {{schema}}.production
), counts AS (
  -- Duas instituicoes na mesma cidade contam como um trabalho ali; em cidades diferentes, conta em ambas.
  SELECT year, level, location_id, min(location_name) AS location_name,
         count(DISTINCT work_id) AS works_count FROM locations
  WHERE location_id IS NOT NULL GROUP BY year, level, location_id
)
SELECT c.*, try_divide(c.works_count, a.works_count) AS share_of_collected_works
FROM counts c JOIN {{schema}}.annual a USING (year)
