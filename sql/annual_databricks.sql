-- Uso o manifesto da mesma coleta para nao comparar o recorte com um total de outra data.
WITH works AS (
  -- Separo os trabalhos antes de somar citacoes: duas instituicoes nao significam dois artigos.
  SELECT DISTINCT year, work_id, citations, is_oa
  FROM {{schema}}.production
), totals AS (
  SELECT year, count(*) AS works_count, sum(citations) AS citations,
         count(is_oa) AS oa_known, avg(int(is_oa)) AS oa_share,
         count_if(is_oa) AS oa_count
  FROM works GROUP BY year
), manifest AS (
  SELECT start_year, end_year, coverage
  FROM read_files('{{raw}}/manifest.json',
                  format => 'json', multiLine => true)
), years AS (
  -- Partir do periodo solicitado deixa visivel um ano que ficou sem registros na coleta.
  SELECT explode(sequence(start_year, end_year)) AS year FROM manifest
), coverage AS (
  SELECT c.year, count(*) AS entries, max(c.available) AS available, max(c.fetched) AS fetched
  FROM manifest, LATERAL explode(coverage) AS item(c)
  GROUP BY c.year
), annual AS (
  SELECT y.year, t.works_count, t.citations, t.oa_known, t.oa_share, t.oa_count,
         CASE WHEN c.entries = 1 AND c.available >= c.fetched AND c.fetched = t.works_count
              THEN c.available ELSE raise_error('Cobertura anual ausente ou inconsistente')
         END AS source_available_works
  FROM years y LEFT JOIN coverage c USING (year) LEFT JOIN totals t USING (year)
)
SELECT *, try_divide(works_count, source_available_works) AS collection_coverage,
       try_divide(source_available_works, lag(source_available_works) OVER (ORDER BY year)) - 1
         AS national_growth_rate,
       try_divide(works_count, lag(works_count) OVER (ORDER BY year)) - 1 AS sample_growth_rate
FROM annual
ORDER BY year
