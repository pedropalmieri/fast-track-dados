-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 - Camada Gold (Modelagem Analítica e Documentação no Unity Catalog)
-- MAGIC
-- MAGIC Este notebook constrói as tabelas analíticas na camada **Gold** (`${catalog}.${gold_schema}`) usando **Spark SQL**, respondendo a **cinco perguntas de negócio** sobre a produção científica brasileira:
-- MAGIC
-- MAGIC 1. **Evolução anual (`gold_annual_production`)**: Como varia o total nacional indexado no OpenAlex por ano e qual o perfil de acesso aberto, citações e colaboração no recorte coletado?
-- MAGIC 2. **Ranking institucional (`gold_institution_ranking`)**: Quais instituições brasileiras concentram mais trabalhos, citações e acesso aberto por ano e no acumulado?
-- MAGIC 3. **Distribuição geográfica (`gold_geographic_distribution`)**: Como os trabalhos coletados se distribuem por macrorregião, estado (UF) e município?
-- MAGIC 4. **Temas de pesquisa (`gold_topic_trends`)**: Quais temas principais lideram o recorte anual e qual sua taxa de acesso aberto?
-- MAGIC 5. **Rede de colaboração (`gold_collaboration_network`)**: Qual a proporção de trabalhos com instituição única vs. colaboração multi-institucional e multi-estadual?
-- MAGIC
-- MAGIC Todas as tabelas e colunas principais recebem **descrições (comentários) no Unity Catalog** para governança e descoberta de dados.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'workspace';
CREATE WIDGET TEXT silver_schema DEFAULT 'ft_silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'ft_gold';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema}
COMMENT 'Camada Gold: tabelas analíticas de produção científica brasileira prontas para BI e AI/BI Dashboard.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.1. `gold_annual_production` — Pergunta 1: Série anual nacional vs. métricas do recorte

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_annual_production
USING DELTA
COMMENT 'Indicadores anuais separando o total nacional indexado (meta.count do OpenAlex) das métricas do recorte coletado.'
AS
WITH work_collab AS (
    SELECT
        work_id,
        count(DISTINCT institution_id) AS institutions_in_work
    FROM ${catalog}.${silver_schema}.work_affiliations
    GROUP BY work_id
),
annual_sample AS (
    SELECT
        w.year,
        count(*) AS collected_works,
        count(w.is_oa) AS oa_known,
        count_if(w.is_oa) AS oa_count,
        round(avg(int(w.is_oa)), 4) AS oa_share,
        coalesce(sum(w.citations), 0) AS total_citations,
        round(avg(w.citations), 2) AS avg_citations_per_work,
        count_if(c.institutions_in_work > 1) AS multi_institution_works
    FROM ${catalog}.${silver_schema}.works w
    LEFT JOIN work_collab c ON c.work_id = w.work_id
    GROUP BY w.year
),
joined AS (
    SELECT
        cov.year,
        cov.source_available_works,
        coalesce(s.collected_works, 0) AS collected_works,
        round(try_divide(coalesce(s.collected_works, 0), cov.source_available_works), 6) AS collection_coverage,
        coalesce(s.oa_known, 0) AS oa_known,
        coalesce(s.oa_count, 0) AS oa_count,
        s.oa_share,
        coalesce(s.total_citations, 0) AS total_citations,
        s.avg_citations_per_work,
        coalesce(s.multi_institution_works, 0) AS multi_institution_works,
        round(try_divide(coalesce(s.multi_institution_works, 0), s.collected_works), 4) AS multi_institution_share
    FROM ${catalog}.${silver_schema}.annual_coverage cov
    LEFT JOIN annual_sample s ON s.year = cov.year
)
SELECT
    year,
    source_available_works,
    collected_works,
    collection_coverage,
    round(try_divide(source_available_works, lag(source_available_works) OVER (ORDER BY year)) - 1, 4)
        AS national_growth_rate,
    round(try_divide(collected_works, lag(collected_works) OVER (ORDER BY year)) - 1, 4)
        AS sample_growth_rate,
    oa_known,
    oa_count,
    oa_share,
    total_citations,
    avg_citations_per_work,
    multi_institution_works,
    multi_institution_share
FROM joined
ORDER BY year;

ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN year COMMENT 'Ano de publicação do trabalho científico.';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN source_available_works COMMENT 'Total nacional indexado informado pela API OpenAlex (meta.count) para o filtro BR.';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN collected_works COMMENT 'Quantidade de trabalhos distintos efetivamente coletados no recorte do ano.';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN collection_coverage COMMENT 'Fração coletada sobre o total nacional indexado (collected_works / source_available_works).';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN national_growth_rate COMMENT 'Variação percentual YoY do total nacional indexado na fonte.';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN oa_share COMMENT 'Proporção de trabalhos em acesso aberto entre os registros com status conhecido.';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN total_citations COMMENT 'Soma de citações dos trabalhos distintos coletados no ano (fotografia da data de coleta).';
ALTER TABLE ${catalog}.${gold_schema}.gold_annual_production ALTER COLUMN multi_institution_share COMMENT 'Proporção de trabalhos coletados com 2 ou mais instituições brasileiras.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.2. `gold_institution_ranking` — Pergunta 2: Ranking anual e acumulado por instituição brasileira

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_institution_ranking
USING DELTA
COMMENT 'Ranking anual e acumulado de instituições brasileiras no recorte coletado, com métricas de acesso aberto e citações.'
AS
WITH base AS (
    SELECT
        a.year,
        a.institution_id,
        min(a.institution_name) AS institution_name,
        min(a.municipality_name) AS municipality_name,
        min(a.state_code) AS state_code,
        min(a.region_name) AS region_name,
        count(DISTINCT a.work_id) AS works_count,
        count_if(w.is_oa) AS oa_count,
        round(avg(int(w.is_oa)), 4) AS oa_share,
        coalesce(sum(w.citations), 0) AS total_citations,
        round(avg(w.citations), 2) AS avg_citations_per_work
    FROM ${catalog}.${silver_schema}.work_affiliations a
    INNER JOIN ${catalog}.${silver_schema}.works w ON w.work_id = a.work_id
    GROUP BY a.year, a.institution_id
)
SELECT
    year,
    institution_id,
    institution_name,
    municipality_name,
    state_code,
    region_name,
    works_count,
    oa_count,
    oa_share,
    total_citations,
    avg_citations_per_work,
    dense_rank() OVER (PARTITION BY year ORDER BY works_count DESC, total_citations DESC, institution_id) AS rank_in_year,
    sum(works_count) OVER (PARTITION BY institution_id ORDER BY year ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_works
FROM base;

ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN institution_id COMMENT 'Identificador único da instituição no OpenAlex.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN institution_name COMMENT 'Nome padronizado da instituição brasileira.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN works_count COMMENT 'Trabalhos distintos vinculados à instituição no ano.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN rank_in_year COMMENT 'Posição da instituição no ranking anual do recorte.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN cumulative_works COMMENT 'Acumulado de trabalhos da instituição ao longo dos anos presentes na base.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.3. `gold_geographic_distribution` — Pergunta 3: Distribuição territorial por região, estado e município

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_geographic_distribution
USING DELTA
COMMENT 'Distribuição geográfica dos trabalhos coletados em três níveis (regiao, estado e municipio) enriquecidos com IBGE.'
AS
WITH geo_union AS (
    SELECT
        a.year,
        'regiao' AS geo_level,
        a.region_name AS location_id,
        a.region_name AS location_name,
        CAST(NULL AS STRING) AS state_code,
        a.region_name AS region_name,
        a.work_id,
        a.institution_id,
        w.is_oa
    FROM ${catalog}.${silver_schema}.work_affiliations a
    INNER JOIN ${catalog}.${silver_schema}.works w ON w.work_id = a.work_id
    WHERE a.region_name IS NOT NULL

    UNION ALL

    SELECT
        a.year,
        'estado' AS geo_level,
        a.state_code AS location_id,
        a.state_name AS location_name,
        a.state_code,
        a.region_name,
        a.work_id,
        a.institution_id,
        w.is_oa
    FROM ${catalog}.${silver_schema}.work_affiliations a
    INNER JOIN ${catalog}.${silver_schema}.works w ON w.work_id = a.work_id
    WHERE a.state_code IS NOT NULL

    UNION ALL

    SELECT
        a.year,
        'municipio' AS geo_level,
        string(a.municipality_id) AS location_id,
        a.municipality_name AS location_name,
        a.state_code,
        a.region_name,
        a.work_id,
        a.institution_id,
        w.is_oa
    FROM ${catalog}.${silver_schema}.work_affiliations a
    INNER JOIN ${catalog}.${silver_schema}.works w ON w.work_id = a.work_id
    WHERE a.municipality_id IS NOT NULL
),
dedup_work_loc AS (
    SELECT DISTINCT
        year,
        geo_level,
        location_id,
        location_name,
        state_code,
        region_name,
        work_id,
        is_oa
    FROM geo_union
),
inst_per_loc AS (
    SELECT
        year,
        geo_level,
        location_id,
        count(DISTINCT institution_id) AS institutions_count
    FROM geo_union
    GROUP BY year, geo_level, location_id
),
agg AS (
    SELECT
        d.year,
        d.geo_level,
        d.location_id,
        min(d.location_name) AS location_name,
        min(d.state_code) AS state_code,
        min(d.region_name) AS region_name,
        count(DISTINCT d.work_id) AS works_count,
        round(avg(int(d.is_oa)), 4) AS oa_share
    FROM dedup_work_loc d
    GROUP BY d.year, d.geo_level, d.location_id
)
SELECT
    agg.year,
    agg.geo_level,
    agg.location_id,
    agg.location_name,
    agg.state_code,
    agg.region_name,
    agg.works_count,
    i.institutions_count,
    round(try_divide(agg.works_count, ann.collected_works), 4) AS share_of_collected_works,
    agg.oa_share,
    dense_rank() OVER (PARTITION BY agg.year, agg.geo_level ORDER BY agg.works_count DESC, agg.location_id)
        AS rank_in_level_year
FROM agg
INNER JOIN ${catalog}.${gold_schema}.gold_annual_production ann ON ann.year = agg.year
LEFT JOIN inst_per_loc i
    ON i.year = agg.year AND i.geo_level = agg.geo_level AND i.location_id = agg.location_id;

ALTER TABLE ${catalog}.${gold_schema}.gold_geographic_distribution ALTER COLUMN geo_level COMMENT 'Nível territorial da agregação: regiao, estado ou municipio.';
ALTER TABLE ${catalog}.${gold_schema}.gold_geographic_distribution ALTER COLUMN location_id COMMENT 'Identificador do local: nome da região, sigla da UF ou código IBGE do município.';
ALTER TABLE ${catalog}.${gold_schema}.gold_geographic_distribution ALTER COLUMN share_of_collected_works COMMENT 'Participação sobre os trabalhos coletados no ano (pode somar > 100% em coautorias entre locais).';
ALTER TABLE ${catalog}.${gold_schema}.gold_geographic_distribution ALTER COLUMN institutions_count COMMENT 'Quantidade de instituições distintas com produção no local naquele ano.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.4. `gold_topic_trends` — Pergunta 4: Temas principais, acesso aberto e citações por ano

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_topic_trends
USING DELTA
COMMENT 'Distribuição anual dos temas principais de pesquisa no recorte coletado, com taxa de acesso aberto e citações.'
AS
WITH agg AS (
    SELECT
        w.year,
        w.topic_id,
        w.topic_name,
        min(w.topic_domain) AS topic_domain,
        count(*) AS works_count,
        count_if(w.is_oa) AS oa_count,
        round(avg(int(w.is_oa)), 4) AS oa_share,
        coalesce(sum(w.citations), 0) AS total_citations
    FROM ${catalog}.${silver_schema}.works w
    GROUP BY w.year, w.topic_id, w.topic_name
)
SELECT
    agg.year,
    agg.topic_id,
    agg.topic_name,
    agg.topic_domain,
    agg.works_count,
    round(try_divide(agg.works_count, ann.collected_works), 4) AS share_of_collected_works,
    agg.oa_count,
    agg.oa_share,
    agg.total_citations,
    dense_rank() OVER (PARTITION BY agg.year ORDER BY agg.works_count DESC, agg.total_citations DESC, agg.topic_name)
        AS rank_in_year
FROM agg
INNER JOIN ${catalog}.${gold_schema}.gold_annual_production ann ON ann.year = agg.year;

ALTER TABLE ${catalog}.${gold_schema}.gold_topic_trends ALTER COLUMN topic_name COMMENT 'Tema principal atribuído pelo OpenAlex (ou Não informado quando ausente).';
ALTER TABLE ${catalog}.${gold_schema}.gold_topic_trends ALTER COLUMN topic_domain COMMENT 'Grande área científica associada ao tema principal.';
ALTER TABLE ${catalog}.${gold_schema}.gold_topic_trends ALTER COLUMN oa_share COMMENT 'Proporção de acesso aberto entre os trabalhos do tema no ano.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.5. `gold_collaboration_network` — Pergunta 5: Colaboração multi-institucional e interestadual

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_collaboration_network
USING DELTA
COMMENT 'Perfil anual de colaboração científica classificando trabalhos em instituição única, multi-institucional no mesmo estado e multi-estadual.'
AS
WITH per_work AS (
    SELECT
        w.year,
        w.work_id,
        w.is_oa,
        w.citations,
        count(DISTINCT a.institution_id) AS institutions_count,
        count(DISTINCT a.state_code) AS states_count
    FROM ${catalog}.${silver_schema}.works w
    INNER JOIN ${catalog}.${silver_schema}.work_affiliations a ON a.work_id = w.work_id
    GROUP BY w.year, w.work_id, w.is_oa, w.citations
),
classified AS (
    SELECT
        year,
        CASE
            WHEN institutions_count = 1 THEN 'instituicao_unica'
            WHEN states_count > 1 THEN 'multi_estadual'
            ELSE 'multi_institucional_mesmo_estado'
        END AS collaboration_type,
        institutions_count,
        is_oa,
        citations
    FROM per_work
)
SELECT
    c.year,
    c.collaboration_type,
    count(*) AS works_count,
    round(try_divide(count(*), ann.collected_works), 4) AS share_of_collected_works,
    round(avg(c.institutions_count), 2) AS avg_institutions_per_work,
    round(avg(int(c.is_oa)), 4) AS oa_share,
    round(avg(c.citations), 2) AS avg_citations_per_work
FROM classified c
INNER JOIN ${catalog}.${gold_schema}.gold_annual_production ann ON ann.year = c.year
GROUP BY c.year, c.collaboration_type, ann.collected_works
ORDER BY c.year, works_count DESC;

ALTER TABLE ${catalog}.${gold_schema}.gold_collaboration_network ALTER COLUMN collaboration_type COMMENT 'Classificação da colaboração brasileira no trabalho: instituicao_unica, multi_institucional_mesmo_estado ou multi_estadual.';
ALTER TABLE ${catalog}.${gold_schema}.gold_collaboration_network ALTER COLUMN avg_institutions_per_work COMMENT 'Média de instituições brasileiras distintas participantes por trabalho.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.6. Consultas de Validação das 5 Perguntas de Negócio

-- COMMAND ----------

-- Pergunta 1: Evolução anual nacional vs. recorte coletado
SELECT * FROM ${catalog}.${gold_schema}.gold_annual_production ORDER BY year;

-- COMMAND ----------

-- Pergunta 2: Top 10 instituições brasileiras no ano mais recente
SELECT year, rank_in_year, institution_name, state_code, works_count, cumulative_works, total_citations, oa_share
FROM ${catalog}.${gold_schema}.gold_institution_ranking
WHERE year = (SELECT max(year) FROM ${catalog}.${gold_schema}.gold_annual_production)
ORDER BY rank_in_year, institution_id
LIMIT 10;

-- COMMAND ----------

-- Pergunta 3: Distribuição por macrorregião em todos os anos
SELECT year, location_name AS regiao, works_count, institutions_count, share_of_collected_works
FROM ${catalog}.${gold_schema}.gold_geographic_distribution
WHERE geo_level = 'regiao'
ORDER BY year, works_count DESC;

-- COMMAND ----------

-- Pergunta 4: Top 10 temas principais no ano mais recente
SELECT year, rank_in_year, topic_name, topic_domain, works_count, oa_share, total_citations
FROM ${catalog}.${gold_schema}.gold_topic_trends
WHERE year = (SELECT max(year) FROM ${catalog}.${gold_schema}.gold_annual_production)
ORDER BY rank_in_year, topic_name
LIMIT 10;

-- COMMAND ----------

-- Pergunta 5: Perfil de colaboração multi-institucional e interestadual
SELECT * FROM ${catalog}.${gold_schema}.gold_collaboration_network ORDER BY year, works_count DESC;
