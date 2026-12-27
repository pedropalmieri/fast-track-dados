-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 - Camada Gold (Star Schema, Tabelas Analíticas e Comentários no Unity Catalog)
-- MAGIC
-- MAGIC **Pedro Palmieri.** Nesta etapa eu monto a camada **Gold** (`${catalog}.${gold_schema}`) em **Spark SQL**, separada em duas partes:
-- MAGIC
-- MAGIC ### A. Modelagem Dimensional (Star Schema)
-- MAGIC - `dim_tempo`: calendário anual com o total nacional indexado (`meta.count`) e o sinal de completude da coleta.
-- MAGIC - `dim_instituicao`: instituições brasileiras enriquecidas com localização do IBGE e o status da correspondência.
-- MAGIC - `dim_geografia`: hierarquia oficial do IBGE (`municipality_id` → UF → macrorregião).
-- MAGIC - `dim_tema`: temas principais de pesquisa e seus domínios científicos.
-- MAGIC - `fct_producao_cientifica`: tabela fato no grão `(work_id, institution_id)`. Acrescentei `work_fractional_weight` (`1 / instituições no trabalho`) para permitir somas aditivas sem contar o mesmo trabalho duas vezes.
-- MAGIC
-- MAGIC ### B. Tabelas Analíticas prontas para BI e AI/BI Dashboard
-- MAGIC Montei seis tabelas derivadas do Star Schema para responder diretamente às minhas perguntas de negócio:
-- MAGIC 1. `gold_annual_production`: evolução anual nacional vs. métricas do recorte (acesso aberto, citações e colaboração).
-- MAGIC 2. `gold_institution_ranking`: ranking anual e acumulado das instituições brasileiras.
-- MAGIC 3. `gold_geographic_distribution`: distribuição por macrorregião, estado (UF) e município.
-- MAGIC 4. `gold_topic_trends`: principais temas científicos, citações e taxa de acesso aberto.
-- MAGIC 5. `gold_collaboration_network`: colaboração por trabalho (instituição única, multi-institucional no mesmo estado e multi-estadual).
-- MAGIC 6. `gold_regional_drivers`: resumo por estado e região ligando volume de publicações à quantidade de instituições ativas, concentração na universidade líder, colaboração interestadual e citações médias.
-- MAGIC
-- MAGIC No fim de cada bloco, deixei `COMMENT` nas tabelas e colunas principais no Unity Catalog.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'workspace';
CREATE WIDGET TEXT silver_schema DEFAULT 'ft_silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'ft_gold';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema}
COMMENT 'Camada Gold: modelo dimensional Star Schema e marts analíticos de produção científica brasileira.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.1. Dimensões do Star Schema (`dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`)

-- COMMAND ----------

-- Guardo o ano e o total nacional da API em dim_tempo para não misturar o censo com o recorte.
CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.dim_tempo
USING DELTA
COMMENT 'Dimensão temporal anual com o total nacional indexado informado pela API OpenAlex (meta.count).'
AS
SELECT
    year AS year_key,
    year,
    concat(cast(floor(year / 10) * 10 AS STRING), 's') AS decade_label,
    source_available_works,
    last_fetched_works,
    is_complete AS is_complete_collection,
    extract_date AS last_extract_date
FROM ${catalog}.${silver_schema}.annual_coverage
ORDER BY year;

ALTER TABLE ${catalog}.${gold_schema}.dim_tempo ALTER COLUMN year_key COMMENT 'Chave primária da dimensão temporal (ano calendário).';
ALTER TABLE ${catalog}.${gold_schema}.dim_tempo ALTER COLUMN source_available_works COMMENT 'Total nacional de trabalhos indexados no OpenAlex para o filtro BR no ano.';
ALTER TABLE ${catalog}.${gold_schema}.dim_tempo ALTER COLUMN is_complete_collection COMMENT 'Indica se a coleta esgotou todos os trabalhos disponíveis na fonte para o ano.';

-- COMMAND ----------

-- Uso o código oficial do município do IBGE como chave de dim_geografia.
CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.dim_geografia
USING DELTA
COMMENT 'Dimensão geográfica oficial do IBGE com hierarquia de município, estado (UF) e macrorregião.'
AS
SELECT
    municipality_id AS geo_key,
    municipality_id,
    municipality_name,
    state_code,
    state_name,
    region_name
FROM ${catalog}.${silver_schema}.municipalities;

ALTER TABLE ${catalog}.${gold_schema}.dim_geografia ALTER COLUMN geo_key COMMENT 'Chave primária geográfica (código oficial do município no IBGE).';
ALTER TABLE ${catalog}.${gold_schema}.dim_geografia ALTER COLUMN state_code COMMENT 'Sigla oficial da Unidade Federativa (ex.: SP, RJ, DF).';
ALTER TABLE ${catalog}.${gold_schema}.dim_geografia ALTER COLUMN region_name COMMENT 'Nome da macrorregião brasileira segundo o IBGE.';

-- COMMAND ----------

-- Consolido a localização da instituição uma única vez para facilitar os filtros no BI.
CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.dim_instituicao
USING DELTA
COMMENT 'Dimensão de instituições brasileiras cadastradas no OpenAlex enriquecidas com localização oficial do IBGE.'
AS
WITH geo_ref AS (
    SELECT
        institution_id,
        min(municipality_id) AS municipality_id,
        min(municipality_name) AS municipality_name,
        min(state_code) AS state_code,
        min(state_name) AS state_name,
        min(region_name) AS region_name,
        min(geo_status) AS geo_status
    FROM ${catalog}.${silver_schema}.work_affiliations
    GROUP BY institution_id
)
SELECT
    i.institution_id AS institution_key,
    i.institution_id,
    i.institution_name,
    i.country_code,
    i.city_source,
    i.state_source,
    g.municipality_id,
    g.municipality_name,
    g.state_code,
    g.state_name,
    g.region_name,
    coalesce(g.geo_status, 'sem_vinculo_no_recorte') AS geo_status
FROM ${catalog}.${silver_schema}.institutions i
LEFT JOIN geo_ref g ON g.institution_id = i.institution_id;

ALTER TABLE ${catalog}.${gold_schema}.dim_instituicao ALTER COLUMN institution_key COMMENT 'Chave primária da dimensão institucional (OpenAlex institution_id).';
ALTER TABLE ${catalog}.${gold_schema}.dim_instituicao ALTER COLUMN institution_name COMMENT 'Nome padronizado da instituição brasileira.';
ALTER TABLE ${catalog}.${gold_schema}.dim_instituicao ALTER COLUMN geo_status COMMENT 'Resultado da conciliação geográfica com o IBGE (ex.: correspondencia_exata, correspondencia_uf_traduzida).';

-- COMMAND ----------

-- Uso topic_id como chave e gero um hash determinístico quando o tema vem sem ID.
CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.dim_tema
USING DELTA
COMMENT 'Dimensão de temas científicos principais atribuídos pelo OpenAlex aos trabalhos coletados.'
AS
SELECT
    coalesce(topic_id, concat('SEM_ID::', sha2(topic_name, 256))) AS topic_key,
    topic_id,
    topic_name,
    min(topic_domain) AS topic_domain
FROM ${catalog}.${silver_schema}.works
GROUP BY coalesce(topic_id, concat('SEM_ID::', sha2(topic_name, 256))), topic_id, topic_name;

ALTER TABLE ${catalog}.${gold_schema}.dim_tema ALTER COLUMN topic_key COMMENT 'Chave substituta determinística do tema principal (topic_id ou hash quando ausente).';
ALTER TABLE ${catalog}.${gold_schema}.dim_tema ALTER COLUMN topic_name COMMENT 'Nome do tema principal ou Não informado quando ausente na origem.';
ALTER TABLE ${catalog}.${gold_schema}.dim_tema ALTER COLUMN topic_domain COMMENT 'Grande área científica associada ao tema principal.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.2. Tabela Fato (`fct_producao_cientifica`) — Grão: vínculo único `(work_id, institution_id)`

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.fct_producao_cientifica
USING DELTA
COMMENT 'Tabela fato da produção científica brasileira no grão (work_id, institution_id). Para somas sem duplicação por trabalho, deduplique por work_id ou utilize work_fractional_weight.'
AS
WITH collab_stats AS (
    SELECT
        work_id,
        count(DISTINCT institution_id) AS institutions_in_work,
        count(DISTINCT state_code) AS states_in_work
    FROM ${catalog}.${silver_schema}.work_affiliations
    GROUP BY work_id
)
SELECT
    a.work_id,
    a.institution_id AS institution_key,
    w.year AS year_key,
    a.municipality_id AS geo_key,
    coalesce(w.topic_id, concat('SEM_ID::', sha2(w.topic_name, 256))) AS topic_key,
    w.publication_date,
    w.citations,
    w.is_oa,
    w.oa_status,
    w.authors_count,
    c.institutions_in_work,
    c.states_in_work,
    round(try_divide(1.0, c.institutions_in_work), 6) AS work_fractional_weight,
    (c.institutions_in_work > 1) AS is_multi_institutional,
    (c.states_in_work > 1) AS is_multi_state,
    a.geo_status
FROM ${catalog}.${silver_schema}.work_affiliations a
INNER JOIN ${catalog}.${silver_schema}.works w ON w.work_id = a.work_id
INNER JOIN collab_stats c ON c.work_id = a.work_id;

ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN work_id COMMENT 'Identificador do trabalho científico no OpenAlex (parte da chave composta da fato).';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN institution_key COMMENT 'Chave estrangeira para dim_instituicao.';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN year_key COMMENT 'Chave estrangeira para dim_tempo.';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN geo_key COMMENT 'Chave estrangeira para dim_geografia (nula se sem correspondência IBGE).';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN topic_key COMMENT 'Chave estrangeira para dim_tema.';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN work_fractional_weight COMMENT 'Peso fracionário do vínculo (1 / número de instituições brasileiras no trabalho) para contagens aditivas sem dupla contagem.';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN is_multi_institutional COMMENT 'Verdadeiro quando o trabalho envolve duas ou mais instituições brasileiras distintas.';
ALTER TABLE ${catalog}.${gold_schema}.fct_producao_cientifica ALTER COLUMN is_multi_state COMMENT 'Verdadeiro quando o trabalho envolve instituições brasileiras em dois ou mais estados distintos.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.3. Mart 1: `gold_annual_production` — Pergunta 1: Série anual nacional vs. métricas do recorte

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_annual_production
USING DELTA
COMMENT 'Indicadores anuais separando o total nacional indexado (meta.count do OpenAlex) das métricas do recorte coletado.'
AS
WITH distinct_works AS (
    SELECT DISTINCT
        year_key AS year,
        work_id,
        is_oa,
        citations,
        is_multi_institutional
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica
),
annual_sample AS (
    SELECT
        year,
        count(*) AS collected_works,
        count(is_oa) AS oa_known,
        count_if(is_oa) AS oa_count,
        round(avg(int(is_oa)), 4) AS oa_share,
        coalesce(sum(citations), 0) AS total_citations,
        round(avg(citations), 2) AS avg_citations_per_work,
        count_if(is_multi_institutional) AS multi_institution_works
    FROM distinct_works
    GROUP BY year
),
joined AS (
    SELECT
        t.year,
        t.source_available_works,
        coalesce(s.collected_works, 0) AS collected_works,
        round(try_divide(coalesce(s.collected_works, 0), t.source_available_works), 6) AS collection_coverage,
        coalesce(s.oa_known, 0) AS oa_known,
        coalesce(s.oa_count, 0) AS oa_count,
        s.oa_share,
        coalesce(s.total_citations, 0) AS total_citations,
        s.avg_citations_per_work,
        coalesce(s.multi_institution_works, 0) AS multi_institution_works,
        round(try_divide(coalesce(s.multi_institution_works, 0), s.collected_works), 4) AS multi_institution_share
    FROM ${catalog}.${gold_schema}.dim_tempo t
    LEFT JOIN annual_sample s ON s.year = t.year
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
-- MAGIC ## 4.4. Mart 2: `gold_institution_ranking` — Pergunta 2: Ranking anual e acumulado por instituição

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_institution_ranking
USING DELTA
COMMENT 'Ranking anual e acumulado de instituições brasileiras no recorte coletado, construído sobre o Star Schema.'
AS
WITH base AS (
    SELECT
        f.year_key AS year,
        i.institution_id,
        min(i.institution_name) AS institution_name,
        min(i.municipality_name) AS municipality_name,
        min(i.state_code) AS state_code,
        min(i.region_name) AS region_name,
        count(DISTINCT f.work_id) AS works_count,
        round(sum(f.work_fractional_weight), 2) AS fractional_works_count,
        count_if(f.is_oa) AS oa_count,
        round(avg(int(f.is_oa)), 4) AS oa_share,
        coalesce(sum(f.citations), 0) AS total_citations,
        round(avg(f.citations), 2) AS avg_citations_per_work
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica f
    INNER JOIN ${catalog}.${gold_schema}.dim_instituicao i ON i.institution_key = f.institution_key
    GROUP BY f.year_key, i.institution_id
)
SELECT
    year,
    institution_id,
    institution_name,
    municipality_name,
    state_code,
    region_name,
    works_count,
    fractional_works_count,
    oa_count,
    oa_share,
    total_citations,
    avg_citations_per_work,
    dense_rank() OVER (PARTITION BY year ORDER BY works_count DESC, total_citations DESC, institution_id) AS rank_in_year,
    sum(works_count) OVER (PARTITION BY institution_id ORDER BY year ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_works
FROM base;

ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN institution_id COMMENT 'Identificador único da instituição no OpenAlex.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN institution_name COMMENT 'Nome padronizado da instituição brasileira.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN works_count COMMENT 'Trabalhos distintos vinculados à instituição no ano (contagem integral).';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN fractional_works_count COMMENT 'Contagem fracionada considerando coautorias entre múltiplas instituições.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN rank_in_year COMMENT 'Posição da instituição no ranking anual do recorte.';
ALTER TABLE ${catalog}.${gold_schema}.gold_institution_ranking ALTER COLUMN cumulative_works COMMENT 'Acumulado de trabalhos da instituição ao longo dos anos presentes na base.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.5. Mart 3: `gold_geographic_distribution` — Pergunta 3: Distribuição por região, estado e município

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_geographic_distribution
USING DELTA
COMMENT 'Distribuição geográfica dos trabalhos coletados em três níveis (regiao, estado e municipio) a partir do Star Schema.'
AS
WITH geo_union AS (
    SELECT
        f.year_key AS year,
        'regiao' AS geo_level,
        g.region_name AS location_id,
        g.region_name AS location_name,
        CAST(NULL AS STRING) AS state_code,
        g.region_name AS region_name,
        f.work_id,
        f.institution_key,
        f.is_oa
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica f
    INNER JOIN ${catalog}.${gold_schema}.dim_geografia g ON g.geo_key = f.geo_key

    UNION ALL

    SELECT
        f.year_key AS year,
        'estado' AS geo_level,
        g.state_code AS location_id,
        g.state_name AS location_name,
        g.state_code,
        g.region_name,
        f.work_id,
        f.institution_key,
        f.is_oa
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica f
    INNER JOIN ${catalog}.${gold_schema}.dim_geografia g ON g.geo_key = f.geo_key

    UNION ALL

    SELECT
        f.year_key AS year,
        'municipio' AS geo_level,
        string(g.municipality_id) AS location_id,
        g.municipality_name AS location_name,
        g.state_code,
        g.region_name,
        f.work_id,
        f.institution_key,
        f.is_oa
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica f
    INNER JOIN ${catalog}.${gold_schema}.dim_geografia g ON g.geo_key = f.geo_key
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
        count(DISTINCT institution_key) AS institutions_count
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
-- MAGIC ## 4.6. Mart 4: `gold_topic_trends` — Pergunta 4: Temas principais, acesso aberto e citações

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_topic_trends
USING DELTA
COMMENT 'Distribuição anual dos temas principais de pesquisa no recorte coletado, construída sobre o Star Schema.'
AS
WITH distinct_work_topic AS (
    SELECT DISTINCT
        f.year_key AS year,
        f.work_id,
        f.topic_key,
        f.is_oa,
        f.citations
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica f
),
agg AS (
    SELECT
        w.year,
        t.topic_id,
        t.topic_name,
        min(t.topic_domain) AS topic_domain,
        count(*) AS works_count,
        count_if(w.is_oa) AS oa_count,
        round(avg(int(w.is_oa)), 4) AS oa_share,
        coalesce(sum(w.citations), 0) AS total_citations
    FROM distinct_work_topic w
    INNER JOIN ${catalog}.${gold_schema}.dim_tema t ON t.topic_key = w.topic_key
    GROUP BY w.year, t.topic_id, t.topic_name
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
-- MAGIC ## 4.7. Mart 5: `gold_collaboration_network` — Pergunta 5: Colaboração multi-institucional e interestadual

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_collaboration_network
USING DELTA
COMMENT 'Perfil anual de colaboração científica classificando trabalhos em instituição única, multi-institucional no mesmo estado e multi-estadual.'
AS
WITH per_work AS (
    SELECT DISTINCT
        year_key AS year,
        work_id,
        is_oa,
        citations,
        institutions_in_work,
        states_in_work
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica
),
classified AS (
    SELECT
        year,
        CASE
            WHEN institutions_in_work = 1 THEN 'instituicao_unica'
            WHEN states_in_work > 1 THEN 'multi_estadual'
            ELSE 'multi_institucional_mesmo_estado'
        END AS collaboration_type,
        institutions_in_work,
        is_oa,
        citations
    FROM per_work
)
SELECT
    c.year,
    c.collaboration_type,
    count(*) AS works_count,
    round(try_divide(count(*), ann.collected_works), 4) AS share_of_collected_works,
    round(avg(c.institutions_in_work), 2) AS avg_institutions_per_work,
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
-- MAGIC ## 4.8. Mart 6: `gold_regional_drivers` — Síntese: por que certas regiões e estados publicam mais?

-- COMMAND ----------

CREATE OR REPLACE TABLE ${catalog}.${gold_schema}.gold_regional_drivers
USING DELTA
COMMENT 'Síntese por estado e região relacionando volume de publicações à densidade de instituições ativas, concentração na instituição líder, colaboração interestadual e citações médias.'
AS
WITH base AS (
    SELECT
        g.region_name,
        g.state_code,
        g.state_name,
        f.work_id,
        f.institution_key,
        i.institution_name,
        f.citations,
        f.is_oa,
        f.is_multi_institutional,
        f.is_multi_state
    FROM ${catalog}.${gold_schema}.fct_producao_cientifica f
    INNER JOIN ${catalog}.${gold_schema}.dim_geografia g ON g.geo_key = f.geo_key
    INNER JOIN ${catalog}.${gold_schema}.dim_instituicao i ON i.institution_key = f.institution_key
),
state_work AS (
    SELECT DISTINCT
        region_name,
        state_code,
        state_name,
        work_id,
        citations,
        is_oa,
        is_multi_institutional,
        is_multi_state
    FROM base
),
state_inst AS (
    SELECT
        state_code,
        institution_key,
        min(institution_name) AS institution_name,
        count(DISTINCT work_id) AS inst_works
    FROM base
    GROUP BY state_code, institution_key
),
state_leader AS (
    SELECT
        state_code,
        institution_name AS leader_institution_name,
        inst_works AS leader_works
    FROM state_inst
    QUALIFY row_number() OVER (PARTITION BY state_code ORDER BY inst_works DESC, institution_key) = 1
),
state_counts AS (
    SELECT
        state_code,
        count(DISTINCT institution_key) AS active_institutions
    FROM state_inst
    GROUP BY state_code
)
SELECT
    w.state_code,
    w.state_name,
    w.region_name,
    c.active_institutions,
    count(DISTINCT w.work_id) AS works_count,
    round(try_divide(count(DISTINCT w.work_id), c.active_institutions), 2) AS works_per_institution,
    l.leader_institution_name,
    l.leader_works,
    round(try_divide(l.leader_works, count(DISTINCT w.work_id)) * 100, 1) AS leader_concentration_pct,
    round(avg(int(w.is_multi_institutional)) * 100, 1) AS multi_institutional_collab_pct,
    round(avg(int(w.is_multi_state)) * 100, 1) AS multi_state_collab_pct,
    round(avg(int(w.is_oa)) * 100, 1) AS oa_pct,
    round(avg(w.citations), 1) AS avg_citations_per_work
FROM state_work w
INNER JOIN state_counts c ON c.state_code = w.state_code
INNER JOIN state_leader l ON l.state_code = w.state_code
GROUP BY
    w.state_code,
    w.state_name,
    w.region_name,
    c.active_institutions,
    l.leader_institution_name,
    l.leader_works
ORDER BY works_count DESC, w.state_code;

ALTER TABLE ${catalog}.${gold_schema}.gold_regional_drivers ALTER COLUMN active_institutions COMMENT 'Quantidade de instituições brasileiras distintas com produção no estado no recorte.';
ALTER TABLE ${catalog}.${gold_schema}.gold_regional_drivers ALTER COLUMN works_per_institution COMMENT 'Média de trabalhos distintos por instituição ativa no estado.';
ALTER TABLE ${catalog}.${gold_schema}.gold_regional_drivers ALTER COLUMN leader_concentration_pct COMMENT 'Percentual dos trabalhos do estado ligados à sua instituição líder (efeito polo-âncora).';
ALTER TABLE ${catalog}.${gold_schema}.gold_regional_drivers ALTER COLUMN multi_state_collab_pct COMMENT 'Percentual dos trabalhos do estado produzidos em coautoria com instituições de outros estados.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.9. Consultas de Validação das Perguntas de Negócio

-- COMMAND ----------

-- Pergunta 1: Evolução anual nacional vs. recorte coletado
SELECT * FROM ${catalog}.${gold_schema}.gold_annual_production ORDER BY year;

-- COMMAND ----------

-- Pergunta 2: Top 10 instituições brasileiras no ano mais recente
SELECT year, rank_in_year, institution_name, state_code, works_count, fractional_works_count, cumulative_works, total_citations, oa_share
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
