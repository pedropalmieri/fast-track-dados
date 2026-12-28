-- Consultas SQL que alimentam meu AI/BI Dashboard sobre a camada Gold (workspace.ft_gold)

-- 1. Evolução anual: total nacional indexado (meta.count) vs. métricas do recorte
SELECT
    year,
    source_available_works,
    collected_works,
    round(collection_coverage * 100, 4) AS coverage_pct,
    round(national_growth_rate * 100, 2) AS national_growth_pct,
    round(oa_share * 100, 1) AS oa_pct,
    total_citations,
    avg_citations_per_work,
    round(multi_institution_share * 100, 1) AS multi_inst_pct
FROM workspace.ft_gold.gold_annual_production
ORDER BY year;

-- 2. Top 15 instituições brasileiras por ano e acumulado
SELECT
    year,
    rank_in_year,
    institution_name,
    state_code,
    region_name,
    works_count,
    cumulative_works,
    total_citations,
    round(oa_share * 100, 1) AS oa_pct
FROM workspace.ft_gold.gold_institution_ranking
WHERE rank_in_year <= 15
ORDER BY year, rank_in_year, institution_name;

-- 3. Distribuição geográfica por macrorregião e por estado (UF)
SELECT
    year,
    geo_level,
    location_id,
    location_name,
    works_count,
    institutions_count,
    round(share_of_collected_works * 100, 1) AS participacao_pct
FROM workspace.ft_gold.gold_geographic_distribution
WHERE geo_level IN ('regiao', 'estado')
ORDER BY year, geo_level, works_count DESC;

-- 4a. Top 10 temas principais por ano com proporção de acesso aberto
WITH ranked AS (
    SELECT
        year,
        rank_in_year,
        topic_name,
        topic_domain,
        works_count,
        total_citations,
        round(oa_share * 100, 1) AS oa_pct,
        row_number() OVER (PARTITION BY year ORDER BY works_count DESC, total_citations DESC, topic_name) AS rn
    FROM workspace.ft_gold.gold_topic_trends
)
SELECT year, rank_in_year, topic_name, topic_domain, works_count, oa_pct, total_citations
FROM ranked
WHERE rn <= 10
ORDER BY year, rn;

-- 4b. Distribuição por grande área (domínio científico) por ano
SELECT
    year,
    topic_domain,
    sum(works_count) AS works_count,
    sum(total_citations) AS total_citations,
    round(try_divide(sum(oa_count), sum(works_count)) * 100, 1) AS oa_pct
FROM workspace.ft_gold.gold_topic_trends
GROUP BY year, topic_domain
ORDER BY year, works_count DESC;

-- 5. Perfil de colaboração multi-institucional e interestadual
SELECT
    year,
    collaboration_type,
    works_count,
    round(share_of_collected_works * 100, 1) AS participacao_pct,
    avg_institutions_per_work,
    round(oa_share * 100, 1) AS oa_pct,
    avg_citations_per_work
FROM workspace.ft_gold.gold_collaboration_network
ORDER BY year, works_count DESC;

-- 6. Conclusão final: o que ajuda a explicar a concentração regional por estado
SELECT
    state_code,
    state_name,
    region_name,
    active_institutions,
    works_count,
    works_per_institution,
    leader_institution_name,
    leader_concentration_pct,
    multi_state_collab_pct,
    avg_citations_per_work
FROM workspace.ft_gold.gold_regional_drivers
ORDER BY works_count DESC;

-- 7. Acompanhamento: última execução da pipeline, data mais recente nos dados e histórico de logs
SELECT
    date_format(from_utc_timestamp(executed_at_utc, 'America/Sao_Paulo'), 'dd/MM/yyyy HH:mm') AS executado_em_brt,
    date_format(latest_publication_date, 'dd/MM/yyyy') AS data_mais_recente,
    status,
    new_works_inserted AS novos,
    works_updated AS atualizados,
    total_silver_works AS total_preservado,
    gold_refreshed,
    message AS resumo
FROM workspace.ft_gold.gold_pipeline_execution_log
ORDER BY executed_at_utc DESC
LIMIT 20;
