# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Camada Silver (Limpeza, Desaninhamento, Qualidade e Upsert Idempotente)
# MAGIC
# MAGIC **Pedro Palmieri.** Nesta etapa eu transformo os dados brutos da **Bronze** em tabelas limpas (`snake_case`) na **Silver**:
# MAGIC - **Tipagem e limpeza**: converto datas (`DATE`), contagens (`BIGINT`) e acesso aberto (`BOOLEAN`), padronizo textos e descarto registros sem chave ou inconsistentes.
# MAGIC - **Desaninhamento**: abro `authorships` e `institutions` com `explode` e desaninho a hierarquia de municípios do IBGE.
# MAGIC - **Idempotência (`MERGE INTO`)**: atualizo registros que já existem e insiro apenas os novos, para conseguir reexecutar o pipeline sem gerar duplicatas.
# MAGIC - **Qualidade**: rodo checagens automáticas ao final; se alguma regra falhar, paro a execução antes de chegar à Gold.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo Unity Catalog")
dbutils.widgets.text("bronze_schema", "ft_bronze", "Esquema Bronze")
dbutils.widgets.text("silver_schema", "ft_silver", "Esquema Silver")
dbutils.widgets.text("gold_schema", "ft_gold", "Esquema Gold (onde gravo o log de execuções)")
dbutils.widgets.text("run_id", "", "ID da execução (vazio = task anterior ou todos os registros da Bronze)")
dbutils.widgets.dropdown("force_gold", "false", ["false", "true"], "Forçar atualização da Gold mesmo sem dados novos")

# COMMAND ----------

import json
import sys
import time
from pathlib import Path
from pyspark.sql import Window, functions as F

# Importo as funções compartilhadas de src/ para manter o mesmo padrão de validação entre notebooks.
candidates = [Path.cwd(), *Path.cwd().parents]
repo_root = next((p for p in candidates if (p / "src" / "databricks_utils.py").exists()), None)
if repo_root is None:
    raise FileNotFoundError("Não foi possível localizar src/databricks_utils.py no Workspace.")
if str(repo_root) not in sys.path:
    sys.path.insert(0, str(repo_root))

from src.databricks_utils import resolve_task_param, validate_identifier
from src.pipeline_logging import (
    DataQualityGuardrailError,
    PipelineLogger,
    check_rejection_threshold,
    record_step_log,
)

catalog = validate_identifier(dbutils.widgets.get("catalog"), "catálogo")
bronze_schema = validate_identifier(dbutils.widgets.get("bronze_schema"), "esquema Bronze")
silver_schema = validate_identifier(dbutils.widgets.get("silver_schema"), "esquema Silver")
gold_schema = validate_identifier(dbutils.widgets.get("gold_schema"), "esquema Gold")
run_id = resolve_task_param(dbutils, "run_id", "landing_para_bronze", "run_id", "")
force_gold = dbutils.widgets.get("force_gold").strip().lower() == "true"
log = PipelineLogger("silver", run_id or "manual")
silver_started = time.monotonic()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{silver_schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{gold_schema}")
print(
    f"Silver | bronze={catalog}.{bronze_schema} -> silver={catalog}.{silver_schema} "
    f"| run_id={run_id or 'ALL'} | force_gold={force_gold}"
)


def _merge_counts(result_df) -> tuple[int, int]:
    """Lê quantas linhas foram inseridas e realmente atualizadas pelo MERGE INTO."""
    row = result_df.first()
    if row is None:
        return 0, 0
    metrics = row.asDict()
    return int(metrics.get("num_inserted_rows", 0)), int(metrics.get("num_updated_rows", 0))


def read_bronze(entity: str):
    df = spark.table(f"{catalog}.{bronze_schema}.{entity}")
    if run_id and run_id != "manual":
        filtered = df.filter(F.col("_run_id") == run_id)
        if filtered.limit(1).count() > 0:
            return filtered
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.1. `silver.works` — Trabalhos científicos limpos, tipados e atualizados via MERGE

# COMMAND ----------

bronze_works = read_bronze("works")

# Fico com a versão mais recente de cada work_id e descarto linhas quebradas já na entrada.
win_work = Window.partitionBy("id").orderBy(F.col("_ingested_at").desc(), F.col("publication_date").asc())

stg_works = (
    bronze_works
    .filter(F.col("id").isNotNull() & (F.trim(F.col("id")) != ""))
    .withColumn("_rn", F.row_number().over(win_work))
    .filter(F.col("_rn") == 1)
    .select(
        F.trim(F.col("id")).alias("work_id"),
        F.when(F.trim(F.col("display_name")) != "", F.trim(F.col("display_name"))).alias("title"),
        F.col("publication_year").cast("int").alias("year"),
        F.to_date(F.col("publication_date"), "yyyy-MM-dd").alias("publication_date"),
        F.col("cited_by_count").cast("bigint").alias("citations"),
        F.col("open_access.is_oa").cast("boolean").alias("is_oa"),
        F.coalesce(F.trim(F.col("open_access.oa_status")), F.lit("desconhecido")).alias("oa_status"),
        F.trim(F.col("primary_topic.id")).alias("topic_id"),
        F.coalesce(
            F.when(F.trim(F.col("primary_topic.display_name")) != "", F.trim(F.col("primary_topic.display_name"))),
            F.lit("Não informado"),
        ).alias("topic_name"),
        F.coalesce(
            F.when(F.trim(F.col("primary_topic.domain.display_name")) != "", F.trim(F.col("primary_topic.domain.display_name"))),
            F.lit("Não informado"),
        ).alias("topic_domain"),
        F.size(F.coalesce(F.col("authorships"), F.array())).alias("authors_count"),
        F.col("_extract_date").alias("extract_date"),
        F.col("_run_id").alias("last_run_id"),
        F.current_timestamp().alias("updated_at"),
    )
    # Não aceito data nula, ano divergente da data nem citação negativa; citação desconhecida continua nula.
    .filter(
        F.col("year").isNotNull()
        & F.col("publication_date").isNotNull()
        & (F.year(F.col("publication_date")) == F.col("year"))
        & (F.col("citations").isNull() | (F.col("citations") >= 0))
    )
)

stg_works.createOrReplaceTempView("stg_silver_works")
works_in_count = bronze_works.count()
works_stg_count = stg_works.count()
works_guardrail = check_rejection_threshold("works", works_in_count, works_stg_count, max_rejection_ratio=0.20)
log.emit(
    "guardrail_works",
    "WARNING" if works_guardrail["records_rejected"] > 0 else "SUCCESS",
    f"Triagem de works: {works_stg_count}/{works_in_count} válidos ({works_guardrail['records_rejected']} descartados).",
    level="WARNING" if works_guardrail["records_rejected"] > 0 else "INFO",
    metrics=works_guardrail,
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{silver_schema}.works (
    work_id STRING NOT NULL,
    title STRING,
    year INT NOT NULL,
    publication_date DATE NOT NULL,
    citations BIGINT,
    is_oa BOOLEAN,
    oa_status STRING,
    topic_id STRING,
    topic_name STRING NOT NULL,
    topic_domain STRING NOT NULL,
    authors_count INT,
    extract_date DATE,
    last_run_id STRING,
    updated_at TIMESTAMP
) USING DELTA
COMMENT 'Trabalhos científicos do OpenAlex limpos, tipados e deduplicados por work_id.'
""")

# Só atualizo quando algum atributo de negócio realmente mudou, para saber se houve novidade na coleta.
works_merge = spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.works AS target
USING stg_silver_works AS source
ON target.work_id = source.work_id
WHEN MATCHED AND (
    target.title IS DISTINCT FROM source.title OR
    target.year IS DISTINCT FROM source.year OR
    target.publication_date IS DISTINCT FROM source.publication_date OR
    target.citations IS DISTINCT FROM source.citations OR
    target.is_oa IS DISTINCT FROM source.is_oa OR
    target.oa_status IS DISTINCT FROM source.oa_status OR
    target.topic_id IS DISTINCT FROM source.topic_id OR
    target.topic_name IS DISTINCT FROM source.topic_name OR
    target.topic_domain IS DISTINCT FROM source.topic_domain OR
    target.authors_count IS DISTINCT FROM source.authors_count
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
works_inserted, works_updated = _merge_counts(works_merge)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.2. `silver.institutions` e `silver.municipalities` — Entidades de referência com MERGE

# COMMAND ----------

bronze_institutions = read_bronze("institutions")
win_inst = Window.partitionBy("id").orderBy(F.col("_ingested_at").desc(), F.col("display_name").asc())

stg_institutions = (
    bronze_institutions
    .filter(F.col("id").isNotNull() & (F.upper(F.trim(F.col("country_code"))) == "BR"))
    .withColumn("_rn", F.row_number().over(win_inst))
    .filter(F.col("_rn") == 1)
    .select(
        F.trim(F.col("id")).alias("institution_id"),
        F.trim(F.col("display_name")).alias("institution_name"),
        F.upper(F.trim(F.col("country_code"))).alias("country_code"),
        F.when(F.trim(F.col("geo.city")) != "", F.trim(F.col("geo.city"))).alias("city_source"),
        F.when(F.trim(F.col("geo.region")) != "", F.trim(F.col("geo.region"))).alias("state_source"),
        F.col("_extract_date").alias("extract_date"),
        F.col("_run_id").alias("last_run_id"),
        F.current_timestamp().alias("updated_at"),
    )
)
stg_institutions.createOrReplaceTempView("stg_silver_institutions")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{silver_schema}.institutions (
    institution_id STRING NOT NULL,
    institution_name STRING,
    country_code STRING NOT NULL,
    city_source STRING,
    state_source STRING,
    extract_date DATE,
    last_run_id STRING,
    updated_at TIMESTAMP
) USING DELTA
COMMENT 'Instituições brasileiras cadastradas no OpenAlex com localização de origem.'
""")

spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.institutions AS target
USING stg_silver_institutions AS source
ON target.institution_id = source.institution_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# Desaninho a hierarquia oficial do IBGE (município -> UF -> macrorregião).
bronze_municipalities = read_bronze("municipalities")
win_mun = Window.partitionBy("id").orderBy(F.col("_ingested_at").desc())

stg_municipalities = (
    bronze_municipalities
    .filter(F.col("id").isNotNull())
    .withColumn("_rn", F.row_number().over(win_mun))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("id").cast("bigint").alias("municipality_id"),
        F.trim(F.col("nome")).alias("municipality_name"),
        F.upper(F.trim(F.col("`regiao-imediata`.`regiao-intermediaria`.UF.sigla"))).alias("state_code"),
        F.trim(F.col("`regiao-imediata`.`regiao-intermediaria`.UF.nome")).alias("state_name"),
        F.trim(F.col("`regiao-imediata`.`regiao-intermediaria`.UF.regiao.nome")).alias("region_name"),
        F.col("_extract_date").alias("extract_date"),
        F.col("_run_id").alias("last_run_id"),
        F.current_timestamp().alias("updated_at"),
    )
    .filter(
        F.col("municipality_name").isNotNull()
        & F.col("state_code").isNotNull()
        & F.col("region_name").isNotNull()
    )
)
stg_municipalities.createOrReplaceTempView("stg_silver_municipalities")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{silver_schema}.municipalities (
    municipality_id BIGINT NOT NULL,
    municipality_name STRING NOT NULL,
    state_code STRING NOT NULL,
    state_name STRING NOT NULL,
    region_name STRING NOT NULL,
    extract_date DATE,
    last_run_id STRING,
    updated_at TIMESTAMP
) USING DELTA
COMMENT 'Municípios oficiais do IBGE desaninhados com UF e macrorregião.'
""")

spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.municipalities AS target
USING stg_silver_municipalities AS source
ON target.municipality_id = source.municipality_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.3. `silver.work_affiliations` — Desaninhamento duplo (`authorships` → `institutions`) e cruzamento com IBGE

# COMMAND ----------

# Abro authorships -> institutions e agrupo por (work_id, institution_id) para não contar a mesma instituição duas vezes no mesmo trabalho.
stg_raw_affiliations = (
    bronze_works
    .filter(F.col("id").isNotNull())
    .withColumn("_rn", F.row_number().over(win_work))
    .filter(F.col("_rn") == 1)
    .select(
        F.trim(F.col("id")).alias("work_id"),
        F.explode(F.col("authorships")).alias("authorship"),
        F.col("_extract_date").alias("extract_date"),
        F.col("_run_id").alias("last_run_id"),
    )
    .select(
        "work_id",
        F.explode(F.col("authorship.institutions")).alias("inst"),
        "extract_date",
        "last_run_id",
    )
    .filter(
        (F.upper(F.trim(F.col("inst.country_code"))) == "BR")
        & F.col("inst.id").isNotNull()
        & (F.trim(F.col("inst.id")) != "")
    )
    .groupBy("work_id", F.trim(F.col("inst.id")).alias("institution_id"))
    .agg(
        F.min(F.trim(F.col("inst.display_name"))).alias("institution_name_raw"),
        F.max("extract_date").alias("extract_date"),
        F.max("last_run_id").alias("last_run_id"),
    )
)
stg_raw_affiliations.createOrReplaceTempView("stg_raw_affiliations")

# Cruzo cidade e UF juntas para evitar homônimos e traduzo Federal District para Distrito Federal.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW stg_silver_work_affiliations AS
SELECT
    w.work_id,
    w.year,
    a.institution_id,
    coalesce(i.institution_name, a.institution_name_raw) AS institution_name,
    i.city_source,
    i.state_source,
    m.municipality_id,
    m.municipality_name,
    m.state_code,
    m.state_name,
    m.region_name,
    CASE
        WHEN i.institution_id IS NULL THEN 'instituicao_nao_retornada'
        WHEN m.municipality_id IS NOT NULL AND lower(trim(i.state_source)) = 'federal district'
            THEN 'correspondencia_uf_traduzida'
        WHEN m.municipality_id IS NOT NULL THEN 'correspondencia_exata'
        WHEN nullif(trim(i.city_source), '') IS NULL OR nullif(trim(i.state_source), '') IS NULL
            THEN 'localizacao_incompleta'
        ELSE 'sem_correspondencia'
    END AS geo_status,
    a.extract_date,
    a.last_run_id,
    current_timestamp() AS updated_at
FROM stg_raw_affiliations a
INNER JOIN {catalog}.{silver_schema}.works w
    ON w.work_id = a.work_id
LEFT JOIN {catalog}.{silver_schema}.institutions i
    ON i.institution_id = a.institution_id
LEFT JOIN {catalog}.{silver_schema}.municipalities m
    ON trim(i.city_source) COLLATE UNICODE_CI_AI = trim(m.municipality_name) COLLATE UNICODE_CI_AI
   AND (
        CASE
            WHEN lower(trim(i.state_source)) = 'federal district' THEN 'Distrito Federal'
            ELSE trim(i.state_source)
        END
   ) COLLATE UNICODE_CI_AI IN (
        m.state_code COLLATE UNICODE_CI_AI,
        m.state_name COLLATE UNICODE_CI_AI
   )
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{silver_schema}.work_affiliations (
    work_id STRING NOT NULL,
    year INT NOT NULL,
    institution_id STRING NOT NULL,
    institution_name STRING,
    city_source STRING,
    state_source STRING,
    municipality_id BIGINT,
    municipality_name STRING,
    state_code STRING,
    state_name STRING,
    region_name STRING,
    geo_status STRING NOT NULL,
    extract_date DATE,
    last_run_id STRING,
    updated_at TIMESTAMP
) USING DELTA
COMMENT 'Relacionamento único (work_id, institution_id) com enriquecimento geográfico oficial do IBGE.'
""")

aff_merge = spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.work_affiliations AS target
USING stg_silver_work_affiliations AS source
ON target.work_id = source.work_id AND target.institution_id = source.institution_id
WHEN MATCHED AND (
    target.institution_name IS DISTINCT FROM source.institution_name OR
    target.municipality_id IS DISTINCT FROM source.municipality_id OR
    target.state_code IS DISTINCT FROM source.state_code OR
    target.geo_status IS DISTINCT FROM source.geo_status
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
aff_inserted, aff_updated = _merge_counts(aff_merge)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.4. `silver.annual_coverage` — Cobertura nacional oficial informada pela API (`meta.count`)

# COMMAND ----------

bronze_cov = read_bronze("coverage_manifest")
win_cov = Window.partitionBy("year").orderBy(F.col("_ingested_at").desc())

stg_coverage = (
    bronze_cov
    .filter(F.col("year").isNotNull())
    .withColumn("_rn", F.row_number().over(win_cov))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("year").cast("int").alias("year"),
        F.col("available").cast("bigint").alias("source_available_works"),
        F.col("fetched").cast("bigint").alias("last_fetched_works"),
        F.col("complete").cast("boolean").alias("is_complete"),
        F.col("selection").alias("selection_rule"),
        F.col("expanded_authorships").cast("int").alias("expanded_authorships"),
        F.col("_extract_date").alias("extract_date"),
        F.col("_run_id").alias("last_run_id"),
        F.current_timestamp().alias("updated_at"),
    )
    .filter(F.col("source_available_works") >= F.col("last_fetched_works"))
)
stg_coverage.createOrReplaceTempView("stg_silver_annual_coverage")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{silver_schema}.annual_coverage (
    year INT NOT NULL,
    source_available_works BIGINT NOT NULL,
    last_fetched_works BIGINT NOT NULL,
    is_complete BOOLEAN NOT NULL,
    selection_rule STRING,
    expanded_authorships INT,
    extract_date DATE,
    last_run_id STRING,
    updated_at TIMESTAMP
) USING DELTA
COMMENT 'Contagem nacional anual do OpenAlex (meta.count) para separar total indexado do recorte coletado.'
""")

cov_merge = spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.annual_coverage AS target
USING stg_silver_annual_coverage AS source
ON target.year = source.year
WHEN MATCHED AND (
    target.source_available_works IS DISTINCT FROM source.source_available_works OR
    target.last_fetched_works IS DISTINCT FROM source.last_fetched_works OR
    target.is_complete IS DISTINCT FROM source.is_complete
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
cov_inserted, cov_updated = _merge_counts(cov_merge)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.5. Verificações Automatizadas de Qualidade na Camada Silver

# COMMAND ----------

checks = {
    "works_unique_key": spark.sql(f"""
        SELECT count(*) - count(DISTINCT work_id) AS err FROM {catalog}.{silver_schema}.works
    """).first()["err"],
    "institutions_unique_key": spark.sql(f"""
        SELECT count(*) - count(DISTINCT institution_id) AS err FROM {catalog}.{silver_schema}.institutions
    """).first()["err"],
    "municipalities_unique_key": spark.sql(f"""
        SELECT count(*) - count(DISTINCT municipality_id) AS err FROM {catalog}.{silver_schema}.municipalities
    """).first()["err"],
    "affiliations_unique_key": spark.sql(f"""
        SELECT count(*) - count(DISTINCT struct(work_id, institution_id)) AS err
        FROM {catalog}.{silver_schema}.work_affiliations
    """).first()["err"],
    "works_without_br_affiliation": spark.sql(f"""
        SELECT count(*) AS err
        FROM {catalog}.{silver_schema}.works w
        LEFT ANTI JOIN {catalog}.{silver_schema}.work_affiliations a ON w.work_id = a.work_id
    """).first()["err"],
    "invalid_work_dates_or_citations": spark.sql(f"""
        SELECT count(*) AS err
        FROM {catalog}.{silver_schema}.works
        WHERE publication_date IS NULL OR year(publication_date) <> year OR citations < 0
    """).first()["err"],
    "annual_coverage_unique_year": spark.sql(f"""
        SELECT count(*) - count(DISTINCT year) AS err FROM {catalog}.{silver_schema}.annual_coverage
    """).first()["err"],
}

silver_counts = {
    table: spark.table(f"{catalog}.{silver_schema}.{table}").count()
    for table in ("works", "institutions", "municipalities", "work_affiliations", "annual_coverage")
}

failed = {name: val for name, val in checks.items() if val != 0}

# Guardrail de conciliação geográfica IBGE: alerto acima de 10% sem município e bloqueio acima de 50%.
geo_stats = spark.sql(f"""
    SELECT
        count(*) AS total_aff,
        count_if(municipality_id IS NULL) AS unmatched_aff
    FROM {catalog}.{silver_schema}.work_affiliations
""").first()
geo_unmatched_ratio = (geo_stats["unmatched_aff"] / geo_stats["total_aff"]) if geo_stats["total_aff"] else 1.0
if geo_unmatched_ratio > 0.50:
    failed["geo_unmatched_ratio_gt_50pct"] = round(geo_unmatched_ratio, 4)
elif geo_unmatched_ratio > 0.10:
    log.emit(
        "guardrail_ibge_geo",
        "WARNING",
        f"Taxa de vínculos sem município IBGE elevada ({geo_unmatched_ratio:.1%}).",
        level="WARNING",
        metrics={"unmatched_aff": geo_stats["unmatched_aff"], "total_aff": geo_stats["total_aff"]},
    )

result_payload = {
    "status": "passed" if not failed else "failed",
    "counts": silver_counts,
    "checks": checks,
    "works_guardrail": works_guardrail,
    "geo_unmatched_ratio": round(geo_unmatched_ratio, 4),
}
print(json.dumps(result_payload, ensure_ascii=False, indent=2))

if failed:
    elapsed_ms = int((time.monotonic() - silver_started) * 1000)
    record_step_log(
        spark,
        catalog,
        gold_schema,
        run_id=run_id or "manual",
        stage="silver",
        step_name="quality_guardrails",
        status="FAILED",
        records_in=works_in_count,
        records_out=works_stg_count,
        records_rejected=works_guardrail["records_rejected"],
        duration_ms=elapsed_ms,
        error_type="DataQualityGuardrailError",
        message=f"Auditoria da Silver bloqueou a atualização da Gold: {failed}",
    )
    raise DataQualityGuardrailError(f"Auditoria da camada Silver reprovada: {failed}")

record_step_log(
    spark,
    catalog,
    gold_schema,
    run_id=run_id or "manual",
    stage="silver",
    step_name="merge_and_quality",
    status="SUCCESS",
    records_in=works_in_count,
    records_out=silver_counts["works"],
    records_rejected=works_guardrail["records_rejected"],
    duration_ms=int((time.monotonic() - silver_started) * 1000),
    message=(
        f"Silver aprovada: works={silver_counts['works']} (+{works_inserted}/~{works_updated}), "
        f"affiliations={silver_counts['work_affiliations']}, geo_unmatched={geo_unmatched_ratio:.1%}."
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.6. Log de Execuções e Decisão Automática de Atualização da Gold
# MAGIC
# MAGIC Aqui eu registro cada execução em `gold_pipeline_execution_log` (com a data da execução e a data de publicação mais recente encontrada) e publico `has_changes` via `taskValues`. Se não houver dados novos nem alterações, o Workflow pula a reconstrução da Gold sem perder nenhum dado anterior e deixa o motivo claro no log e no Dashboard.

# COMMAND ----------

latest_dates = spark.sql(f"""
    SELECT
        max(publication_date) AS latest_publication_date,
        max(extract_date) AS latest_extract_date
    FROM {catalog}.{silver_schema}.works
""").first()

gold_exists = spark.catalog.tableExists(f"{catalog}.{gold_schema}.fct_producao_cientifica")
aff_changed = aff_inserted + aff_updated
cov_changed = cov_inserted + cov_updated
data_changed = (works_inserted + works_updated + aff_changed + cov_changed) > 0
should_update_gold = data_changed or (not gold_exists) or force_gold

if data_changed:
    exec_status = "UPDATED"
    exec_message = (
        f"Novos dados encontrados: {works_inserted} trabalho(s) inserido(s), {works_updated} atualizado(s), "
        f"{aff_changed} vínculo(s) alterado(s) e {cov_changed} cobertura(s) anual(is). Gold atualizada."
    )
elif not gold_exists or force_gold:
    exec_status = "UPDATED"
    exec_message = "Reprocessamento da camada Gold solicitado (primeira carga ou force_gold=true); dados anteriores preservados."
else:
    exec_status = "NO_CHANGES"
    exec_message = "Pipeline buscou os dados nas APIs e não encontrou atualizações; camada Gold preservada sem reprocessamento."

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{gold_schema}.gold_pipeline_execution_log (
    run_id STRING NOT NULL,
    executed_at_utc TIMESTAMP NOT NULL,
    extract_date DATE,
    latest_publication_date DATE,
    status STRING NOT NULL,
    new_works_inserted BIGINT NOT NULL,
    works_updated BIGINT NOT NULL,
    affiliations_changed BIGINT NOT NULL,
    coverage_changed BIGINT NOT NULL,
    total_silver_works BIGINT NOT NULL,
    gold_refreshed BOOLEAN NOT NULL,
    message STRING NOT NULL
) USING DELTA
COMMENT 'Log de execuções da pipeline automatizada, registrando quando os dados foram verificados, a data de publicação mais recente e se houve atualizações na camada Gold.'
""")

log_row = spark.createDataFrame(
    [(
        run_id or "manual",
        latest_dates["latest_extract_date"],
        latest_dates["latest_publication_date"],
        exec_status,
        int(works_inserted),
        int(works_updated),
        int(aff_changed),
        int(cov_changed),
        int(silver_counts["works"]),
        bool(should_update_gold),
        exec_message,
    )],
    schema=(
        "run_id STRING, extract_date DATE, latest_publication_date DATE, status STRING, "
        "new_works_inserted BIGINT, works_updated BIGINT, affiliations_changed BIGINT, "
        "coverage_changed BIGINT, total_silver_works BIGINT, gold_refreshed BOOLEAN, message STRING"
    ),
).select(
    "run_id",
    F.current_timestamp().alias("executed_at_utc"),
    "extract_date",
    "latest_publication_date",
    "status",
    "new_works_inserted",
    "works_updated",
    "affiliations_changed",
    "coverage_changed",
    "total_silver_works",
    "gold_refreshed",
    "message",
)
log_row.write.format("delta").mode("append").saveAsTable(f"{catalog}.{gold_schema}.gold_pipeline_execution_log")

# Publico has_changes para a condition_task do Workflow decidir se dispara Gold + Governança.
dbutils.jobs.taskValues.set(key="has_changes", value="true" if should_update_gold else "false")
dbutils.jobs.taskValues.set(key="execution_status", value=exec_status)

result_payload["execution_log"] = {
    "status": exec_status,
    "gold_refreshed": should_update_gold,
    "new_works_inserted": works_inserted,
    "works_updated": works_updated,
    "affiliations_changed": aff_changed,
    "coverage_changed": cov_changed,
    "latest_publication_date": str(latest_dates["latest_publication_date"]),
    "message": exec_message,
}
print(json.dumps(result_payload["execution_log"], ensure_ascii=False, indent=2))
dbutils.notebook.exit(json.dumps(result_payload, ensure_ascii=False))
