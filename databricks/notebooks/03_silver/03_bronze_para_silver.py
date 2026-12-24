# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Camada Silver (Limpeza, Tipagem, Desaninhamento, Qualidade e Upsert Idempotente)
# MAGIC
# MAGIC Este notebook transforma os dados brutos da camada **Bronze** em entidades relacionais limpas e padronizadas (`snake_case`) na camada **Silver**:
# MAGIC - **Tipagem e limpeza**: datas (`DATE`), contagens (`BIGINT`), acesso aberto (`BOOLEAN`), normalização de textos e descarte de registros sem chave ou com inconsistências críticas.
# MAGIC - **Desaninhamento**: abertura de arrays e objetos JSON complexos (`authorships`, `institutions`, `primary_topic`, `regiao-imediata`) com PySpark e Spark SQL.
# MAGIC - **Idempotência e Upsert (`MERGE INTO`)**: reexecuções atualizam registros modificados e inserem apenas novos, sem gerar duplicidades.
# MAGIC - **Qualidade automatizada**: validação de chaves únicas, nulos obrigatórios, datas, citações e integridade referencial antes de concluir a etapa.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo Unity Catalog")
dbutils.widgets.text("bronze_schema", "ft_bronze", "Esquema Bronze")
dbutils.widgets.text("silver_schema", "ft_silver", "Esquema Silver")
dbutils.widgets.text("run_id", "", "ID da execução (vazio = task anterior ou todos os registros da Bronze)")

# COMMAND ----------

import json
import sys
from pathlib import Path
from pyspark.sql import Window, functions as F

# Reaproveita utilitários compartilhados de validação e resolução de parâmetros em src/.
candidates = [Path.cwd(), *Path.cwd().parents]
repo_root = next((p for p in candidates if (p / "src" / "databricks_utils.py").exists()), None)
if repo_root is None:
    raise FileNotFoundError("Não foi possível localizar src/databricks_utils.py no Workspace.")
if str(repo_root) not in sys.path:
    sys.path.insert(0, str(repo_root))

from src.databricks_utils import resolve_task_param, validate_identifier

catalog = validate_identifier(dbutils.widgets.get("catalog"), "catálogo")
bronze_schema = validate_identifier(dbutils.widgets.get("bronze_schema"), "esquema Bronze")
silver_schema = validate_identifier(dbutils.widgets.get("silver_schema"), "esquema Silver")
run_id = resolve_task_param(dbutils, "run_id", "landing_para_bronze", "run_id", "")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{silver_schema}")
print(f"Silver | bronze={catalog}.{bronze_schema} -> silver={catalog}.{silver_schema} | run_id={run_id or 'ALL'}")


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

# Mantém a ingestão mais recente por work_id e filtra inconsistências críticas de origem.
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
    # Filtra inconsistências da origem: data inválida, divergência com o ano ou citações negativas.
    .filter(
        F.col("year").isNotNull()
        & F.col("publication_date").isNotNull()
        & (F.year(F.col("publication_date")) == F.col("year"))
        & (F.col("citations").isNull() | (F.col("citations") >= 0))
    )
)

stg_works.createOrReplaceTempView("stg_silver_works")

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

spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.works AS target
USING stg_silver_works AS source
ON target.work_id = source.work_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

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

# Municípios do IBGE com desaninhamento da hierarquia (município -> UF -> região).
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

# Desaninha authorships e institutions em PySpark e remove duplicatas do mesmo par (work_id, institution_id).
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

# Cruza trabalho + instituição brasileira + IBGE comparando cidade e UF juntos (evita homônimos).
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

spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.work_affiliations AS target
USING stg_silver_work_affiliations AS source
ON target.work_id = source.work_id AND target.institution_id = source.institution_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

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

spark.sql(f"""
MERGE INTO {catalog}.{silver_schema}.annual_coverage AS target
USING stg_silver_annual_coverage AS source
ON target.year = source.year
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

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
result_payload = {"status": "passed" if not failed else "failed", "counts": silver_counts, "checks": checks}
print(json.dumps(result_payload, ensure_ascii=False, indent=2))

if failed:
    raise RuntimeError(f"Auditoria da camada Silver reprovada: {failed}")

dbutils.notebook.exit(json.dumps(result_payload, ensure_ascii=False))
