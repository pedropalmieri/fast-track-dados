# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Camada Bronze (JSONs Brutos para Tabelas Delta Gerenciadas)
# MAGIC
# MAGIC **Pedro Palmieri.** Aqui eu leio os JSONs do Volume **Landing** com **PySpark** e salvo como **tabelas Delta gerenciadas** em `ft_bronze`:
# MAGIC - Mantenho a estrutura original intacta (listas e structs aninhados), sem aplicar regra de negócio nesta etapa.
# MAGIC - Acrescento quatro colunas técnicas de auditoria para saber quando e de onde cada linha veio:
# MAGIC   - `_ingested_at`: horário UTC da carga na Bronze
# MAGIC   - `_source_file`: caminho do JSON no Volume (`_metadata.file_path`)
# MAGIC   - `_extract_date`: data da partição extraída (`DATE`)
# MAGIC   - `_run_id`: identificador da execução

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo Unity Catalog")
dbutils.widgets.text("raw_schema", "ft_raw", "Esquema Landing/Raw")
dbutils.widgets.text("bronze_schema", "ft_bronze", "Esquema Bronze")
dbutils.widgets.text("gold_schema", "ft_gold", "Esquema Gold (onde gravo os logs por etapa)")
dbutils.widgets.text("extract_date", "", "Data de extração YYYY-MM-DD (vazio = task anterior ou hoje UTC)")
dbutils.widgets.text("run_id", "", "ID da execução (vazio = task anterior ou todos os arquivos do dia)")
dbutils.widgets.dropdown("load_mode", "append", ["append", "overwrite"], "Modo de escrita na Bronze")

# COMMAND ----------

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Importo minhas funções auxiliares de src/ para validar nomes e ler widgets/taskValues.
candidates = [Path.cwd(), *Path.cwd().parents]
repo_root = next((p for p in candidates if (p / "src" / "databricks_utils.py").exists()), None)
if repo_root is None:
    raise FileNotFoundError("Não foi possível localizar src/databricks_utils.py no Workspace.")
if str(repo_root) not in sys.path:
    sys.path.insert(0, str(repo_root))

from src.databricks_utils import (
    build_partition_subpath,
    parse_extract_date,
    resolve_task_param,
    validate_identifier,
)
from src.pipeline_logging import DataQualityGuardrailError, PipelineLogger, record_step_log

catalog = validate_identifier(dbutils.widgets.get("catalog"), "catálogo")
raw_schema = validate_identifier(dbutils.widgets.get("raw_schema"), "esquema Landing/Raw")
bronze_schema = validate_identifier(dbutils.widgets.get("bronze_schema"), "esquema Bronze")
gold_schema = validate_identifier(dbutils.widgets.get("gold_schema"), "esquema Gold")
load_mode = dbutils.widgets.get("load_mode").strip()
if load_mode not in {"append", "overwrite"}:
    raise ValueError(f"load_mode inválido: {load_mode!r}. Use 'append' ou 'overwrite'.")

extract_date_str = resolve_task_param(
    dbutils,
    "extract_date",
    "ingestao_apis_landing",
    "extract_date",
    datetime.now(timezone.utc).date().isoformat(),
)
run_id = resolve_task_param(
    dbutils,
    "run_id",
    "ingestao_apis_landing",
    "run_id",
    "manual",
)
extract_dt = parse_extract_date(extract_date_str)
partition_suffix = build_partition_subpath(extract_dt)

landing_root = f"/Volumes/{catalog}/{raw_schema}/landing"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{bronze_schema}")

print(
    f"Bronze | catalog={catalog} | schema={bronze_schema} | "
    f"extract_date={extract_dt.isoformat()} | run_id={run_id} | mode={load_mode}"
)

# COMMAND ----------

# Defino os schemas explicitamente para manter o JSON fiel sem depender de inferência automática.
WORKS_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("display_name", StringType(), True),
    StructField("publication_year", IntegerType(), True),
    StructField("publication_date", StringType(), True),
    StructField("cited_by_count", LongType(), True),
    StructField("open_access", StructType([
        StructField("is_oa", BooleanType(), True),
        StructField("oa_status", StringType(), True),
        StructField("oa_url", StringType(), True),
        StructField("any_repository_has_fulltext", BooleanType(), True),
    ]), True),
    StructField("primary_topic", StructType([
        StructField("id", StringType(), True),
        StructField("display_name", StringType(), True),
        StructField("score", StringType(), True),
        StructField("subfield", StructType([
            StructField("id", StringType(), True),
            StructField("display_name", StringType(), True),
        ]), True),
        StructField("field", StructType([
            StructField("id", StringType(), True),
            StructField("display_name", StringType(), True),
        ]), True),
        StructField("domain", StructType([
            StructField("id", StringType(), True),
            StructField("display_name", StringType(), True),
        ]), True),
    ]), True),
    StructField("authorships", ArrayType(StructType([
        StructField("author_position", StringType(), True),
        StructField("author", StructType([
            StructField("id", StringType(), True),
            StructField("display_name", StringType(), True),
        ]), True),
        StructField("institutions", ArrayType(StructType([
            StructField("id", StringType(), True),
            StructField("display_name", StringType(), True),
            StructField("country_code", StringType(), True),
            StructField("type", StringType(), True),
        ])), True),
        StructField("countries", ArrayType(StringType()), True),
    ])), True),
])

INSTITUTIONS_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("display_name", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("geo", StructType([
        StructField("city", StringType(), True),
        StructField("geonames_city_id", StringType(), True),
        StructField("region", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("country", StringType(), True),
        StructField("latitude", StringType(), True),
        StructField("longitude", StringType(), True),
    ]), True),
])

MUNICIPALITIES_SCHEMA = StructType([
    StructField("id", LongType(), True),
    StructField("nome", StringType(), True),
    StructField("microrregiao", StructType([
        StructField("id", LongType(), True),
        StructField("nome", StringType(), True),
    ]), True),
    StructField("regiao-imediata", StructType([
        StructField("id", LongType(), True),
        StructField("nome", StringType(), True),
        StructField("regiao-intermediaria", StructType([
            StructField("id", LongType(), True),
            StructField("nome", StringType(), True),
            StructField("UF", StructType([
                StructField("id", LongType(), True),
                StructField("sigla", StringType(), True),
                StructField("nome", StringType(), True),
                StructField("regiao", StructType([
                    StructField("id", LongType(), True),
                    StructField("sigla", StringType(), True),
                    StructField("nome", StringType(), True),
                ]), True),
            ]), True),
        ]), True),
    ]), True),
])

COVERAGE_SCHEMA = StructType([
    StructField("run_id", StringType(), True),
    StructField("extract_date", StringType(), True),
    StructField("collected_at_utc", StringType(), True),
    StructField("start_year", IntegerType(), True),
    StructField("end_year", IntegerType(), True),
    StructField("selection", StringType(), True),
    StructField("expanded_authorships", IntegerType(), True),
    StructField("requested_institutions", IntegerType(), True),
    StructField("returned_institutions", IntegerType(), True),
    StructField("year", IntegerType(), True),
    StructField("available", LongType(), True),
    StructField("fetched", LongType(), True),
    StructField("complete", BooleanType(), True),
])

ENTITY_SCHEMAS = {
    "works": WORKS_SCHEMA,
    "institutions": INSTITUTIONS_SCHEMA,
    "municipalities": MUNICIPALITIES_SCHEMA,
    "coverage_manifest": COVERAGE_SCHEMA,
}

# COMMAND ----------

# Carrego cada entidade do Volume para a respectiva tabela Delta na Bronze conferindo o volume mínimo.
bronze_counts = {}
log = PipelineLogger("bronze", run_id)
MIN_EXPECTED_ROWS = {"works": 1, "institutions": 1, "municipalities": 5500, "coverage_manifest": 1}

for entity, schema in ENTITY_SCHEMAS.items():
    started = time.monotonic()
    if run_id != "manual":
        source_path = f"{landing_root}/{entity}/{partition_suffix}/{entity}_{run_id}.json"
    else:
        source_path = f"{landing_root}/{entity}/{partition_suffix}/*.json"

    try:
        with log.step(f"load_bronze_{entity}", f"Lendo {source_path} para a camada Bronze.") as m:
            raw_df = (
                spark.read
                .option("multiLine", "true")
                .schema(schema)
                .json(source_path)
            )
            loaded_rows = raw_df.count()
            min_rows = MIN_EXPECTED_ROWS[entity]
            if loaded_rows < min_rows:
                raise DataQualityGuardrailError(
                    f"Arquivo da entidade {entity} abaixo do mínimo esperado ({loaded_rows} < {min_rows})."
                )

            # Uso _metadata.file_path (padrão do Unity Catalog) para registrar o arquivo exato de origem.
            bronze_df = raw_df.select(
                "*",
                F.current_timestamp().alias("_ingested_at"),
                F.col("_metadata.file_path").alias("_source_file"),
                F.lit(extract_dt.isoformat()).cast("date").alias("_extract_date"),
                F.lit(run_id).alias("_run_id"),
            )

            target_table = f"{catalog}.{bronze_schema}.{entity}"
            writer = bronze_df.write.format("delta").mode(load_mode)
            if load_mode == "overwrite":
                writer = writer.option("overwriteSchema", "true")
            writer.saveAsTable(target_table)

            total_rows = spark.table(target_table).count()
            bronze_counts[entity] = {"loaded_rows": loaded_rows, "total_rows": total_rows}
            m["loaded_rows"] = loaded_rows
            m["total_rows"] = total_rows

        elapsed_ms = int((time.monotonic() - started) * 1000)
        record_step_log(
            spark,
            catalog,
            gold_schema,
            run_id=run_id,
            stage="bronze",
            step_name=f"load_{entity}",
            status="SUCCESS",
            records_in=loaded_rows,
            records_out=loaded_rows,
            records_rejected=0,
            duration_ms=elapsed_ms,
            message=f"{target_table}: +{loaded_rows} registros gravados (total acumulado: {total_rows}).",
        )
    except Exception as exc:
        elapsed_ms = int((time.monotonic() - started) * 1000)
        record_step_log(
            spark,
            catalog,
            gold_schema,
            run_id=run_id,
            stage="bronze",
            step_name=f"load_{entity}",
            status="FAILED",
            duration_ms=elapsed_ms,
            error_type=type(exc).__name__,
            message=f"Falha ao carregar {entity} da Landing para Bronze: {exc}",
        )
        raise

# COMMAND ----------

# Repasso run_id e extract_date para a etapa Silver saber qual lote processar.
dbutils.jobs.taskValues.set(key="run_id", value=run_id)
dbutils.jobs.taskValues.set(key="extract_date", value=extract_dt.isoformat())

dbutils.notebook.exit(
    json.dumps(
        {
            "status": "ok",
            "run_id": run_id,
            "extract_date": extract_dt.isoformat(),
            "tables": bronze_counts,
        },
        ensure_ascii=False,
    )
)
