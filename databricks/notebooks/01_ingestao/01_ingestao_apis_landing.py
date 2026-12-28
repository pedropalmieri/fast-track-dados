# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingestão das APIs para a Landing (Volume no Unity Catalog)
# MAGIC
# MAGIC **Pedro Palmieri.** Neste notebook eu consulto as duas APIs públicas em **HTTPS (porta 443)** reaproveitando o cliente HTTP e as regras de coleta que já havia construído em `src/`:
# MAGIC - **OpenAlex (`/works`, `/works/{id}`, `/institutions`)**: trabalhos ligados a instituições brasileiras, autores/instituições aninhados e contagem oficial do filtro (`meta.count`).
# MAGIC - **IBGE Localidades (`/localidades/municipios`)**: municípios, estados (UFs) e regiões oficiais.
# MAGIC
# MAGIC Guardo os JSONs brutos no Volume organizados por **entidade e data de extração (`year=YYYY/month=MM/day=DD`)** para conseguir rastrear e reprocessar cada coleta sem depender de novas chamadas.

# COMMAND ----------

# Deixo os parâmetros em widgets para rodar manualmente ou receber valores do Workflow.
dbutils.widgets.text("catalog", "workspace", "Catálogo Unity Catalog")
dbutils.widgets.text("raw_schema", "ft_raw", "Esquema Landing/Raw")
dbutils.widgets.text("gold_schema", "ft_gold", "Esquema Gold (onde gravo os logs por etapa)")
dbutils.widgets.text("start_year", "2023", "Ano inicial")
dbutils.widgets.text("end_year", "2025", "Ano final")
dbutils.widgets.text("max_pages", "1", "Máximo de páginas por ano")
dbutils.widgets.text("per_page", "100", "Registros por página (1 a 100)")
dbutils.widgets.text("interval", "1.0", "Intervalo mínimo entre chamadas (s)")
dbutils.widgets.text("extract_date", "", "Data de extração YYYY-MM-DD (vazio = hoje UTC)")
dbutils.widgets.text("secret_scope", "", "Escopo Databricks Secrets opcional (OpenAlex)")
dbutils.widgets.text("secret_key", "", "Nome da chave no Secrets opcional (OpenAlex)")

# COMMAND ----------

import json
import sys
import time
from pathlib import Path
from uuid import uuid4

# Acho a raiz do projeto no Workspace para importar meus módulos de src/ sem duplicar código.
candidates = [Path.cwd(), *Path.cwd().parents]
repo_root = next((p for p in candidates if (p / "src" / "medalhao_ingest.py").exists()), None)
if repo_root is None:
    raise FileNotFoundError(
        "Não foi possível localizar src/medalhao_ingest.py a partir de "
        f"{Path.cwd()}. Importe o diretório completo do projeto no Workspace."
    )
if str(repo_root) not in sys.path:
    sys.path.insert(0, str(repo_root))

from src.config import Config
from src.databricks_utils import parse_extract_date, resolve_optional_api_key, validate_identifier
from src.medalhao_ingest import collect_to_landing
from src.pipeline_logging import PipelineLogger, record_step_log

# COMMAND ----------

catalog = validate_identifier(dbutils.widgets.get("catalog"), "catálogo")
raw_schema = validate_identifier(dbutils.widgets.get("raw_schema"), "esquema Landing/Raw")
gold_schema = validate_identifier(dbutils.widgets.get("gold_schema"), "esquema Gold")
start_year = int(dbutils.widgets.get("start_year"))
end_year = int(dbutils.widgets.get("end_year"))
max_pages = int(dbutils.widgets.get("max_pages"))
per_page = int(dbutils.widgets.get("per_page"))
interval = float(dbutils.widgets.get("interval"))
extract_date = parse_extract_date(dbutils.widgets.get("extract_date"))
api_key = resolve_optional_api_key(
    dbutils,
    dbutils.widgets.get("secret_scope"),
    dbutils.widgets.get("secret_key"),
)
run_id = uuid4().hex[:12]
landing_root = Path(f"/Volumes/{catalog}/{raw_schema}/landing")
log = PipelineLogger("ingestao", run_id)

# Garanto esquema e Volume caso eu rode este notebook sozinho fora do Workflow.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{raw_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{raw_schema}.landing")

config = Config(
    start_year=start_year,
    end_year=end_year,
    max_pages=max_pages,
    per_page=per_page,
    interval=interval,
)

log.emit(
    "config_ingestao",
    "INFO",
    f"Iniciando extração para {start_year}-{end_year} na partição {extract_date.isoformat()}.",
    metrics={"per_page": per_page, "max_pages": max_pages, "api_key_configurada": bool(api_key)},
)

# COMMAND ----------

# Testo HTTPS (porta 443), faço a coleta paginada conferindo o formato das APIs e gravo os JSONs no Volume.
started = time.monotonic()
try:
    summary = collect_to_landing(
        config=config,
        landing_root=landing_root,
        extract_date=extract_date,
        run_id=run_id,
        api_key=api_key,
    )
    elapsed_ms = int((time.monotonic() - started) * 1000)
    record_step_log(
        spark,
        catalog,
        gold_schema,
        run_id=run_id,
        stage="ingestao",
        step_name="collect_to_landing",
        status="SUCCESS",
        records_out=sum(summary["counts"].values()),
        duration_ms=elapsed_ms,
        message=(
            f"Extração concluída: works={summary['counts']['works']}, "
            f"institutions={summary['counts']['institutions']}, "
            f"municipalities={summary['counts']['municipalities']}, "
            f"expanded_authorships={summary['expanded_authorships']}."
        ),
    )
except Exception as exc:
    elapsed_ms = int((time.monotonic() - started) * 1000)
    record_step_log(
        spark,
        catalog,
        gold_schema,
        run_id=run_id,
        stage="ingestao",
        step_name="collect_to_landing",
        status="FAILED",
        duration_ms=elapsed_ms,
        error_type=type(exc).__name__,
        message=f"Falha na extração das APIs ou na gravação da Landing: {exc}",
    )
    raise

print(json.dumps(summary, ensure_ascii=False, indent=2))

# COMMAND ----------

# Passo run_id e extract_date via taskValues para a tarefa Bronze ler exatamente esta extração.
dbutils.jobs.taskValues.set(key="run_id", value=run_id)
dbutils.jobs.taskValues.set(key="extract_date", value=extract_date.isoformat())
dbutils.jobs.taskValues.set(key="landing_root", value=str(landing_root))

dbutils.notebook.exit(
    json.dumps(
        {
            "status": "ok",
            "run_id": run_id,
            "extract_date": extract_date.isoformat(),
            "counts": summary["counts"],
        },
        ensure_ascii=False,
    )
)
