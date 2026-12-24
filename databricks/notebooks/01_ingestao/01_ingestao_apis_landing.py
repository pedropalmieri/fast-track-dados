# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingestão de Dados via API REST para Landing (Unity Catalog Volume)
# MAGIC
# MAGIC Este notebook executa a extração resiliente das APIs públicas via **HTTPS (porta 443)**:
# MAGIC - **OpenAlex (`/works`, `/works/{id}`, `/institutions`)**: trabalhos científicos com afiliação brasileira, autores/instituições aninhados e contagem nacional oficial (`meta.count`).
# MAGIC - **IBGE Localidades (`/localidades/municipios`)**: hierarquia oficial de municípios, estados (UFs) e regiões.
# MAGIC
# MAGIC Os arquivos JSON brutos são salvos no Volume do Unity Catalog particionados por **entidade e data de extração (`year=YYYY/month=MM/day=DD`)** para rastreabilidade completa.

# COMMAND ----------

# Widgets para execução parametrizada (manual ou via Databricks Workflow).
dbutils.widgets.text("catalog", "workspace", "Catálogo Unity Catalog")
dbutils.widgets.text("raw_schema", "ft_raw", "Esquema Landing/Raw")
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
from pathlib import Path
from uuid import uuid4

# Resolve a raiz do projeto no Databricks Workspace/Repos para reaproveitar módulos de src/.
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

# COMMAND ----------

catalog = validate_identifier(dbutils.widgets.get("catalog"), "catálogo")
raw_schema = validate_identifier(dbutils.widgets.get("raw_schema"), "esquema Landing/Raw")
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

# Garante que o esquema e o volume Landing existam mesmo em execuções isoladas.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{raw_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{raw_schema}.landing")

config = Config(
    start_year=start_year,
    end_year=end_year,
    max_pages=max_pages,
    per_page=per_page,
    interval=interval,
)

print(
    f"Iniciando ingestão | run_id={run_id} | extract_date={extract_date.isoformat()} | "
    f"período={start_year}-{end_year} | landing={landing_root} | api_key_configurada={bool(api_key)}"
)

# COMMAND ----------

# Executa validação HTTPS (porta 443), extração paginada/resiliente e gravação particionada no Volume.
summary = collect_to_landing(
    config=config,
    landing_root=landing_root,
    extract_date=extract_date,
    run_id=run_id,
    api_key=api_key,
)

print(json.dumps(summary, ensure_ascii=False, indent=2))

# COMMAND ----------

# Publica os metadados da extração como taskValues para encadeamento seguro no Workflow.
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
