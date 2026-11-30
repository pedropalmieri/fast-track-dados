"""Coleta, transforma no Databricks SQL e publica uma entrega isolada por execucao."""

import argparse
import hashlib
import json
import re
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq

from src.config import Config
from src.databricks_quality import KEYS, audit
from src.extract import collect, save_json
from src.warehouse import Warehouse

SQL = Path(__file__).resolve().parents[1] / "sql"
FILES = ("works.json", "institutions.json", "municipalities.json")


def verify(raw: Path) -> dict:
    manifest = json.loads((raw / "manifest.json").read_text())
    for name in FILES:
        if hashlib.sha256((raw / name).read_bytes()).hexdigest() != manifest["sha256"].get(name):
            raise ValueError(f"Hash divergente: {name}")
    return manifest


def export(db: Warehouse, schema: str, volume: str, local: Path, report: dict) -> None:
    if report["status"] != "passed":
        raise ValueError("Auditoria reprovada; Parquets nao publicados.")
    for table in KEYS:
        parts = db.sql(f"SELECT year, count(*) FROM {schema}.{table} GROUP BY year")
        for year, count in parts:
            folder = f"{volume}/parquet/{table}/year={int(year)}"
            db.sql(f"INSERT OVERWRITE DIRECTORY '{folder}' USING PARQUET OPTIONS (compression 'snappy') "
                   f"SELECT * EXCEPT (year) FROM {schema}.{table} WHERE year={int(year)}")
            path = local / table / f"year={year}"
            path.mkdir(parents=True)
            db.fs("cp", "-r", "dbfs:" + folder, str(path))
            rows = 0
            for file in path.glob("*.parquet"):
                meta = pq.read_metadata(file)
                if any(meta.row_group(i).column(j).compression != "SNAPPY"
                       for i in range(meta.num_row_groups) for j in range(meta.num_columns)):
                    raise ValueError(f"Compressao inesperada: {file}")
                rows += meta.num_rows
            if rows != int(count):
                raise ValueError(f"Releitura divergente: {table}/{year}")


def executar(raw: Path | None, config: Config, output: Path, remote_raw: str | None = None) -> Path:
    if remote_raw and (not raw or not re.fullmatch(r"/Volumes/(?:[a-zA-Z0-9_-]+/){3}[a-zA-Z0-9_/-]+", remote_raw)):
        raise ValueError("Use --remote-raw com --from-raw e um caminho de volume sem caracteres especiais.")
    run = uuid4().hex[:12]
    schema = f"workspace.fast_track_run_{run}"
    volume = f"/Volumes/workspace/fast_track_run_{run}/arquivos"
    local = output / "runs" / run
    local.mkdir(parents=True, exist_ok=False)
    report = {"status": "running", "run_id": run, "schema": schema, "volume": volume}
    try:
        if raw is None:
            raw = Path("data/raw") / run
            collect(config, raw)
        manifest = verify(raw)
        db = Warehouse()
        db.sql(f"CREATE SCHEMA {schema}")
        db.sql(f"CREATE VOLUME {schema}.arquivos")
        source = remote_raw or volume + "/raw"
        if not remote_raw:
            dest = "dbfs:" + source
            db.fs("mkdir", dest)
            for name in (*FILES, "manifest.json"):
                db.fs("cp", str(raw / name), f"{dest}/{name}")
        # Confiro também o manifesto: os JSONs podem estar corretos e o total anual ser de outra coleta.
        hashes = dict(db.sql(f"SELECT _metadata.file_name, sha2(content, 256) "
                             f"FROM read_files('{source}/*.json', format => 'binaryFile')"))
        expected = {name: hashlib.sha256((raw / name).read_bytes()).hexdigest()
                    for name in (*FILES, "manifest.json")}
        if hashes != expected:
            raise ValueError("Os quatro arquivos no volume nao correspondem aos brutos locais.")
        report["raw_volume"] = source
        for table in KEYS:
            query = (SQL / f"{table}_databricks.sql").read_text()
            query = query.replace("{{raw}}", source).replace("{{schema}}", schema)
            db.sql(f"CREATE TABLE {schema}.{table} USING DELTA AS {query}")
        report.update(audit(db, schema, manifest))
        export(db, schema, volume, local, report)
        save_json(local / "quality_report.json", report)
        db.fs("cp", str(local / "quality_report.json"), f"dbfs:{volume}/quality_report.json")
        # Troco o apontador só no fim para preservar a entrega anterior se faltar um arquivo no download.
        temp = output / f".latest-{run}.json"
        save_json(temp, {"run_id": run, "schema": schema, "path": f"runs/{run}"})
        temp.replace(output / "latest.json")
        return local
    except Exception as error:
        report.update(status="failed", error_type=type(error).__name__)
        save_json(local / "quality_report.json", report)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-raw", type=Path)
    parser.add_argument("--remote-raw", help="Reusar os quatro arquivos de um volume conferindo SHA-256.")
    parser.add_argument("--output", type=Path, default=Path("output/databricks"))
    for flag, default in [("start-year", Config.start_year), ("end-year", Config.end_year),
                          ("max-pages", 1), ("per-page", 100)]:
        parser.add_argument("--" + flag, type=int, default=default)
    parser.add_argument("--interval", type=float, default=1.0)
    args = parser.parse_args()
    print(executar(args.from_raw, Config(args.start_year, args.end_year, args.max_pages,
                                         args.per_page, args.interval), args.output, args.remote_raw))
