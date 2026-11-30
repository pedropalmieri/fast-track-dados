"""Compara as tabelas Delta e seus Parquets no SQL Warehouse, sem baixar dados."""

import json
import re
from pathlib import Path

from src.databricks_quality import KEYS
from src.warehouse import Warehouse


def conferir(db: Warehouse, schema: str) -> dict:
    if not re.fullmatch(r"workspace\.fast_track_run_[0-9a-f]{12}", schema):
        raise ValueError("Schema de entrega invalido.")
    volume = "/Volumes/" + schema.replace(".", "/") + "/arquivos/parquet"
    resultado = {}
    for tabela in KEYS:
        delta = f"{schema}.{tabela}"
        campos = ", ".join(f"`{linha[0]}`" for linha in db.sql(f"DESCRIBE {delta}")
                           if linha[0] and not linha[0].startswith("#"))
        origem = f"SELECT {campos} FROM {delta}"
        copia = (f"SELECT {campos} FROM read_files('{volume}/{tabela}', "
                 "format => 'parquet', partitionColumns => 'year')")
        # Uso EXCEPT ALL nos dois sentidos para detectar tanto linhas ausentes quanto cópias a mais.
        faltam, sobram = db.sql(f"SELECT (SELECT count(*) FROM ({origem} EXCEPT ALL {copia})), "
                                f"(SELECT count(*) FROM ({copia} EXCEPT ALL {origem}))")[0]
        resultado[tabela] = {"faltam_no_parquet": int(faltam), "sobram_no_parquet": int(sobram)}
    return resultado


if __name__ == "__main__":
    ponteiro = Path(__file__).resolve().parents[1] / "output/databricks/latest.json"
    diferencas = conferir(Warehouse(), json.loads(ponteiro.read_text())["schema"])
    print(json.dumps(diferencas, indent=2))
    raise SystemExit(int(any(any(par.values()) for par in diferencas.values())))
