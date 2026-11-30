"""Na migracao, comparei os dois tratamentos com os mesmos brutos. Hoje confiro no warehouse."""

import argparse
from pathlib import Path

from src.databricks_quality import KEYS
from src.transform import transform


def comparar(raw: Path, entrega: Path) -> dict[str, int]:
    diferencas = {}
    with transform(raw) as db:
        for table in KEYS:
            cols = ", ".join(f'"{row[0]}"' for row in db.execute(f"DESCRIBE {table}").fetchall())
            db.read_parquet(str(entrega / table / "year=*" / "*.parquet"),
                            hive_partitioning=True).create_view("remoto", replace=True)
            local, remote = f"SELECT {cols} FROM {table}", f"SELECT {cols} FROM remoto"
            diferencas[table] = db.execute(
                f"SELECT count(*) FROM (({local} EXCEPT ALL {remote}) UNION ALL "
                f"({remote} EXCEPT ALL {local}))"
            ).fetchone()[0]
    return diferencas


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("entrega", type=Path)
    args = parser.parse_args()
    resultado = comparar(args.raw, args.entrega)
    print(resultado)
    raise SystemExit(int(any(resultado.values())))
