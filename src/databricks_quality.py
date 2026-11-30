"""Audita as cinco tabelas no warehouse antes de exportar qualquer arquivo."""

from src.warehouse import Warehouse

KEYS = {
    "production": ("work_id", "institution_id"), "annual": ("year",),
    "institution_annual": ("year", "institution_id"),
    "geography": ("year", "level", "location_id"), "topics": ("year", "topic"),
}
TYPES = {
    "production": {"year": "int", "work_id": "string", "institution_id": "string",
                   "publication_date": "date", "citations": "bigint", "is_oa": "boolean"},
    "annual": {"works_count": "bigint", "source_available_works": "bigint"},
    "institution_annual": {"institution_id": "string", "works_count": "bigint"},
    "geography": {"location_id": "string", "share_of_collected_works": "double"},
    "topics": {"topic": "string", "oa_share": "double"},
}


def audit(db: Warehouse, schema: str, manifest: dict) -> dict:
    bounds = int(manifest["start_year"]), int(manifest["end_year"])
    checks, tables = {}, {}
    for name, keys in KEYS.items():
        table = f"{schema}.{name}"
        columns = {r[0]: r[1] for r in db.sql(f"DESCRIBE {table}") if r[0] and not r[0].startswith("#")}
        checks[name + "_schema"] = all(columns.get(k) == t for k, t in TYPES[name].items())
        nulls = ", ".join(f"count_if(`{c}` IS NULL)" for c in columns)
        key = ", ".join(keys)
        stats = db.sql(f"SELECT count(*), count(DISTINCT struct({key})), "
                       f"count_if(year NOT BETWEEN {bounds[0]} AND {bounds[1]} OR year IS NULL), "
                       f"{nulls} FROM {table}")[0]
        count, distinct, invalid, *missing = map(int, stats)
        # Meço nulos em todas as colunas, mas exijo preenchimento das chaves para identificar cada linha.
        ratios = {c: n / count if count else None for c, n in zip(columns, missing, strict=True)}
        tables[name] = {"rows": count, "null_ratio": ratios}
        checks[name + "_keys"] = count > 0 and distinct == count and all(ratios[k] == 0 for k in keys)
        checks[name + "_years"] = invalid == 0
    checks["valid_work_values"] = db.sql(
        f"SELECT count(*) FROM {schema}.production WHERE publication_date IS NULL "
        "OR year(publication_date) <> year OR citations < 0")[0][0] == "0"
    checks["valid_shares"] = db.sql(
        f"SELECT count(*) FROM {schema}.geography WHERE share_of_collected_works IS NULL "
        "OR share_of_collected_works NOT BETWEEN 0 AND 1")[0][0] == "0"
    checks["annual_coverage"] = db.sql(
        f"SELECT count(*) FROM {schema}.annual WHERE source_available_works IS NULL "
        "OR collection_coverage IS NULL OR collection_coverage NOT BETWEEN 0 AND 1 "
        "OR oa_count > oa_known OR oa_known > works_count")[0][0] == "0"
    checks["all_years"] = tables["annual"]["rows"] == bounds[1] - bounds[0] + 1
    return {"status": "passed" if all(checks.values()) else "failed",
            "checks": checks, "tables": tables, "source_manifest": manifest,
            "warnings": [] if manifest["complete"] else ["incomplete_collection"]}
