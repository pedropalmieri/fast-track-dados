"""Valido de ponta a ponta todas as camadas Medalhão, o Star Schema e as queries reais do AI/BI Dashboard."""

import argparse
import json
import os
from pathlib import Path

from coletar_evidencias import resolve_warehouse_id, run_sql

ROOT = Path(__file__).resolve().parents[2]
DASHBOARD_FILE = ROOT / "databricks/dashboard/producao_cientifica_br.lvdash.json"
EVIDENCE_DIR = ROOT / "databricks/evidencias"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_CONFIG_PROFILE") or "fast-track")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--extract-date", default="2026-12-24")
    args = parser.parse_args()

    wh = resolve_warehouse_id(args.profile)
    c = args.catalog
    y, m, d = args.extract_date.split("-")
    part = f"year={y}/month={m}/day={d}"

    report: dict = {"checks": {}, "details": {}}

    # 1. Landing: confiro se cada entidade tem arquivo dentro da partição year/month/day.
    landing_files = {}
    for entity in ("works", "institutions", "municipalities", "coverage_manifest"):
        rows = run_sql(args.profile, wh, f"LIST '/Volumes/{c}/ft_raw/landing/{entity}/{part}'")
        landing_files[entity] = [r["name"] for r in rows]
        report["checks"][f"landing_{entity}_has_files"] = len(rows) >= 1
    report["details"]["landing_files"] = landing_files

    # 2. Bronze: confiro se as colunas de auditoria vieram preenchidas e se authorships continuou aninhado.
    bronze_audit = run_sql(
        args.profile,
        wh,
        f"""
        SELECT
            count(*) AS total_rows,
            count(DISTINCT _run_id) AS distinct_runs,
            count_if(_ingested_at IS NULL OR _source_file IS NULL OR _extract_date IS NULL OR _run_id IS NULL) AS missing_audit_cols,
            count_if(size(authorships) > 0) AS rows_with_nested_authorships
        FROM {c}.ft_bronze.works
        """,
    )[0]
    report["details"]["bronze_works_audit"] = bronze_audit
    report["checks"]["bronze_audit_cols_populated"] = int(bronze_audit["missing_audit_cols"]) == 0
    report["checks"]["bronze_nested_preserved"] = int(bronze_audit["rows_with_nested_authorships"]) == int(bronze_audit["total_rows"])
    report["checks"]["bronze_multi_run_history"] = int(bronze_audit["distinct_runs"]) >= 2

    # 3. Silver: confiro unicidade, conciliação geográfica e as métricas de cada MERGE no histórico.
    silver_audit = run_sql(
        args.profile,
        wh,
        f"""
        SELECT
            (SELECT count(*) FROM {c}.ft_silver.works) AS works_rows,
            (SELECT count(DISTINCT work_id) FROM {c}.ft_silver.works) AS works_distinct,
            (SELECT count(*) FROM {c}.ft_silver.work_affiliations) AS aff_rows,
            (SELECT count(DISTINCT struct(work_id, institution_id)) FROM {c}.ft_silver.work_affiliations) AS aff_distinct,
            (SELECT count(*) FROM {c}.ft_silver.works w
             LEFT ANTI JOIN {c}.ft_silver.work_affiliations a ON w.work_id = a.work_id) AS works_without_br_aff,
            (SELECT count(*) FROM {c}.ft_silver.work_affiliations WHERE municipality_id IS NULL) AS unmatched_geo
        """,
    )[0]
    report["details"]["silver_integrity"] = silver_audit
    report["checks"]["silver_works_unique"] = silver_audit["works_rows"] == silver_audit["works_distinct"]
    report["checks"]["silver_affiliations_unique"] = silver_audit["aff_rows"] == silver_audit["aff_distinct"]
    report["checks"]["silver_all_works_have_br_aff"] = int(silver_audit["works_without_br_aff"]) == 0

    merge_metrics = run_sql(
        args.profile,
        wh,
        f"""
        SELECT version, operation, operationMetrics
        FROM (DESCRIBE HISTORY {c}.ft_silver.works)
        WHERE operation = 'MERGE'
        ORDER BY version
        """,
    )
    report["details"]["silver_merge_metrics"] = merge_metrics
    report["checks"]["silver_multiple_merges_recorded"] = len(merge_metrics) >= 2

    # 4. Gold (Star Schema): confiro zero chaves órfãs e se a soma dos pesos fracionários fecha no total de trabalhos.
    star_audit = run_sql(
        args.profile,
        wh,
        f"""
        SELECT
            count(*) AS fact_rows,
            count(DISTINCT work_id) AS distinct_works_in_fact,
            round(sum(work_fractional_weight), 2) AS sum_fractional_weight,
            count_if(t.year_key IS NULL) AS orphan_tempo,
            count_if(i.institution_key IS NULL) AS orphan_instituicao,
            count_if(tm.topic_key IS NULL) AS orphan_tema,
            count_if(f.geo_key IS NOT NULL AND g.geo_key IS NULL) AS orphan_geografia
        FROM {c}.ft_gold.fct_producao_cientifica f
        LEFT JOIN {c}.ft_gold.dim_tempo t ON t.year_key = f.year_key
        LEFT JOIN {c}.ft_gold.dim_instituicao i ON i.institution_key = f.institution_key
        LEFT JOIN {c}.ft_gold.dim_tema tm ON tm.topic_key = f.topic_key
        LEFT JOIN {c}.ft_gold.dim_geografia g ON g.geo_key = f.geo_key
        """,
    )[0]
    report["details"]["gold_star_schema_integrity"] = star_audit
    report["checks"]["gold_zero_orphan_keys"] = all(
        int(star_audit[k]) == 0
        for k in ("orphan_tempo", "orphan_instituicao", "orphan_tema", "orphan_geografia")
    )
    report["checks"]["gold_fractional_weight_matches_works"] = (
        abs(float(star_audit["sum_fractional_weight"]) - int(star_audit["distinct_works_in_fact"])) < 0.05
    )

    # 5. Dashboard: rodo todas as queries reais dos datasets no warehouse para garantir que nenhum gráfico quebra.
    dash = json.loads(DASHBOARD_FILE.read_text(encoding="utf-8"))
    dashboard_results = {}
    for ds in dash["datasets"]:
        rows = run_sql(args.profile, wh, ds["query"])
        dashboard_results[ds["name"]] = {"rows": len(rows), "sample": rows[:2]}
        report["checks"][f"dashboard_dataset_{ds['name']}_non_empty"] = len(rows) > 0
    report["details"]["dashboard_datasets"] = dashboard_results

    all_passed = all(report["checks"].values())
    report["status"] = "passed" if all_passed else "failed"

    out_path = EVIDENCE_DIR / "validacao_camadas_completa.json"
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": report["status"], "checks": report["checks"], "star_schema": star_audit}, ensure_ascii=False, indent=2))
    print(f"[Validação] Relatório salvo em {out_path}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
