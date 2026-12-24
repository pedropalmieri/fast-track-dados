"""Consulto o SQL Warehouse para salvar as evidências reais do Unity Catalog e do Delta Lake."""

import argparse
import json
import os
import time
from pathlib import Path

from deploy_databricks import EVIDENCE_DIR, run_cli


def resolve_warehouse_id(profile: str) -> str:
    env_id = os.getenv("DATABRICKS_WAREHOUSE_ID", "").strip()
    if env_id:
        return env_id
    warehouses = run_cli(profile, "warehouses", "list")
    if isinstance(warehouses, dict):
        warehouses = warehouses.get("warehouses", [])
    if len(warehouses) != 1:
        raise ValueError("Defina DATABRICKS_WAREHOUSE_ID quando houver mais de um warehouse.")
    return warehouses[0]["id"]


def run_sql(profile: str, warehouse_id: str, statement: str) -> list[dict]:
    api = "/api/2.0/sql/statements"
    body = {"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "20s"}
    resp = run_cli(profile, "api", "post", api, "--json", json.dumps(body))
    endpoint = f"{api}/{resp['statement_id']}"
    deadline = time.monotonic() + 180
    while resp["status"]["state"] in {"PENDING", "RUNNING"}:
        if time.monotonic() > deadline:
            raise TimeoutError("Tempo limite excedido aguardando consulta SQL no warehouse.")
        time.sleep(2)
        resp = run_cli(profile, "api", "get", endpoint)
    if resp["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"Erro SQL: {resp['status']}")
    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = resp.get("result", {}).get("data_array", [])
    return [dict(zip(cols, row, strict=True)) for row in rows] if cols else []


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_CONFIG_PROFILE") or "fast-track")
    parser.add_argument("--catalog", default="workspace")
    args = parser.parse_args()

    warehouse_id = resolve_warehouse_id(args.profile)
    c = args.catalog

    queries = {
        "bronze_counts": f"""
            SELECT 'works' AS tabela, count(*) AS linhas FROM {c}.ft_bronze.works
            UNION ALL SELECT 'institutions', count(*) FROM {c}.ft_bronze.institutions
            UNION ALL SELECT 'municipalities', count(*) FROM {c}.ft_bronze.municipalities
            UNION ALL SELECT 'coverage_manifest', count(*) FROM {c}.ft_bronze.coverage_manifest
            ORDER BY tabela
        """,
        "silver_counts": f"""
            SELECT 'works' AS tabela, count(*) AS linhas FROM {c}.ft_silver.works
            UNION ALL SELECT 'institutions', count(*) FROM {c}.ft_silver.institutions
            UNION ALL SELECT 'municipalities', count(*) FROM {c}.ft_silver.municipalities
            UNION ALL SELECT 'work_affiliations', count(*) FROM {c}.ft_silver.work_affiliations
            UNION ALL SELECT 'annual_coverage', count(*) FROM {c}.ft_silver.annual_coverage
            ORDER BY tabela
        """,
        "gold_counts": f"""
            SELECT 'dim_tempo' AS tabela, count(*) AS linhas FROM {c}.ft_gold.dim_tempo
            UNION ALL SELECT 'dim_geografia', count(*) FROM {c}.ft_gold.dim_geografia
            UNION ALL SELECT 'dim_instituicao', count(*) FROM {c}.ft_gold.dim_instituicao
            UNION ALL SELECT 'dim_tema', count(*) FROM {c}.ft_gold.dim_tema
            UNION ALL SELECT 'fct_producao_cientifica', count(*) FROM {c}.ft_gold.fct_producao_cientifica
            UNION ALL SELECT 'gold_annual_production', count(*) FROM {c}.ft_gold.gold_annual_production
            UNION ALL SELECT 'gold_institution_ranking', count(*) FROM {c}.ft_gold.gold_institution_ranking
            UNION ALL SELECT 'gold_geographic_distribution', count(*) FROM {c}.ft_gold.gold_geographic_distribution
            UNION ALL SELECT 'gold_topic_trends', count(*) FROM {c}.ft_gold.gold_topic_trends
            UNION ALL SELECT 'gold_collaboration_network', count(*) FROM {c}.ft_gold.gold_collaboration_network
            UNION ALL SELECT 'gold_regional_drivers', count(*) FROM {c}.ft_gold.gold_regional_drivers
            UNION ALL SELECT 'gold_pipeline_execution_log', count(*) FROM {c}.ft_gold.gold_pipeline_execution_log
            UNION ALL SELECT 'gold_pipeline_step_log', count(*) FROM {c}.ft_gold.gold_pipeline_step_log
            ORDER BY tabela
        """,
        "gold_annual_production": f"""
            SELECT year, source_available_works, collected_works, collection_coverage,
                   national_growth_rate, oa_count, oa_share, total_citations, multi_institution_share
            FROM {c}.ft_gold.gold_annual_production
            ORDER BY year
        """,
        "silver_geo_status": f"""
            SELECT geo_status, count(*) AS vinculos
            FROM {c}.ft_silver.work_affiliations
            GROUP BY geo_status
            ORDER BY vinculos DESC
        """,
        "silver_works_history": f"""
            SELECT version, operation, timestamp
            FROM (DESCRIBE HISTORY {c}.ft_silver.works)
            ORDER BY version
        """,
        "silver_works_timetravel": f"""
            SELECT 'versao_0_inicial' AS snapshot, count(*) AS total_trabalhos,
                   coalesce(sum(citations), 0) AS total_citacoes
            FROM {c}.ft_silver.works VERSION AS OF 0
            UNION ALL
            SELECT 'versao_1_primeiro_merge' AS snapshot, count(*) AS total_trabalhos,
                   coalesce(sum(citations), 0) AS total_citacoes
            FROM {c}.ft_silver.works VERSION AS OF 1
            UNION ALL
            SELECT 'versao_atual' AS snapshot, count(*) AS total_trabalhos,
                   coalesce(sum(citations), 0) AS total_citacoes
            FROM {c}.ft_silver.works
        """,
        "gold_uc_comments": f"""
            SELECT
                (SELECT count(*) FROM {c}.information_schema.tables
                 WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS tabelas_gold_comentadas,
                (SELECT count(*) FROM {c}.information_schema.columns
                 WHERE table_schema = 'ft_gold' AND comment IS NOT NULL) AS colunas_gold_comentadas
        """,
        "pipeline_execution_log": f"""
            SELECT run_id, executed_at_utc, extract_date, latest_publication_date, status,
                   new_works_inserted, works_updated, affiliations_changed, coverage_changed,
                   total_silver_works, gold_refreshed, message
            FROM {c}.ft_gold.gold_pipeline_execution_log
            ORDER BY executed_at_utc DESC
            LIMIT 20
        """,
        "pipeline_step_log": f"""
            SELECT run_id, logged_at_utc, stage, step_name, status,
                   records_in, records_out, records_rejected, duration_ms, error_type, message
            FROM {c}.ft_gold.gold_pipeline_step_log
            ORDER BY logged_at_utc DESC
            LIMIT 50
        """,
    }

    evidence = {key: run_sql(args.profile, warehouse_id, sql) for key, sql in queries.items()}

    # Confiro também as partições gravadas na raiz do Volume Landing.
    try:
        landing_files = run_sql(
            args.profile,
            warehouse_id,
            f"LIST '/Volumes/{c}/ft_raw/landing/works'",
        )
        evidence["landing_works_root"] = landing_files
    except Exception as exc:
        evidence["landing_works_root_note"] = str(exc)

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_file = EVIDENCE_DIR / "auditoria_medalhao.json"
    out_file.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log_file = EVIDENCE_DIR / "logs_execucao_pipeline.json"
    log_file.write_text(
        json.dumps(evidence.get("pipeline_execution_log", []), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    step_log_file = EVIDENCE_DIR / "logs_etapas_pipeline.json"
    step_log_file.write_text(
        json.dumps(evidence.get("pipeline_step_log", []), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    print(f"[Evidência] Salva em {out_file}, {log_file} e {step_log_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
