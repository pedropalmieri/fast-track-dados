import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class DatabricksAssetsTests(unittest.TestCase):
    def test_workflow_dag_and_notebooks_are_consistent(self):
        job_path = ROOT / "databricks/workflows/pipeline_medalhao_job.json"
        spec = json.loads(job_path.read_text(encoding="utf-8"))

        tasks = spec["tasks"]
        task_keys = [t["task_key"] for t in tasks]
        self.assertEqual(len(task_keys), len(set(task_keys)))
        self.assertEqual(
            task_keys,
            [
                "setup_estrutura_uc",
                "ingestao_apis_landing",
                "landing_para_bronze",
                "bronze_para_silver",
                "silver_para_gold",
                "governanca_delta",
            ],
        )

        # Verifica que todos os notebooks referenciados existem no repositório e têm cabeçalho Databricks.
        seen = set()
        for task in tasks:
            for dep in task.get("depends_on", []):
                self.assertIn(dep["task_key"], seen, "Dependência fora de ordem topológica")
            seen.add(task["task_key"])

            rel_nb = task["notebook_task"]["notebook_path"].replace("{{WORKSPACE_ROOT}}/", "")
            matches = [ROOT / f"{rel_nb}.py", ROOT / f"{rel_nb}.sql"]
            existing = [p for p in matches if p.exists()]
            self.assertEqual(len(existing), 1, f"Notebook ausente para {rel_nb}")
            header = existing[0].read_text(encoding="utf-8").splitlines()[0]
            self.assertIn("Databricks notebook source", header)

    def test_dashboard_references_only_gold_tables(self):
        dash_path = ROOT / "databricks/dashboard/producao_cientifica_br.lvdash.json"
        dash = json.loads(dash_path.read_text(encoding="utf-8"))

        self.assertGreaterEqual(len(dash["datasets"]), 5)
        for dataset in dash["datasets"]:
            self.assertIn("workspace.ft_gold.", dataset["query"])
            self.assertNotIn("ft_bronze", dataset["query"])
            self.assertNotIn("ft_silver", dataset["query"])

    def test_gold_notebook_defines_star_schema_marts_and_uc_comments(self):
        gold_sql = (ROOT / "databricks/notebooks/04_gold/04_silver_para_gold.sql").read_text(encoding="utf-8")
        for table in (
            "dim_tempo",
            "dim_geografia",
            "dim_instituicao",
            "dim_tema",
            "fct_producao_cientifica",
            "gold_annual_production",
            "gold_institution_ranking",
            "gold_geographic_distribution",
            "gold_topic_trends",
            "gold_collaboration_network",
        ):
            self.assertIn(f".{table}", gold_sql)
        self.assertGreaterEqual(gold_sql.count("ALTER COLUMN"), 20)


if __name__ == "__main__":
    unittest.main()
