import json
import re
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
                "verificar_novos_dados",
                "silver_para_gold",
                "governanca_delta",
            ],
        )
        self.assertEqual(spec["schedule"]["pause_status"], "PAUSED")

        # Verifica que todos os notebooks referenciados existem no repositório e têm cabeçalho Databricks.
        seen = set()
        for task in tasks:
            for dep in task.get("depends_on", []):
                self.assertIn(dep["task_key"], seen, "Dependência fora de ordem topológica")
            seen.add(task["task_key"])

            if "condition_task" in task:
                continue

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
        for page in dash["pages"]:
            for item in page["layout"]:
                spec = item["widget"].get("spec", {})
                if spec.get("widgetType") == "table":
                    self.assertEqual(spec.get("version"), 2)
                    self.assertTrue(spec.get("encodings", {}).get("columns"))
                    self.assertTrue(item["widget"].get("queries"))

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
            "gold_regional_drivers",
        ):
            self.assertIn(f".{table}", gold_sql)
        self.assertGreaterEqual(gold_sql.count("ALTER COLUMN"), 20)

    def test_workflow_parameters_match_notebook_widgets(self):
        spec = json.loads((ROOT / "databricks/workflows/pipeline_medalhao_job.json").read_text(encoding="utf-8"))
        for task in spec["tasks"]:
            if "notebook_task" not in task:
                continue
            rel_nb = task["notebook_task"]["notebook_path"].replace("{{WORKSPACE_ROOT}}/", "")
            nb_path = next(p for p in (ROOT / f"{rel_nb}.py", ROOT / f"{rel_nb}.sql") if p.exists())
            content = nb_path.read_text(encoding="utf-8")
            for param_name in task["notebook_task"].get("base_parameters", {}):
                has_py_widget = f'"{param_name}"' in content
                has_sql_widget = f"WIDGET TEXT {param_name}" in content
                self.assertTrue(
                    has_py_widget or has_sql_widget,
                    f"Parâmetro {param_name} do Workflow não encontrado nos widgets de {nb_path.name}",
                )

    def test_live_validation_evidence_passed_all_checks(self):
        evidence_path = ROOT / "databricks/evidencias/validacao_camadas_completa.json"
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
        self.assertEqual(evidence["status"], "passed")
        self.assertTrue(all(evidence["checks"].values()))

    def test_workflow_export_matches_job_definition(self):
        job_spec = json.loads((ROOT / "databricks/workflows/pipeline_medalhao_job.json").read_text(encoding="utf-8"))
        exported = json.loads((ROOT / "databricks/evidencias/workflow_config_export.json").read_text(encoding="utf-8"))
        self.assertEqual(
            [t["task_key"] for t in job_spec["tasks"]],
            [t["task_key"] for t in exported["settings"]["tasks"]],
        )
        self.assertEqual(job_spec["schedule"], exported["settings"]["schedule"])

    def test_markdown_relative_links_exist(self):
        docs = (
            ROOT / "README.md",
            ROOT / "APRESENTACAO_MEDALHAO.md",
            ROOT / "docs/arquitetura/MEDALHAO_DATABRICKS.md",
            ROOT / "databricks/evidencias/README.md",
        )
        for doc in docs:
            text = doc.read_text(encoding="utf-8")
            for match in re.finditer(r"\[[^\]]+\]\(([^)#]+)", text):
                target = match.group(1).strip()
                if target.startswith(("http://", "https://", "mailto:")):
                    continue
                self.assertTrue(
                    (doc.parent / target).resolve().exists(),
                    f"Link quebrado em {doc.name}: {target}",
                )


if __name__ == "__main__":
    unittest.main()
