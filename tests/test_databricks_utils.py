import os
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from src.databricks_utils import (
    build_partition_subpath,
    find_repo_root,
    parse_extract_date,
    resolve_optional_api_key,
    resolve_task_param,
    validate_identifier,
)


class _FakeWidgets:
    def __init__(self, values: dict[str, str]):
        self._values = values

    def get(self, name: str) -> str:
        return self._values[name]


class _FakeTaskValues:
    def __init__(self, values: dict[tuple[str, str], str]):
        self._values = values

    def get(self, *, taskKey: str, key: str, debugValue: str = "") -> str:
        return self._values.get((taskKey, key), debugValue)


class _FakeSecrets:
    def __init__(self, values: dict[tuple[str, str], str]):
        self._values = values

    def get(self, *, scope: str, key: str) -> str:
        return self._values[(scope, key)]


class DatabricksUtilsTests(unittest.TestCase):
    def test_validate_identifier_accepts_safe_names_and_rejects_injection(self):
        self.assertEqual(validate_identifier(" workspace ", "catálogo"), "workspace")
        self.assertEqual(validate_identifier("ft_silver_2026", "esquema"), "ft_silver_2026")
        for bad in ("", "1abc", "ft; DROP TABLE works", "ft-silver", "a.b"):
            with self.assertRaises(ValueError):
                validate_identifier(bad)

    def test_parse_extract_date_and_partition_subpath(self):
        parsed = parse_extract_date("2026-12-24")
        self.assertEqual(parsed, date(2026, 12, 24))
        self.assertEqual(build_partition_subpath(parsed), "year=2026/month=12/day=24")
        self.assertIsInstance(parse_extract_date(""), date)

    def test_resolve_task_param_prioritizes_widget_over_task_value(self):
        dbutils = SimpleNamespace(
            widgets=_FakeWidgets({"run_id": "manual_override", "extract_date": ""}),
            jobs=SimpleNamespace(
                taskValues=_FakeTaskValues(
                    {
                        ("ingestao_apis_landing", "run_id"): "from_task",
                        ("ingestao_apis_landing", "extract_date"): "2026-12-24",
                    }
                )
            ),
        )
        self.assertEqual(
            resolve_task_param(dbutils, "run_id", "ingestao_apis_landing", "run_id", "fallback"),
            "manual_override",
        )
        self.assertEqual(
            resolve_task_param(
                dbutils, "extract_date", "ingestao_apis_landing", "extract_date", "2026-01-01"
            ),
            "2026-12-24",
        )
        self.assertEqual(
            resolve_task_param(dbutils, "missing", "ingestao_apis_landing", "missing", "fallback"),
            "fallback",
        )

    def test_resolve_optional_api_key_prefers_secret_and_falls_back_to_env(self):
        dbutils = SimpleNamespace(secrets=_FakeSecrets({("fast-track", "openalex"): "secret-key"}))
        self.assertEqual(resolve_optional_api_key(dbutils, "fast-track", "openalex"), "secret-key")
        with patch.dict(os.environ, {"OPENALEX_API_KEY": "env-key"}, clear=False):
            self.assertEqual(resolve_optional_api_key(dbutils, "inexistente", "chave"), "env-key")

    def test_find_repo_root_from_nested_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            marker = root / "src/medalhao_ingest.py"
            marker.parent.mkdir(parents=True)
            marker.write_text("", encoding="utf-8")
            nested = root / "databricks/notebooks/02_bronze"
            nested.mkdir(parents=True)
            self.assertEqual(find_repo_root(nested), root.resolve())


if __name__ == "__main__":
    unittest.main()
