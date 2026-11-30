import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq

from src.config import Config
from src.entrega_databricks import FILES, executar, export, verify


class EntregaTests(unittest.TestCase):
    def test_rejeita_brutos_alterados(self):
        with tempfile.TemporaryDirectory() as name:
            raw = Path(name)
            for file in FILES:
                (raw / file).write_bytes(b"[]")
            manifest = {"sha256": {file: hashlib.sha256(b"[]").hexdigest() for file in FILES}}
            (raw / "manifest.json").write_text(json.dumps(manifest))
            self.assertEqual(verify(raw), manifest)
            (raw / FILES[0]).write_bytes(b"[{}]")
            with self.assertRaisesRegex(ValueError, "Hash divergente"):
                verify(raw)

    def test_auditoria_reprovada_bloqueia_exportacao(self):
        warehouse = Mock()
        with self.assertRaisesRegex(ValueError, "Auditoria reprovada"):
            export(warehouse, "workspace.teste", "/Volumes/teste", Path("."), {"status": "failed"})
        warehouse.sql.assert_not_called()
        warehouse.fs.assert_not_called()

    def test_download_incompleto_preserva_entrega_anterior(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            raw = root / "raw"
            raw.mkdir()
            for file in FILES:
                (raw / file).write_bytes(b"[]")
            digests = {file: hashlib.sha256(b"[]").hexdigest() for file in FILES}
            (raw / "manifest.json").write_text(json.dumps({"sha256": digests}))
            digests["manifest.json"] = hashlib.sha256((raw / "manifest.json").read_bytes()).hexdigest()
            pointer = root / "latest.json"
            pointer.write_text('{"run_id":"anterior"}')

            def consulta(sql):
                if "sha2(content" in sql:
                    return list(digests.items())
                if "GROUP BY year" in sql:
                    return [["2025", "2"]]
                return []

            def copiar(*args):
                if args[:2] == ("cp", "-r"):
                    # Simulo um download parcial: o warehouse contou duas linhas, mas só uma chegou.
                    pq.write_table(pa.table({"work_id": ["W1"]}), Path(args[-1]) / "parte.parquet",
                                   compression="snappy")

            with patch("src.entrega_databricks.Warehouse") as warehouse, \
                 patch("src.entrega_databricks.audit", return_value={"status": "passed"}):
                warehouse.return_value.sql.side_effect = consulta
                warehouse.return_value.fs.side_effect = copiar
                with self.assertRaisesRegex(ValueError, "Releitura divergente"):
                    executar(raw, Config(), root)

            self.assertEqual(json.loads(pointer.read_text()), {"run_id": "anterior"})
            report, = (root / "runs").glob("*/quality_report.json")
            self.assertEqual(json.loads(report.read_text())["status"], "failed")
