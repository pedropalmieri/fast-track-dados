import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from src.entrega_databricks import FILES, export, verify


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
