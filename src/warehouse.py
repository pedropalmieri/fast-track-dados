"""Transporte para o SQL Warehouse e o volume, usando OAuth da CLI."""

import json
import os
import subprocess
import time

from src.consultar_views import _cli


class Warehouse:
    def __init__(self) -> None:
        self.profile = os.getenv("DATABRICKS_CONFIG_PROFILE") or "fast-track"
        self.id = os.getenv("DATABRICKS_WAREHOUSE_ID")
        if not self.id:
            options = _cli(self.profile, "warehouses", "list")
            if len(options) != 1:
                raise ValueError("Selecione DATABRICKS_WAREHOUSE_ID.")
            self.id = options[0]["id"]

    def fs(self, *args: str) -> None:
        subprocess.run(["databricks", "--profile", self.profile, "fs", *args],
                       check=True, timeout=300)

    def sql(self, query: str) -> list:
        api = "/api/2.0/sql/statements"
        body = {"warehouse_id": self.id, "statement": query, "wait_timeout": "10s"}
        result = _cli(self.profile, "api", "post", api, "--json", json.dumps(body))
        endpoint = f"{api}/{result['statement_id']}"
        deadline = time.monotonic() + 300
        while result["status"]["state"] in {"PENDING", "RUNNING"}:
            if time.monotonic() > deadline:
                _cli(self.profile, "api", "post", endpoint + "/cancel")
                raise TimeoutError("Tempo de espera do warehouse excedido.")
            time.sleep(2)
            result = _cli(self.profile, "api", "get", endpoint)
        if result["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(result["status"])
        if result.get("manifest", {}).get("truncated"):
            raise RuntimeError("Resultado SQL truncado.")
        chunk = result.get("result", {})
        rows = list(chunk.get("data_array", []))
        # Busco todos os blocos: o primeiro pode nao conter todas as linhas usadas na conferencia.
        while chunk.get("next_chunk_internal_link"):
            chunk = _cli(self.profile, "api", "get", chunk["next_chunk_internal_link"])
            rows.extend(chunk.get("data_array", []))
        return rows
