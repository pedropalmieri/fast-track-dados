"""Uso a Databricks CLI autenticada para subir os notebooks, atualizar o Workflow e publicar o AI/BI Dashboard."""

import argparse
import base64
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JOB_TEMPLATE = ROOT / "databricks/workflows/pipeline_medalhao_job.json"
DASHBOARD_FILE = ROOT / "databricks/dashboard/producao_cientifica_br.lvdash.json"
EVIDENCE_DIR = ROOT / "databricks/evidencias"


def _cli_bin() -> str:
    return shutil.which("databricks") or "/opt/homebrew/bin/databricks"


def run_cli(profile: str, *args: str, parse_json: bool = True) -> dict | list | str:
    cmd = [_cli_bin(), *args, "--profile", profile]
    if parse_json:
        cmd.extend(["--output", "json"])
    result = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=180)
    return json.loads(result.stdout) if parse_json and result.stdout.strip() else result.stdout


def resolve_workspace_root(profile: str, folder_name: str) -> str:
    me = run_cli(profile, "current-user", "me")
    username = me["userName"]
    return f"/Workspace/Users/{username}/{folder_name}"


def upload_project_files(profile: str, workspace_root: str) -> None:
    run_cli(profile, "workspace", "mkdirs", f"{workspace_root}/src", parse_json=False)
    run_cli(profile, "workspace", "mkdirs", f"{workspace_root}/databricks/notebooks", parse_json=False)

    # Subo os módulos de src/ que os notebooks reaproveitam (ignorando __pycache__).
    for py_file in sorted((ROOT / "src").glob("*.py")):
        target = f"{workspace_root}/src/{py_file.name}"
        content_b64 = base64.b64encode(py_file.read_bytes()).decode("ascii")
        payload = {
            "path": target,
            "format": "AUTO",
            "overwrite": True,
            "content": content_b64,
        }
        run_cli(profile, "api", "post", "/api/2.0/workspace/import", "--json", json.dumps(payload))

    # Subo cada notebook na sua pasta por camada, respeitando a linguagem PYTHON ou SQL.
    for nb in sorted((ROOT / "databricks/notebooks").rglob("*")):
        if nb.is_dir() or nb.suffix not in {".py", ".sql"}:
            continue
        rel = nb.relative_to(ROOT).with_suffix("")
        target = f"{workspace_root}/{rel.as_posix()}"
        parent = target.rsplit("/", 1)[0]
        run_cli(profile, "workspace", "mkdirs", parent, parse_json=False)
        language = "PYTHON" if nb.suffix == ".py" else "SQL"
        content_b64 = base64.b64encode(nb.read_bytes()).decode("ascii")
        payload = {
            "path": target,
            "format": "SOURCE",
            "language": language,
            "overwrite": True,
            "content": content_b64,
        }
        run_cli(profile, "api", "post", "/api/2.0/workspace/import", "--json", json.dumps(payload))
        print(f"[Upload] {target} ({language})")


def upsert_workflow(profile: str, workspace_root: str) -> tuple[int, dict]:
    raw_text = JOB_TEMPLATE.read_text(encoding="utf-8").replace("{{WORKSPACE_ROOT}}", workspace_root)
    job_spec = json.loads(raw_text)
    job_name = job_spec["name"]

    listed = run_cli(profile, "jobs", "list", "--name", job_name)
    existing = listed if isinstance(listed, list) else listed.get("jobs", [])
    matched = [j for j in existing if j.get("settings", {}).get("name") == job_name]

    if matched:
        job_id = int(matched[0]["job_id"])
        reset_payload = {"job_id": job_id, "new_settings": job_spec}
        run_cli(profile, "api", "post", "/api/2.2/jobs/reset", "--json", json.dumps(reset_payload))
        print(f"[Workflow] Atualizado job_id={job_id} ({job_name})")
    else:
        created = run_cli(profile, "api", "post", "/api/2.2/jobs/create", "--json", json.dumps(job_spec))
        job_id = int(created["job_id"])
        print(f"[Workflow] Criado job_id={job_id} ({job_name})")
    return job_id, job_spec


def run_workflow_and_wait(profile: str, job_id: int, timeout_seconds: int = 900) -> dict:
    triggered = run_cli(
        profile,
        "api",
        "post",
        "/api/2.2/jobs/run-now",
        "--json",
        json.dumps({"job_id": job_id}),
    )
    run_id = int(triggered["run_id"])
    print(f"[Workflow] Run iniciado: run_id={run_id}")

    deadline = time.monotonic() + timeout_seconds
    while True:
        state_resp = run_cli(profile, "api", "get", f"/api/2.2/jobs/runs/get?run_id={run_id}")
        life_cycle = state_resp["state"]["life_cycle_state"]
        result_state = state_resp["state"].get("result_state")
        print(f"  -> status: {life_cycle} / {result_state}")
        if life_cycle in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            return state_resp
        if time.monotonic() > deadline:
            raise TimeoutError(f"Tempo limite excedido aguardando run_id={run_id}")
        time.sleep(10)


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


def deploy_dashboard(profile: str, workspace_root: str) -> dict:
    """Crio ou atualizo o AI/BI Dashboard pela API Lakeview e publico ligado ao meu SQL Warehouse."""
    parent_path = f"{workspace_root}/databricks/dashboard"
    run_cli(profile, "workspace", "mkdirs", parent_path, parse_json=False)
    warehouse_id = resolve_warehouse_id(profile)
    display_name = "Producao Cientifica Brasileira - Gold (Medalhao)"
    serialized = DASHBOARD_FILE.read_text(encoding="utf-8")

    listed = run_cli(profile, "api", "get", "/api/2.0/lakeview/dashboards")
    existing = listed.get("dashboards", []) if isinstance(listed, dict) else []
    matched = [
        d for d in existing
        if d.get("display_name") == display_name and d.get("lifecycle_state") != "TRASHED"
    ]

    if matched:
        dashboard_id = matched[0]["dashboard_id"]
        patch_payload = {
            "display_name": display_name,
            "warehouse_id": warehouse_id,
            "serialized_dashboard": serialized,
        }
        run_cli(
            profile,
            "api",
            "patch",
            f"/api/2.0/lakeview/dashboards/{dashboard_id}",
            "--json",
            json.dumps(patch_payload),
        )
        print(f"[Dashboard] Atualizado lakeview dashboard_id={dashboard_id}")
    else:
        create_payload = {
            "display_name": display_name,
            "parent_path": parent_path,
            "warehouse_id": warehouse_id,
            "serialized_dashboard": serialized,
        }
        created = run_cli(
            profile,
            "api",
            "post",
            "/api/2.0/lakeview/dashboards",
            "--json",
            json.dumps(create_payload),
        )
        dashboard_id = created["dashboard_id"]
        print(f"[Dashboard] Criado lakeview dashboard_id={dashboard_id}")

    run_cli(
        profile,
        "api",
        "post",
        f"/api/2.0/lakeview/dashboards/{dashboard_id}/published",
        "--json",
        json.dumps({"embed_credentials": True, "warehouse_id": warehouse_id}),
    )
    print(f"[Dashboard] Publicado no warehouse_id={warehouse_id}")
    return {"dashboard_id": dashboard_id, "display_name": display_name, "warehouse_id": warehouse_id}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_CONFIG_PROFILE") or "fast-track")
    parser.add_argument("--folder", default="fast-track-dados-medalhao")
    parser.add_argument("--run", action="store_true", help="Dispara o Workflow e aguarda conclusão.")
    parser.add_argument("--dashboard", action="store_true", help="Importa o AI/BI Dashboard (.lvdash.json).")
    args = parser.parse_args()

    workspace_root = resolve_workspace_root(args.profile, args.folder)
    print(f"[Workspace] Destino: {workspace_root}")

    upload_project_files(args.profile, workspace_root)
    job_id, job_spec = upsert_workflow(args.profile, workspace_root)

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    if args.dashboard:
        dash_info = deploy_dashboard(args.profile, workspace_root)
        dash_out = EVIDENCE_DIR / "dashboard_evidencia.json"
        dash_out.write_text(json.dumps(dash_info, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"[Evidência] Salva em {dash_out}")

    if args.run:
        run_info = run_workflow_and_wait(args.profile, job_id)
        summary = {
            "job_id": job_id,
            "job_name": job_spec["name"],
            "run_id": run_info["run_id"],
            "state": run_info["state"],
            "start_time": run_info.get("start_time"),
            "end_time": run_info.get("end_time"),
            "tasks": [
                {
                    "task_key": t["task_key"],
                    "depends_on": t.get("depends_on", []),
                    "state": t.get("state"),
                    "execution_duration": t.get("execution_duration"),
                }
                for t in run_info.get("tasks", [])
            ],
        }
        out_path = EVIDENCE_DIR / "workflow_run_evidencia.json"
        out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"[Evidência] Salva em {out_path}")
        if run_info["state"].get("result_state") != "SUCCESS":
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
