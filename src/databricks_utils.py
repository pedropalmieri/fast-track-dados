"""Funções de apoio que reaproveito entre os notebooks de ingestão, Bronze e Silver."""

import os
import re
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def find_repo_root(start: Path | None = None, marker: str = "src/medalhao_ingest.py") -> Path:
    """Procuro a raiz do repositório para conseguir importar src/ tanto no Workspace quanto localmente."""
    base = (start or Path.cwd()).resolve()
    for candidate in (base, *base.parents):
        if (candidate / marker).exists():
            return candidate
    raise FileNotFoundError(f"Raiz do projeto não encontrada a partir de {base} (marcador: {marker}).")


def validate_identifier(value: str, label: str = "identificador") -> str:
    """Aceito só nomes simples de catálogo e esquema antes de montar qualquer comando SQL."""
    cleaned = value.strip()
    if not IDENTIFIER_RE.fullmatch(cleaned):
        raise ValueError(f"{label} inválido: {value!r}. Use apenas letras, números e underscore.")
    return cleaned


def parse_extract_date(raw_value: str | None) -> date:
    """Se eu não preencher a data no widget, uso a data atual em UTC."""
    cleaned = (raw_value or "").strip()
    if not cleaned:
        return datetime.now(timezone.utc).date()
    return date.fromisoformat(cleaned)


def build_partition_subpath(extract_date: date) -> str:
    """Uso o padrão year/month/day para organizar as extrações no Volume Landing."""
    return f"year={extract_date.year:04d}/month={extract_date.month:02d}/day={extract_date.day:02d}"


def resolve_task_param(
    dbutils_obj: Any,
    widget_name: str,
    upstream_task: str,
    task_value_key: str,
    default: str,
) -> str:
    """Dou prioridade ao widget manual; quando vem vazio, puxo o taskValue da tarefa anterior no Workflow."""
    widget_val = ""
    try:
        widget_val = str(dbutils_obj.widgets.get(widget_name)).strip()
    except Exception:
        widget_val = ""
    if widget_val:
        return widget_val

    try:
        task_val = dbutils_obj.jobs.taskValues.get(
            taskKey=upstream_task,
            key=task_value_key,
            debugValue=default,
        )
        if task_val is not None and str(task_val).strip():
            return str(task_val).strip()
    except Exception:
        pass
    return default


def resolve_optional_api_key(
    dbutils_obj: Any | None = None,
    secret_scope: str = "",
    secret_key: str = "",
) -> str | None:
    """Busco a chave do OpenAlex só quando configurada em Secrets ou no ambiente, sem fixar nada no código."""
    scope = secret_scope.strip()
    key = secret_key.strip()
    if dbutils_obj is not None and scope and key:
        try:
            secret = dbutils_obj.secrets.get(scope=scope, key=key)
            if secret and str(secret).strip():
                return str(secret).strip()
        except Exception:
            pass
    env_key = os.getenv("OPENALEX_API_KEY", "").strip()
    return env_key or None
