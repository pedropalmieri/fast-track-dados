"""Cliente compartilhado: limita chamadas, registra retentativas e repete somente falhas transitórias."""

import json
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlsplit

import requests


class ApiError(RuntimeError):
    """Erro público sem URL, parâmetros ou credenciais na mensagem."""


def _safe_endpoint(url: str) -> str:
    """Guardo só host e caminho no log, sem query string onde poderia haver api_key."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}{parts.path}"


class HttpClient:
    def __init__(self, interval: float = 1.0, attempts: int = 4) -> None:
        self.interval = interval
        self.attempts = attempts
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "fast-track-dados/1.0 (educational pipeline)"
        self.last_request = 0.0

    def get(self, url: str, params: dict | None = None) -> Any:
        endpoint = _safe_endpoint(url)
        for attempt in range(self.attempts):
            time.sleep(max(0.0, self.interval - (time.monotonic() - self.last_request)))
            self.last_request = time.monotonic()
            response = None
            reason = ""
            try:
                response = self.session.get(url, params=params, timeout=(10, 60))
                if response.status_code != 429 and response.status_code < 500:
                    if not response.ok:
                        raise ApiError(f"API recusou a consulta: HTTP {response.status_code}.")
                    try:
                        return response.json()
                    except ValueError:
                        raise ApiError("API retornou conteúdo que não é JSON.") from None
                reason = f"HTTP {response.status_code}"
            except (requests.Timeout, requests.ConnectionError) as exc:
                reason = type(exc).__name__
            except requests.RequestException:
                raise ApiError("Falha de comunicação com a API.") from None
            if attempt + 1 == self.attempts:
                print(json.dumps({
                    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                    "stage": "http_client",
                    "level": "ERROR",
                    "endpoint": endpoint,
                    "attempt": attempt + 1,
                    "reason": reason,
                    "message": "Limite de tentativas atingido; coleta interrompida.",
                }, ensure_ascii=False))
                raise ApiError("Limite de tentativas atingido; coleta interrompida.") from None
            # Aumento a espera entre tentativas e respeito Retry-After quando a API pede mais tempo.
            delay = float(2 ** attempt)
            if response is not None:
                retry_after = response.headers.get("Retry-After", "")
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    try:
                        retry_date = parsedate_to_datetime(retry_after)
                        delay = max(delay, (retry_date - datetime.now(timezone.utc)).total_seconds())
                    except (ValueError, TypeError):
                        pass
            print(json.dumps({
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "stage": "http_client",
                "level": "WARNING",
                "endpoint": endpoint,
                "attempt": attempt + 1,
                "max_attempts": self.attempts,
                "reason": reason,
                "retry_delay_s": round(delay, 2),
            }, ensure_ascii=False))
            time.sleep(delay)
