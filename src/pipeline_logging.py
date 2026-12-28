"""Logs estruturados e checagens de contrato e qualidade que uso em todas as camadas do pipeline."""

import json
import re
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

# Mascaro credenciais caso apareçam em mensagens de erro de bibliotecas externas.
_SECRET_RE = re.compile(r"(api_key|token|authorization|password|secret)=([^&\s]+)", re.IGNORECASE)


class ApiContractError(ValueError):
    """Disparo quando uma API muda o contrato esperado ou retorna dados truncados."""


class DataQualityGuardrailError(ValueError):
    """Disparo quando uma trava de qualidade ou volume impede de seguir com os dados."""


def sanitize_message(text: str) -> str:
    """Remove valores sensíveis de mensagens antes de gravar em log ou tabela de auditoria."""
    return _SECRET_RE.sub(r"\1=***", str(text))[:500]


class PipelineLogger:
    """Emite logs estruturados em JSON por camada/etapa para facilitar diagnóstico em caso de falha."""

    def __init__(self, stage: str, run_id: str) -> None:
        self.stage = stage
        self.run_id = run_id
        self.events: list[dict[str, Any]] = []

    def emit(
        self,
        step: str,
        status: str,
        message: str,
        *,
        level: str = "INFO",
        duration_ms: int | None = None,
        metrics: dict[str, Any] | None = None,
        error_type: str | None = None,
    ) -> dict[str, Any]:
        event: dict[str, Any] = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "run_id": self.run_id,
            "stage": self.stage,
            "step": step,
            "level": level,
            "status": status,
            "message": sanitize_message(message),
        }
        if duration_ms is not None:
            event["duration_ms"] = duration_ms
        if metrics:
            event["metrics"] = metrics
        if error_type:
            event["error_type"] = error_type
        self.events.append(event)
        print(json.dumps(event, ensure_ascii=False))
        return event

    @contextmanager
    def step(self, step_name: str, start_message: str = "") -> Iterator[dict[str, Any]]:
        """Envolve uma etapa medindo tempo e registrando início, sucesso ou erro automaticamente."""
        started = time.monotonic()
        metrics: dict[str, Any] = {}
        self.emit(step_name, "STARTED", start_message or f"Iniciando etapa {step_name}.")
        try:
            yield metrics
        except Exception as exc:
            elapsed = int((time.monotonic() - started) * 1000)
            self.emit(
                step_name,
                "FAILED",
                f"Falha na etapa {step_name}: {exc}",
                level="ERROR",
                duration_ms=elapsed,
                metrics=metrics or None,
                error_type=type(exc).__name__,
            )
            raise
        else:
            elapsed = int((time.monotonic() - started) * 1000)
            self.emit(
                step_name,
                "SUCCESS",
                f"Etapa {step_name} concluída.",
                duration_ms=elapsed,
                metrics=metrics or None,
            )


def validate_openalex_works_page(page: Any) -> int:
    """Confiro o contrato da resposta de /works antes de aceitar os dados na extração."""
    if not isinstance(page, dict):
        raise ApiContractError("Resposta de /works não é um objeto JSON.")
    meta = page.get("meta")
    results = page.get("results")
    if not isinstance(meta, dict) or not isinstance(meta.get("count"), int) or meta["count"] < 0:
        raise ApiContractError("Contrato de /works alterado: meta.count ausente ou inválido.")
    if not isinstance(results, list):
        raise ApiContractError("Contrato de /works alterado: results não é uma lista.")
    for item in results:
        if not isinstance(item, dict) or not item.get("id") or not isinstance(item.get("authorships"), list):
            raise ApiContractError("Registro em /works sem id ou lista de authorships.")
    return int(meta["count"])


def validate_openalex_institutions_page(page: Any) -> list[dict]:
    """Confiro o contrato da resposta de /institutions antes de seguir."""
    if not isinstance(page, dict) or not isinstance(page.get("results"), list):
        raise ApiContractError("Contrato de /institutions alterado: results ausente ou inválido.")
    results = page["results"]
    for inst in results:
        if not isinstance(inst, dict) or not inst.get("id"):
            raise ApiContractError("Registro em /institutions sem campo id.")
        if inst.get("geo") is not None and not isinstance(inst.get("geo"), dict):
            raise ApiContractError("Campo geo em /institutions fora do formato de objeto esperado.")
    return results


def validate_ibge_municipalities(payload: Any, *, min_expected: int = 5500) -> list[dict]:
    """Garanto que o IBGE devolveu a lista completa de municípios com a hierarquia UF/região intacta."""
    if not isinstance(payload, list) or len(payload) < min_expected:
        size = len(payload) if isinstance(payload, list) else 0
        raise ApiContractError(
            f"Lista de municípios do IBGE incompleta ou fora do contrato (recebidos: {size}, mínimo: {min_expected})."
        )
    sample = payload[0]
    try:
        uf = sample["regiao-imediata"]["regiao-intermediaria"]["UF"]
        if not sample.get("id") or not sample.get("nome") or not uf.get("sigla") or not uf["regiao"].get("nome"):
            raise KeyError("campos obrigatórios vazios")
    except (KeyError, TypeError):
        raise ApiContractError(
            "Hierarquia do IBGE alterada: esperado regiao-imediata.regiao-intermediaria.UF.regiao."
        ) from None
    return payload


def check_rejection_threshold(
    entity: str,
    records_in: int,
    records_out: int,
    *,
    max_rejection_ratio: float = 0.20,
) -> dict[str, Any]:
    """Bloqueia a carga se a proporção de registros descartados passar do limite de segurança."""
    if records_in <= 0:
        raise DataQualityGuardrailError(f"Entrada vazia para {entity}: nenhum registro recebido.")
    rejected = max(0, records_in - records_out)
    ratio = rejected / records_in
    summary = {
        "entity": entity,
        "records_in": records_in,
        "records_out": records_out,
        "records_rejected": rejected,
        "rejection_ratio": round(ratio, 4),
    }
    if records_out <= 0 or ratio > max_rejection_ratio:
        raise DataQualityGuardrailError(
            f"Trava de qualidade acionada em {entity}: {rejected}/{records_in} descartados ({ratio:.1%} > {max_rejection_ratio:.0%})."
        )
    return summary


def ensure_step_log_table(spark: Any, catalog: str, gold_schema: str) -> str:
    """Garante a tabela central de logs por etapa no Unity Catalog."""
    table_name = f"{catalog}.{gold_schema}.gold_pipeline_step_log"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{gold_schema}")
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        run_id STRING NOT NULL,
        logged_at_utc TIMESTAMP NOT NULL,
        stage STRING NOT NULL,
        step_name STRING NOT NULL,
        status STRING NOT NULL,
        records_in BIGINT,
        records_out BIGINT,
        records_rejected BIGINT,
        duration_ms BIGINT,
        error_type STRING,
        message STRING NOT NULL
    ) USING DELTA
    COMMENT 'Log detalhado por camada e etapa do pipeline, registrando volumes, descartes, tempos e eventuais falhas para diagnóstico.'
    """)
    return table_name


def record_step_log(
    spark: Any,
    catalog: str,
    gold_schema: str,
    *,
    run_id: str,
    stage: str,
    step_name: str,
    status: str,
    message: str,
    records_in: int | None = None,
    records_out: int | None = None,
    records_rejected: int | None = None,
    duration_ms: int | None = None,
    error_type: str | None = None,
) -> None:
    """Persiste um evento de auditoria/falha na tabela gold_pipeline_step_log do Unity Catalog."""
    from pyspark.sql import functions as F

    table_name = ensure_step_log_table(spark, catalog, gold_schema)
    schema = (
        "run_id STRING, stage STRING, step_name STRING, status STRING, "
        "records_in BIGINT, records_out BIGINT, records_rejected BIGINT, "
        "duration_ms BIGINT, error_type STRING, message STRING"
    )
    row = spark.createDataFrame(
        [(
            run_id or "manual",
            stage,
            step_name,
            status,
            records_in,
            records_out,
            records_rejected,
            duration_ms,
            error_type,
            sanitize_message(message),
        )],
        schema=schema,
    ).select(
        "run_id",
        F.current_timestamp().alias("logged_at_utc"),
        "stage",
        "step_name",
        "status",
        "records_in",
        "records_out",
        "records_rejected",
        "duration_ms",
        "error_type",
        "message",
    )
    row.write.format("delta").mode("append").saveAsTable(table_name)
