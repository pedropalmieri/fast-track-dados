"""Coleta para a camada Landing no Volume, separada por entidade e data de extração."""

import hashlib
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

from src.config import Config
from src.extract import IBGE, OPENALEX, save_json
from src.http_client import HttpClient
from src.pipeline_logging import (
    ApiContractError,
    PipelineLogger,
    validate_ibge_municipalities,
    validate_openalex_institutions_page,
    validate_openalex_works_page,
)

IBGE_REGIOES = "https://servicodados.ibge.gov.br/api/v1/localidades/regioes"
ENTITIES = ("works", "institutions", "municipalities", "coverage_manifest")


def entity_partition_dir(landing_root: Path, entity: str, extract_date: date) -> Path:
    """Monto o caminho por entidade e ano/mês/dia para rastrear de qual extração veio cada JSON."""
    if entity not in ENTITIES:
        raise ValueError(f"Entidade desconhecida: {entity}")
    return (
        landing_root
        / entity
        / f"year={extract_date.year:04d}"
        / f"month={extract_date.month:02d}"
        / f"day={extract_date.day:02d}"
    )


def check_connectivity(client: HttpClient) -> dict[str, str]:
    """Testo antes se OpenAlex e IBGE respondem em HTTPS (443) para falhar cedo se houver bloqueio de rede."""
    openalex_probe = client.get(f"{OPENALEX}/works", {"per_page": 1, "select": "id"})
    if not isinstance(openalex_probe, dict) or "meta" not in openalex_probe:
        raise ValueError("Resposta inesperada ao testar conectividade com o OpenAlex.")
    ibge_probe = client.get(IBGE_REGIOES)
    if not isinstance(ibge_probe, list) or not ibge_probe:
        raise ValueError("Resposta inesperada ao testar conectividade com o IBGE.")
    return {
        "openalex_status": "ok",
        "ibge_status": "ok",
        "ibge_regions_count": str(len(ibge_probe)),
    }


def collect_to_landing(
    config: Config,
    landing_root: Path,
    extract_date: date,
    run_id: str,
    *,
    api_key: str | None = None,
    client: HttpClient | None = None,
    min_ibge_municipalities: int = 5500,
) -> dict:
    """Coleta OpenAlex e IBGE reaproveitando o cliente HTTP e grava os JSONs brutos na Landing."""
    resolved_key = api_key if api_key is not None else os.getenv("OPENALEX_API_KEY")
    # Conferi os limites antes de chamar a API para não gastar requisições com período inválido.
    if not 1900 <= config.start_year <= config.end_year < date.today().year:
        raise ValueError("Informe anos completos, entre 1900 e o ano anterior.")
    if config.max_pages < 1 or not 1 <= config.per_page <= 100 or config.interval < 0:
        raise ValueError("Páginas >= 1, tamanho entre 1 e 100 e intervalo >= 0.")
    if config.max_pages > 1 and not resolved_key:
        raise ValueError("Mais de uma página exige OPENALEX_API_KEY configurada com segurança.")

    log = PipelineLogger("ingestao", run_id)
    http = client or HttpClient(config.interval)
    with log.step("connectivity_check", "Validando conectividade HTTPS (porta 443) nas APIs.") as m:
        connectivity = check_connectivity(http)
        m.update(connectivity)
    auth = {"api_key": resolved_key} if resolved_key else {}

    works: list[dict] = []
    coverage: list[dict] = []
    with log.step("extract_openalex_works", f"Coletando trabalhos OpenAlex ({config.start_year}-{config.end_year}).") as m:
        for year in range(config.start_year, config.end_year + 1):
            cursor = "*"
            fetched = 0
            total = None
            for _ in range(config.max_pages):
                page = http.get(
                    f"{OPENALEX}/works",
                    {
                        **auth,
                        "filter": f"institutions.country_code:br,publication_year:{year}",
                        "sort": "publication_date:asc",
                        "per_page": config.per_page,
                        "cursor": cursor,
                        "select": (
                            "id,display_name,publication_year,publication_date,"
                            "cited_by_count,open_access,primary_topic,authorships"
                        ),
                    },
                )
                total = validate_openalex_works_page(page)
                works.extend(page["results"])
                fetched += len(page["results"])
                cursor = page["meta"].get("next_cursor")
                if not cursor or not page["results"] or fetched >= total:
                    break
            coverage.append(
                {
                    "year": year,
                    "available": total,
                    "fetched": fetched,
                    "complete": fetched >= total,
                }
            )
        if not works:
            raise ApiContractError("Nenhum trabalho retornado; a ingestão foi interrompida.")
        m["works_collected"] = len(works)

    # Consulto o registro individual quando a listagem bate 100 autores: a afiliação brasileira pode vir depois.
    expanded = 0
    with log.step("expand_truncated_authorships", "Verificando trabalhos com 100+ autores.") as m:
        for work in works:
            if len(work.get("authorships", [])) >= 100:
                work_id = work["id"].rsplit("/", 1)[-1]
                detail = http.get(f"{OPENALEX}/works/{work_id}", auth)
                if not isinstance(detail, dict) or not isinstance(detail.get("authorships"), list):
                    raise ApiContractError(f"Detalhe do trabalho {work_id} sem lista de authorships.")
                work["authorships"] = detail["authorships"]
                expanded += 1
        m["expanded_authorships"] = expanded

    institution_ids = sorted(
        {
            inst["id"].rsplit("/", 1)[-1]
            for work in works
            for authorship in work.get("authorships", [])
            for inst in authorship.get("institutions", [])
            if inst.get("country_code") == "BR" and inst.get("id")
        }
    )
    institutions: list[dict] = []
    with log.step("extract_openalex_institutions", "Buscando localização das instituições brasileiras.") as m:
        for offset in range(0, len(institution_ids), 50):
            batch = institution_ids[offset : offset + 50]
            page = http.get(
                f"{OPENALEX}/institutions",
                {
                    **auth,
                    "filter": "openalex_id:" + "|".join(batch),
                    "per_page": 50,
                    "select": "id,display_name,country_code,geo",
                },
            )
            institutions.extend(validate_openalex_institutions_page(page))
        m["requested_institutions"] = len(institution_ids)
        m["returned_institutions"] = len(institutions)
        if len(institutions) < len(institution_ids):
            log.emit(
                "extract_openalex_institutions",
                "WARNING",
                f"Retornadas {len(institutions)} de {len(institution_ids)} instituições solicitadas.",
                level="WARNING",
            )

    with log.step("extract_ibge_municipalities", "Coletando tabela oficial de municípios do IBGE.") as m:
        municipalities = validate_ibge_municipalities(
            http.get(IBGE),
            min_expected=min_ibge_municipalities,
        )
        m["municipalities_collected"] = len(municipalities)

    collected_at = datetime.now(timezone.utc).isoformat()
    coverage_records = [
        {
            "run_id": run_id,
            "extract_date": extract_date.isoformat(),
            "collected_at_utc": collected_at,
            "start_year": config.start_year,
            "end_year": config.end_year,
            "selection": "publication_date:asc; páginas limitadas por ano; recorte não probabilístico",
            "expanded_authorships": expanded,
            "requested_institutions": len(institution_ids),
            "returned_institutions": len(institutions),
            **entry,
        }
        for entry in coverage
    ]

    payloads = {
        "works": works,
        "institutions": institutions,
        "municipalities": municipalities,
        "coverage_manifest": coverage_records,
    }
    written_files: dict[str, str] = {}
    checksums: dict[str, str] = {}
    with log.step("write_landing_json", "Gravando e conferindo integridade dos JSONs na Landing.") as m:
        for entity, records in payloads.items():
            target_dir = entity_partition_dir(landing_root, entity, extract_date)
            target_file = target_dir / f"{entity}_{run_id}.json"
            save_json(target_file, records)
            # Releio o JSON gravado para garantir que o arquivo não ficou vazio ou truncado no Volume.
            reloaded = json.loads(target_file.read_text(encoding="utf-8"))
            if len(reloaded) != len(records):
                raise IOError(f"Arquivo gravado na Landing com contagem divergente: {entity}.")
            written_files[entity] = str(target_file)
            checksums[entity] = hashlib.sha256(target_file.read_bytes()).hexdigest()
        m["files_written"] = len(written_files)

    return {
        "run_id": run_id,
        "extract_date": extract_date.isoformat(),
        "collected_at_utc": collected_at,
        "connectivity": connectivity,
        "start_year": config.start_year,
        "end_year": config.end_year,
        "counts": {entity: len(records) for entity, records in payloads.items()},
        "expanded_authorships": expanded,
        "files": written_files,
        "sha256": checksums,
    }
