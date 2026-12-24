import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from src.config import Config
from src.medalhao_ingest import check_connectivity, collect_to_landing, entity_partition_dir


class FakeHttpClient:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None):
        self.calls.append((url, params))
        if not self.responses:
            raise AssertionError(f"Chamada inesperada: {url} {params}")
        return self.responses.pop(0)


class MedalhaoIngestTests(unittest.TestCase):
    def test_entity_partition_dir_uses_entity_and_year_month_day(self):
        path = entity_partition_dir(Path("/Volumes/workspace/ft_raw/landing"), "works", date(2026, 12, 24))
        self.assertEqual(
            path,
            Path("/Volumes/workspace/ft_raw/landing/works/year=2026/month=12/day=24"),
        )
        with self.assertRaises(ValueError):
            entity_partition_dir(Path("/tmp"), "desconhecida", date(2026, 12, 24))

    def test_check_connectivity_validates_both_apis(self):
        client = FakeHttpClient([
            {"meta": {"count": 1}, "results": [{"id": "W1"}]},
            [{"id": 1, "sigla": "N", "nome": "Norte"}],
        ])
        status = check_connectivity(client)
        self.assertEqual(status["openalex_status"], "ok")
        self.assertEqual(status["ibge_status"], "ok")
        self.assertEqual(status["ibge_regions_count"], "1")

    def test_collect_to_landing_partitions_entities_and_expands_100_authors(self):
        many_authors = [{"institutions": [{"id": "https://openalex.org/I9", "country_code": "US"}]}] * 100
        expanded_authors = [
            {"institutions": [{"id": "https://openalex.org/I1", "display_name": "USP", "country_code": "BR"}]}
        ]
        client = FakeHttpClient([
            # check_connectivity: OpenAlex + IBGE regioes
            {"meta": {"count": 1}, "results": [{"id": "W0"}]},
            [{"id": 3, "sigla": "SE", "nome": "Sudeste"}],
            # /works 2025 page 1
            {
                "meta": {"count": 500, "next_cursor": "c2"},
                "results": [
                    {
                        "id": "https://openalex.org/W1",
                        "display_name": "Artigo Teste",
                        "publication_year": 2025,
                        "publication_date": "2025-01-10",
                        "cited_by_count": 4,
                        "open_access": {"is_oa": True},
                        "primary_topic": {"id": "T1", "display_name": "AI"},
                        "authorships": many_authors,
                    }
                ],
            },
            # /works/W1 detail expansion
            {"id": "https://openalex.org/W1", "authorships": expanded_authors},
            # /institutions batch
            {
                "results": [
                    {
                        "id": "https://openalex.org/I1",
                        "display_name": "USP",
                        "country_code": "BR",
                        "geo": {"city": "São Paulo", "region": "São Paulo"},
                    }
                ]
            },
            # IBGE municipalities
            [
                {
                    "id": 3550308,
                    "nome": "São Paulo",
                    "regiao-imediata": {
                        "regiao-intermediaria": {
                            "UF": {"sigla": "SP", "nome": "São Paulo", "regiao": {"nome": "Sudeste"}}
                        }
                    },
                }
            ],
        ])

        with tempfile.TemporaryDirectory() as tmp:
            summary = collect_to_landing(
                Config(start_year=2025, end_year=2025, max_pages=1, per_page=10, interval=0),
                Path(tmp),
                date(2026, 12, 24),
                "run123456789",
                api_key="segredo-teste",
                client=client,
                min_ibge_municipalities=1,
            )

            self.assertEqual(summary["expanded_authorships"], 1)
            self.assertEqual(summary["counts"], {
                "works": 1,
                "institutions": 1,
                "municipalities": 1,
                "coverage_manifest": 1,
            })

            for entity in ("works", "institutions", "municipalities", "coverage_manifest"):
                expected_path = (
                    Path(tmp)
                    / entity
                    / "year=2026"
                    / "month=12"
                    / "day=24"
                    / f"{entity}_run123456789.json"
                )
                self.assertTrue(expected_path.exists(), f"Faltou arquivo {expected_path}")
                # Garante que nenhuma chave de API vazou nos arquivos salvos.
                self.assertNotIn("segredo-teste", expected_path.read_text(encoding="utf-8"))

            cov = json.loads(Path(summary["files"]["coverage_manifest"]).read_text(encoding="utf-8"))
            self.assertEqual(cov[0]["available"], 500)
            self.assertEqual(cov[0]["fetched"], 1)
            self.assertFalse(cov[0]["complete"])

    def test_more_pages_without_key_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                collect_to_landing(
                    Config(start_year=2025, end_year=2025, max_pages=2, per_page=10, interval=0),
                    Path(tmp),
                    date(2026, 12, 24),
                    "abc",
                    api_key="",
                )


if __name__ == "__main__":
    unittest.main()
