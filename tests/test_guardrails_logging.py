import unittest

from src.pipeline_logging import (
    ApiContractError,
    DataQualityGuardrailError,
    PipelineLogger,
    check_rejection_threshold,
    sanitize_message,
    validate_ibge_municipalities,
    validate_openalex_institutions_page,
    validate_openalex_works_page,
)


class GuardrailsLoggingTests(unittest.TestCase):
    def test_sanitize_message_masks_secrets(self):
        cleaned = sanitize_message("Erro em https://api.openalex.org/works?api_key=SEGREDO123&per_page=10")
        self.assertNotIn("SEGREDO123", cleaned)
        self.assertIn("api_key=***", cleaned)

    def test_pipeline_logger_tracks_success_and_error_steps(self):
        log = PipelineLogger("silver", "run-test")
        with log.step("dedup_works") as metrics:
            metrics["rows"] = 300
        self.assertEqual(log.events[0]["status"], "STARTED")
        self.assertEqual(log.events[1]["status"], "SUCCESS")
        self.assertEqual(log.events[1]["metrics"]["rows"], 300)

        with self.assertRaises(RuntimeError):
            with log.step("falha_simulada"):
                raise RuntimeError("falha com token=abc999")
        failed_event = log.events[-1]
        self.assertEqual(failed_event["status"], "FAILED")
        self.assertEqual(failed_event["error_type"], "RuntimeError")
        self.assertNotIn("abc999", failed_event["message"])

    def test_openalex_contract_guardrails_reject_schema_drift(self):
        count = validate_openalex_works_page({
            "meta": {"count": 10},
            "results": [{"id": "https://openalex.org/W1", "authorships": []}],
        })
        self.assertEqual(count, 10)

        with self.assertRaises(ApiContractError):
            validate_openalex_works_page({"meta": {}, "results": []})
        with self.assertRaises(ApiContractError):
            validate_openalex_works_page({"meta": {"count": 1}, "results": [{"id": "W1"}]})
        with self.assertRaises(ApiContractError):
            validate_openalex_institutions_page({"results": [{"display_name": "Sem ID"}]})

    def test_ibge_contract_guardrail_rejects_truncated_or_changed_hierarchy(self):
        valid_item = {
            "id": 3550308,
            "nome": "São Paulo",
            "regiao-imediata": {
                "regiao-intermediaria": {
                    "UF": {"sigla": "SP", "nome": "São Paulo", "regiao": {"nome": "Sudeste"}}
                }
            },
        }
        self.assertEqual(len(validate_ibge_municipalities([valid_item], min_expected=1)), 1)

        with self.assertRaises(ApiContractError):
            validate_ibge_municipalities([valid_item], min_expected=5500)
        with self.assertRaises(ApiContractError):
            validate_ibge_municipalities([{"id": 1, "nome": "Sem hierarquia"}], min_expected=1)

    def test_rejection_threshold_guardrail(self):
        ok = check_rejection_threshold("works", records_in=100, records_out=95, max_rejection_ratio=0.20)
        self.assertEqual(ok["records_rejected"], 5)

        with self.assertRaises(DataQualityGuardrailError):
            check_rejection_threshold("works", records_in=100, records_out=70, max_rejection_ratio=0.20)
        with self.assertRaises(DataQualityGuardrailError):
            check_rejection_threshold("works", records_in=0, records_out=0)


if __name__ == "__main__":
    unittest.main()
