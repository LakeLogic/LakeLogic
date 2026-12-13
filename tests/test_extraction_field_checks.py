"""E8 field checks: each extracted field scored against the document's own text, with no model
(docs/specs/unstructured-extraction-pipeline.md in LakeLogic SaaS). Before 2026-12-12 the
default counted non-empty fields, so a wrong value scored like a right one."""

import json
from types import SimpleNamespace

import pytest

from lakelogic.core.models import ExtractionConfig
from lakelogic.engines import llm

PAGE = """ACME Fund Services Ltd - Capital Call Notice
Fund: Northbridge Growth III LP     Notice date: 3 Nov 2026
Investor: Harbour Pension Trust     Commitment: GBP 5,000,000
Amount due: GBP 412,500.00   Due by: 17 November 2026"""


def _cfg(**extra):
    return ExtractionConfig(
        provider="xai",
        model="grok-4.3",
        text_column="text",
        output_schema=[
            {"name": "investor", "type": "string", "nullable": False},
            {"name": "amount_due", "type": "double", "nullable": False},
            {"name": "due_date", "type": "date", "nullable": False},
            {"name": "reference", "type": "string", "nullable": True},
        ],
        **extra,
    )


GOOD = {"investor": "Harbour Pension Trust", "amount_due": 412500, "due_date": "2026-11-17"}


def test_values_printed_on_the_page_pass_in_any_format():
    checks = llm.field_checks(GOOD, _cfg(), PAGE)
    assert {k: v["score"] for k, v in checks.items()} == {"investor": 1.0, "amount_due": 1.0, "due_date": 1.0}


def test_an_invented_value_scores_low_and_says_why():
    checks = llm.field_checks({**GOOD, "amount_due": 415000}, _cfg(), PAGE)
    assert checks["amount_due"] == {"score": 0.3, "failed": "not found in document"}


def test_a_value_of_the_wrong_type_scores_zero():
    checks = llm.field_checks({**GOOD, "due_date": "soon"}, _cfg(), PAGE)
    assert checks["due_date"]["failed"] == "type"


def test_a_missing_required_field_scores_zero_and_an_optional_one_is_not_scored():
    checks = llm.field_checks({k: v for k, v in GOOD.items() if k != "investor"}, _cfg(), PAGE)
    assert checks["investor"] == {"score": 0.0, "failed": "missing"}
    assert "reference" not in checks


def test_no_text_to_compare_skips_only_the_present_check():
    checks = llm.field_checks({**GOOD, "amount_due": 415000}, _cfg(), None)
    assert checks["amount_due"]["score"] == 1.0


@pytest.mark.parametrize("printed", ["17/11/2026", "2026-11-17", "17 Nov 2026", "November 17, 2026"])
def test_dates_are_found_however_they_are_printed(printed):
    assert llm._value_on_page("2026-11-17", f"Due by: {printed}")


class _Chat:
    def __init__(self, reply):
        self.reply = reply
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    def _create(self, **kwargs):
        return SimpleNamespace(
            model="grok-4.3",
            choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(self.reply)))],
            usage=SimpleNamespace(prompt_tokens=10, completion_tokens=5),
        )


def test_row_confidence_is_the_weakest_field_and_each_field_is_recorded():
    out = llm.extract_row({"text": PAGE}, _cfg(), client=_Chat({**GOOD, "amount_due": 415000}))
    assert out["_lakelogic_extraction_confidence"] == 0.3
    per_field = json.loads(out["_lakelogic_field_confidence"])
    assert per_field["amount_due"]["failed"] == "not found in document"
    assert per_field["investor"]["score"] == 1.0


def test_a_clean_answer_scores_one():
    out = llm.extract_row({"text": PAGE}, _cfg(), client=_Chat(GOOD))
    assert out["_lakelogic_extraction_confidence"] == 1.0


def test_an_explicit_method_is_still_honoured():
    cfg = _cfg(confidence={"method": "field_completeness"})
    out = llm.extract_row({"text": PAGE}, cfg, client=_Chat({**GOOD, "amount_due": 415000}))
    assert out["_lakelogic_extraction_confidence"] == 1.0  # it counts; that is what it was asked


def test_quality_and_cost_columns_reach_the_bronze_output(tmp_path, monkeypatch):
    """E8: every row carries its confidence, per-field confidence, model and cost through a full
    run_source - not only from extract_row."""
    from lakelogic import DataProcessor
    from lakelogic.core.models import DataContract

    for i in (1, 2):
        (tmp_path / f"inv{i}.pdf").write_bytes(b"%PDF-1.4 fake")
    monkeypatch.setitem(
        llm._PREPROCESSORS, "pdf", lambda path, opts: f"Invoice number: INV-{path[-5]}\nTotal: GBP 1{path[-5]}.50"
    )

    def fake_extract(client, config, prompt, system_prompt=None):
        n = prompt.split("INV-")[1][0]
        total = 99.0 if n == "2" else float(f"1{n}.50")  # INV-2's total is invented
        return {
            "invoice_number": f"INV-{n}",
            "total": total,
            "_lakelogic_llm_provider": "xai",
            "_lakelogic_llm_model": "grok-4.3",
            "_lakelogic_llm_cost_usd": 0.001,
            "_lakelogic_llm_token_input": 10,
            "_lakelogic_llm_token_output": 5,
        }

    monkeypatch.setitem(llm._PROVIDER_EXTRACT, "xai", fake_extract)
    monkeypatch.setitem(llm._PROVIDER_INIT, "xai", lambda cfg: object())
    contract = DataContract(
        **{
            "version": "1.0.0",
            "dataset": "bronze_invoices",
            "source": {"type": "landing", "path": str(tmp_path / "*.pdf"), "format": "pdf"},
            "extraction": {
                "provider": "xai",
                "model": "grok-4.3",
                "preprocessing": {
                    "content_type": "pdf",
                    "file_column": "file_path",
                    "text_output_column": "document_text",
                },
                "text_column": "document_text",
            },
            "model": {
                "fields": [
                    {"name": "file_path", "type": "string"},
                    {"name": "invoice_number", "type": "string", "nullable": False},
                    {"name": "total", "type": "decimal", "nullable": False},
                ]
            },
        }
    )
    result = DataProcessor(contract, engine="polars").run_source()
    rows = {r["invoice_number"]: r for r in [*result.good.to_dicts(), *result.bad.to_dicts()]}
    assert set(rows) == {"INV-1", "INV-2"}
    for col in (
        "_lakelogic_extraction_confidence",
        "_lakelogic_field_confidence",
        "_lakelogic_llm_model",
        "_lakelogic_llm_cost_usd",
        "_lakelogic_llm_token_input",
    ):
        assert col in rows["INV-1"], col
    assert rows["INV-1"]["_lakelogic_extraction_confidence"] == 1.0, rows["INV-1"]["_lakelogic_field_confidence"]
    assert rows["INV-2"]["_lakelogic_extraction_confidence"] == 0.3
    assert json.loads(rows["INV-2"]["_lakelogic_field_confidence"])["total"]["failed"] == "not found in document"


def test_a_host_transport_is_parsed_scored_and_recorded_like_a_client():
    """SaaS passes its own gateway as ``call``: Core still builds the instruction, reads the
    answer, scores it and writes the lineage columns."""
    seen = {}

    def call(messages, config):
        seen["messages"] = messages
        return {
            "content": "```json\n" + json.dumps(GOOD) + "\n```",
            "model": "grok-4.3",
            "provider": "xai",
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "cost_usd": 0.0002,
        }

    out = llm.extract_row({"text": PAGE}, _cfg(response_format="json"), call=call)
    assert "Harbour Pension Trust" in seen["messages"][-1]["content"]
    assert "JSON object" in seen["messages"][-1]["content"]
    assert out["investor"] == "Harbour Pension Trust"
    assert out["_lakelogic_extraction_confidence"] == 1.0
    assert out["_lakelogic_llm_model"] == "grok-4.3" and out["_lakelogic_llm_token_input"] == 100
    assert out["_lakelogic_llm_cost_usd"] == 0.0002
