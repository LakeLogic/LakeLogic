"""What a document prints, as the contract's types read it, and fields a document may leave out
(docs/specs/unstructured-extraction-pipeline.md in LakeLogic SaaS, 2026-12-12)."""

import json

import pytest

from lakelogic.core.models import ExtractionConfig
from lakelogic.engines import llm

TO = {"provider": "xai", "model": "grok-4.5"}


@pytest.mark.parametrize(
    "printed,order,iso",
    [
        ("2026-11-02", None, "2026-11-02"),
        ("02 November 2026", None, "2026-11-02"),
        ("2nd Nov 2026", None, "2026-11-02"),
        ("November 2, 2026", None, "2026-11-02"),
        ("02November2026", None, "2026-11-02"),
        ("7-Sept-2026", None, "2026-09-07"),
        ("02/Nov/2026", None, "2026-11-02"),
        ("02/11/2026", "day_first", "2026-11-02"),
        ("02/11/2026", "month_first", "2026-02-11"),
        ("2.11.2026", "day_first", "2026-11-02"),
        ("02-11-2026 14:30", "day_first", "2026-11-02"),
        # One part above 12 settles it; both at most 12 does not, so the printed value stands.
        ("22/11/2026", None, "2026-11-22"),
        ("11/22/2026", None, "2026-11-22"),
        ("05/05/2026", None, "2026-05-05"),
        ("02/11/2026", None, "02/11/2026"),
        # Not a date the declared way round, or not certainly a date at all.
        ("11/22/2026", "day_first", "11/22/2026"),
        ("31/02/2026", "day_first", "31/02/2026"),
        ("02/11/26", "day_first", "02/11/26"),
        ("02 Nobember 2026", "day_first", "02 Nobember 2026"),
        ("INV-0211", "day_first", "INV-0211"),
    ],
)
def test_a_printed_date_is_read_as_iso_or_left_alone(printed, order, iso):
    assert llm._as_document_date(printed, "date", order) == iso
    assert llm._as_document_date(printed, "string", order) == printed
    assert llm._type_ok(llm._as_document_date(printed, "date", order), "date") is iso.startswith("2026-")


def test_a_timestamp_keeps_its_time():
    assert llm._as_document_date("02/11/2026 14:30", "timestamp", "day_first") == "2026-11-02 14:30"


def _cfg(escalate=None, **extra):
    def field(name, regex, ftype="string", **more):
        return {"name": name, "type": ftype, "extraction_task": "metadata", "extraction_examples": [regex], **more}

    return ExtractionConfig(
        provider="document",
        confidence={"enabled": True},
        **({"escalate": escalate} if escalate else {}),
        **extra,
        output_schema=[
            field("note_no", r"Note: (\S+)"),
            field("supplier", r"Supplier: ([^\n]+)"),
            field("total", r"Total: (\S+)", "decimal"),
            field("order_no", r"Order: (\S+)", required=False),
            field("order_date", r"Ordered: ([^\n]+)", "date", required=False),
        ],
    )


@pytest.fixture
def document(tmp_path):
    def write(text):
        path = tmp_path / "a.txt"
        path.write_text(text, encoding="utf-8")
        return str(path)

    return write


def _host(reply, seen=None):
    def call(messages, config):
        (seen if seen is not None else []).append(messages[-1]["content"])
        if isinstance(reply, Exception):
            raise reply
        return {
            "content": json.dumps(reply),
            "model": config.model,
            "provider": config.provider,
            "prompt_tokens": 1,
            "completion_tokens": 1,
            "cost_usd": 0.001,
        }

    return call


NO_ORDER = "Note: DN-1\nSupplier: Isan Wholesale\nTotal: 1,250.00"
SCORE = "_lakelogic_extraction_confidence"


def test_an_optional_field_the_document_leaves_out_is_empty_and_not_held_against_it(document):
    row = llm.extract_file(document(NO_ORDER), _cfg())[0]
    assert row[SCORE] == 1.0 and row["order_no"] is None and row["total"] == "1250.00"
    assert "order_no" not in json.loads(row["_lakelogic_field_confidence"])


def test_a_field_that_must_be_there_still_counts(document):
    row = llm.extract_file(document(NO_ORDER.replace("Total: 1,250.00", "")), _cfg())[0]
    assert row[SCORE] == 0.6667  # 2 of the 3 it must have; the order fields count neither way


def test_an_optional_value_that_is_not_a_date_still_counts(document):
    row = llm.extract_file(document(NO_ORDER + "\nOrdered: 02/11/2026"), _cfg())[0]
    assert row["order_date"] == "02/11/2026" and row[SCORE] == 0.75
    read = llm.extract_file(document(NO_ORDER + "\nOrdered: 02/11/2026"), _cfg(date_order="day_first"))[0]
    assert read["order_date"] == "2026-11-02" and read[SCORE] == 1.0


def test_a_document_nothing_was_read_from_scores_zero(document):
    assert llm.extract_file(document("another letter entirely"), _cfg())[0][SCORE] == 0.0


def test_the_model_is_asked_before_an_empty_field_is_taken_as_absent(document):
    seen = []
    same = {"note_no": "DN-1", "supplier": "Isan Wholesale", "total": "1,250.00"}
    row = llm.extract_file(document(NO_ORDER), _cfg(TO), call=_host(same, seen))[0]
    assert len(seen) == 1 and row[SCORE] == 1.0 and row["order_no"] is None
    # The order number is there, its label unreadable to the pattern: the model finds it.
    text = NO_ORDER + "\nP.O. 4711"
    row = llm.extract_file(document(text), _cfg(TO), call=_host({**same, "order_no": "4711"}))[0]
    assert row["order_no"] == "4711" and row[SCORE] == 1.0


def test_lakelogics_reading_is_excused_too_when_the_model_found_less(document):
    row = llm.extract_file(document(NO_ORDER), _cfg(TO), call=_host({"note_no": "DN-1"}))[0]
    assert row["_lakelogic_llm_provider"] == "document" and row[SCORE] == 1.0
    assert json.loads(row["_lakelogic_extraction_attempts"])[0]["confidence"] == 1.0


def test_without_the_models_answer_an_empty_field_stays_in_doubt(document):
    row = llm.extract_file(document(NO_ORDER), _cfg(TO), call=_host(RuntimeError("no credit")))[0]
    assert row[SCORE] == 0.6


def test_a_blurred_page_cannot_say_a_field_is_not_there(document, monkeypatch):
    real = llm.extract_rows

    def blurred(*a, **k):
        (one,) = real(*a, **k)
        one["_lakelogic_field_confidence"] = json.dumps(
            {"supplier": {"score": 0.5, "failed": "blurred page: not confirmed by a second reading"}}
        )
        return [one]

    monkeypatch.setattr(llm, "extract_rows", blurred)
    reply = {"note_no": "DN-1", "supplier": "Isan Wholesale", "total": "1,250.00"}
    assert llm.extract_file(document(NO_ORDER), _cfg(TO), call=_host(reply))[0][SCORE] < 0.9


def test_a_model_answering_in_iso_does_not_swap_day_and_month(document):
    text = "DN-1 from Isan Wholesale, 1,250.00, ordered 02/11/2026 as 4711"
    reply = {
        "note_no": "DN-1",
        "supplier": "Isan Wholesale",
        "total": "1,250.00",
        "order_no": "4711",
        "order_date": "2026-02-11",
    }
    row = llm.extract_file(document(text), _cfg(TO, date_order="day_first"), call=_host(reply))[0]
    assert row["order_date"] == "2026-11-02" and row[SCORE] == 1.0
    for said in ("02/11/2026", "2 November 2026"):
        row = llm.extract_file(
            document(text.replace("02/11/2026", said)),
            _cfg(TO, date_order="day_first"),
            call=_host({**reply, "order_date": said}),
        )[0]
        assert row["order_date"] == "2026-11-02" and row[SCORE] == 1.0


def test_a_wrong_order_is_refused(document):
    with pytest.raises(Exception, match="day_first"):
        llm.extract_file(document(NO_ORDER), _cfg(date_order="year_first"))


def test_the_pipeline_loads_a_printed_date_and_amount_as_their_types(tmp_path):
    from lakelogic import DataProcessor

    folder = tmp_path / "in"
    folder.mkdir()
    docx = pytest.importorskip("docx")
    for i, day in enumerate(("02 November 2026", "03/11/2026", "2026-11-04")):
        doc = docx.Document()
        doc.add_paragraph(f"Invoice No: INV-{i}")
        doc.add_paragraph(f"Dated: {day}")
        doc.add_paragraph("Total: 1,250.50")
        doc.save(folder / f"{i}.docx")

    def field(name, regex, ftype):
        return {"name": name, "type": ftype, "extraction_task": "metadata", "extraction_examples": [regex]}

    good = (
        DataProcessor(
            {
                "version": "1.0",
                "info": {"title": "t"},
                "source": {"type": "landing", "path": f"{folder.as_posix()}/*.docx", "format": "docx"},
                "extraction": {"provider": "document", "date_order": "day_first"},
                "model": {
                    "fields": [
                        field("no", r"Invoice No: (\S+)", "string"),
                        field("dated", r"Dated: ([^\n]+)", "date"),
                        field("total", r"Total: (\S+)", "decimal"),
                    ]
                },
            },
            engine="polars",
        )
        .run_source()
        .good
    )
    rows = sorted(good.to_dicts(), key=lambda r: r["no"])
    assert [str(r["dated"]) for r in rows] == ["2026-11-02", "2026-11-03", "2026-11-04"]
    assert all(float(r["total"]) == 1250.5 for r in rows)


def test_made_up_documents_print_dates_the_way_round_the_contract_reads_them():
    import random
    import re

    from lakelogic.core.synthetic_documents import _real_dates

    for first in (False, True):
        found = [
            re.findall(r"\d+", _real_dates("11/22/3333", random.Random(i), {"month_first": first})) for i in range(40)
        ]
        months = [int(f[0] if first else f[1]) for f in found]
        assert max(months) <= 12 and max(int(f[1] if first else f[0]) for f in found) > 12
