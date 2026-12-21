"""extraction.line_items: one row per item of a document, the document's own fields repeated.

Before it, a delivery note listing three items gave one row: two items were lost (2026-12-12)."""

import json

import pytest

from lakelogic.core.models import DataContract, ExtractionConfig
from lakelogic.engines import llm

NOTE = """Delivery note DN-1   Supplier: Acme
A-1  Gloves  20
B-2  Masks   5
C-3  Gowns   7"""

ITEMS = [{"code": "A-1", "qty": 20}, {"code": "B-2", "qty": 5}, {"code": "C-3", "qty": 7}]


def _cfg(**extra):
    base = dict(
        provider="xai",
        model="grok-4.5",
        text_column="text",
        output_schema=[
            {"name": "file_path", "type": "string"},
            {"name": "item_number", "type": "integer"},
            {"name": "note_no", "type": "string"},
            {"name": "code", "type": "string"},
            {"name": "qty", "type": "integer"},
        ],
        line_items={"fields": ["code", "qty"]},
    )
    return ExtractionConfig(**{**base, **extra})


def _call(reply, seen=None, tokens_out=50):
    def call(messages, config):
        if seen is not None:
            seen.append((messages, config))
        content = reply if isinstance(reply, str) else json.dumps(reply)
        return {"content": content, "prompt_tokens": 100, "completion_tokens": tokens_out, "cost_usd": 0.01}

    return call


def _rows(reply, cfg=None, **kw):
    return llm.extract_rows({"file_path": "a.pdf", "text": NOTE}, cfg or _cfg(), call=_call(reply, **kw))


def test_every_item_is_a_row_with_the_document_fields_repeated():
    rows = _rows({"note_no": "DN-1", "line_items": ITEMS})
    assert [(r["item_number"], r["note_no"], r["code"], r["qty"], r["file_path"]) for r in rows] == [
        (1, "DN-1", "A-1", 20, "a.pdf"),
        (2, "DN-1", "B-2", 5, "a.pdf"),
        (3, "DN-1", "C-3", 7, "a.pdf"),
    ]
    assert all(r["_lakelogic_extraction_confidence"] == 1.0 for r in rows)
    assert all("line_items" not in r for r in rows)


def test_the_document_cost_and_tokens_are_counted_once():
    rows = _rows({"note_no": "DN-1", "line_items": ITEMS})
    assert sum(r["_lakelogic_llm_cost_usd"] for r in rows) == 0.01
    assert sum(r["_lakelogic_llm_token_input"] for r in rows) == 100


def test_only_the_invented_item_scores_low():
    rows = _rows({"note_no": "DN-1", "line_items": [ITEMS[0], {"code": "Z-9", "qty": 5}]})
    assert [r["_lakelogic_extraction_confidence"] for r in rows] == [1.0, 0.3]


@pytest.mark.parametrize("reply", [{"note_no": "DN-1", "line_items": []}, {"note_no": "DN-1"}])
def test_a_document_without_items_keeps_one_row(reply):
    (row,) = _rows(reply)
    assert row["note_no"] == "DN-1"
    assert row["item_number"] is None and row["code"] is None


def test_one_item_given_beside_the_document_fields_is_still_an_item():
    (row,) = _rows({"note_no": "DN-1", "code": "A-1", "qty": 20})
    assert (row["item_number"], row["code"]) == (1, "A-1")


def test_the_prompt_separates_document_and_item_fields_and_never_asks_for_the_number():
    seen = []
    _rows({"line_items": ITEMS}, seen=seen)
    prompt = seen[0][0][-1]["content"]
    head, items = prompt.split("Fields of each item in line_items:")
    assert "- note_no" in head and "- code" not in head
    assert "- code" in items and "- qty" in items
    assert "item_number" not in prompt and "file_path" not in prompt


def test_a_long_list_gets_room_unless_the_contract_sets_a_limit():
    seen = []
    _rows({"line_items": ITEMS}, seen=seen)
    _rows({"line_items": ITEMS}, _cfg(max_tokens=500), seen=seen)
    assert [c.max_tokens for _, c in seen] == [llm._LINE_ITEMS_MAX_TOKENS, 500]


def test_a_cut_off_reply_is_an_error_that_says_what_to_change():
    (row,) = _rows('{"note_no": "DN-1", "line_items": [{"code":', _cfg(max_tokens=50), tokens_out=50)
    assert row["_lakelogic_extraction_confidence"] == 0.0
    assert row["_lakelogic_errors"] == (
        "Extraction error: the model's reply was cut off at 50 tokens; raise extraction.max_tokens"
    )
    (row,) = _rows("Sorry, I cannot.")
    assert row["_lakelogic_errors"] == "Extraction error: the model's reply was not a JSON object"


def test_the_single_row_function_and_pattern_readers_refuse_rather_than_drop_items():
    with pytest.raises(ValueError, match="extract_rows"):
        llm.extract_row({"text": NOTE}, _cfg(), call=_call({}))
    with pytest.raises(ValueError, match="needs a model"):
        llm.extract_rows({"text": NOTE}, _cfg(provider="regex"))
    with pytest.raises(ValueError, match="not in the output fields"):
        _rows({}, _cfg(line_items={"fields": ["sku"]}))


def test_a_contract_without_line_items_is_unchanged():
    cfg = _cfg(line_items=None)
    (row,) = llm.extract_rows({"text": NOTE}, cfg, call=_call({"note_no": "DN-1", "code": "A-1", "qty": 20}))
    assert row["code"] == "A-1"
    assert llm.extract_row({"text": NOTE}, cfg, call=_call({"note_no": "DN-1"}))["note_no"] == "DN-1"


def test_the_prompt_hash_changes_with_the_system_prompt_and_only_then():
    plain = _cfg(line_items=None)
    assert llm._instruction_hash(plain) == llm._prompt_hash(llm._fields_prompt(plain, ""))
    assert llm._instruction_hash(_cfg(line_items=None, system_prompt="A")) != llm._instruction_hash(
        _cfg(line_items=None, system_prompt="B")
    )


def _contract():
    return {
        "version": "1.0.0",
        "dataset": "notes",
        "source": {"type": "landing", "path": "notes/**/*.pdf", "format": "pdf"},
        "extraction": {
            "provider": "xai",
            "model": "grok-4.5",
            "text_column": "text",
            "line_items": {"fields": ["code", "qty"]},
        },
        "model": {
            "fields": [
                {"name": "file_path", "type": "string"},
                {"name": "item_number", "type": "integer"},
                {"name": "note_no", "type": "string"},
                {"name": "code", "type": "string"},
                {"name": "qty", "type": "integer"},
            ]
        },
    }


def test_a_batch_returns_every_item_and_the_cost_cap_counts_documents(monkeypatch):
    contract = DataContract(**_contract())
    contract.extraction.output_schema = list(contract.model.fields)
    contract.extraction.max_cost_per_run = 0.015
    monkeypatch.setitem(llm._PROVIDER_INIT, "xai", lambda cfg: object())
    reply = {"note_no": "DN-1", "line_items": ITEMS, "_lakelogic_llm_cost_usd": 0.01}
    monkeypatch.setitem(llm._PROVIDER_EXTRACT, "xai", lambda client, cfg, prompt, system: dict(reply))
    rows = llm.extract_batch([{"file_path": f"{n}.pdf", "text": NOTE} for n in "abc"], contract)
    # Two documents reach the cap, three rows each. The third is not read, and its row says so.
    assert [(r["file_path"], r.get("item_number")) for r in rows] == [
        (f, n) for f in ("a.pdf", "b.pdf") for n in (1, 2, 3)
    ] + [("c.pdf", None)]
    assert "spending limit" in rows[-1]["_lakelogic_errors"]
    assert rows[-1]["_lakelogic_extraction_confidence"] == 0.0


def test_a_field_first_found_after_a_hundred_documents_does_not_crash_the_run():
    import polars as pl

    from lakelogic.core.extraction import _rows_to_frame

    rows = [{"a": 1, "b": None}] * 150 + [{"a": 2.5, "b": "x", "_lakelogic_errors": "late"}]
    frame = _rows_to_frame(rows, pl.DataFrame({"a": [1]}))
    assert frame.tail(1).to_dicts() == [{"a": 2.5, "b": "x", "_lakelogic_errors": "late"}]


def test_a_photo_is_read_by_the_shared_reader_by_default(monkeypatch):
    from types import SimpleNamespace

    import lakelogic.core.text_extraction as te

    monkeypatch.setattr(te, "extract_text", lambda p: SimpleNamespace(as_plain_text=lambda: f"read {p}"))
    assert llm._preprocess_image("a.png", {}) == "read a.png"
    assert llm._preprocess_image("a.png", {"engine": "rapidocr"}) == "read a.png"


@pytest.mark.parametrize("engine", ["polars", "spark"])
def test_every_item_reaches_the_bronze_output(tmp_path, monkeypatch, engine):
    """The whole pipeline, not only extract_rows: three items and one empty note give four rows."""
    from lakelogic import DataProcessor

    if engine == "spark":
        pytest.importorskip("pyspark")
    for name in ("full", "none"):
        (tmp_path / f"{name}.pdf").write_bytes(b"%PDF-1.4 fake")
    texts = {"full": NOTE, "none": "Delivery note DN-2   Supplier: Acme"}
    monkeypatch.setitem(
        llm._PREPROCESSORS, "pdf", lambda path, opts: next(t for n, t in texts.items() if n in str(path))
    )

    def fake(client, cfg, prompt, system=None):
        full = "DN-1" in prompt
        return {
            "note_no": "DN-1" if full else "DN-2",
            "line_items": [dict(i) for i in ITEMS] if full else [],
            "_lakelogic_llm_cost_usd": 0.01,
            "_lakelogic_llm_token_input": 100,
        }

    monkeypatch.setitem(llm._PROVIDER_EXTRACT, "xai", fake)
    monkeypatch.setitem(llm._PROVIDER_INIT, "xai", lambda cfg: object())
    doc = _contract()
    doc["source"]["path"] = str(tmp_path / "*.pdf")
    doc["extraction"].update(
        text_column="document_text",
        preprocessing={"content_type": "pdf", "file_column": "file_path", "text_output_column": "document_text"},
    )
    result = DataProcessor(DataContract(**doc), engine=engine).run_source()
    good = result.good
    rows = good.toPandas().astype(object).to_dict("records") if engine == "spark" else good.to_dicts()
    full = sorted((r for r in rows if r["note_no"] == "DN-1"), key=lambda r: int(r["item_number"]))
    assert [(int(r["item_number"]), r["code"], int(r["qty"])) for r in full] == [
        (1, "A-1", 20),
        (2, "B-2", 5),
        (3, "C-3", 7),
    ]
    assert len([r for r in rows if r["note_no"] == "DN-2"]) == 1
    assert sum(float(r["_lakelogic_llm_cost_usd"]) for r in rows) == pytest.approx(0.02)


@pytest.mark.parametrize(
    "order,answered,kept",
    [
        ("day_first", "2026-04-12", "2026-12-04"),  # swapped by the model: put back
        ("day_first", "2026-12-04", "2026-12-04"),
        ("day_first", "04/12/2026", "2026-12-04"),
        ("month_first", "2026-12-04", "2026-04-12"),
        (None, "2026-04-12", "2026-04-12"),  # no order said: nothing to correct it with
    ],
)
def test_a_document_with_items_keeps_its_dates_the_way_round_the_contract_says(order, answered, kept):
    """A delivery date swapped at full confidence on an invoice read with its lines (2026-12-14)."""
    config = ExtractionConfig(
        provider="bedrock",
        model="m",
        text_column="text",
        **({"date_order": order} if order else {}),
        line_items={"fields": ["sku", "due"], "number_column": "item_number"},
        output_schema=[
            {"name": "invoice_date", "type": "date"},
            {"name": "sku", "type": "string"},
            {"name": "due", "type": "date"},
        ],
    )
    answer = {"invoice_date": answered, "line_items": [{"sku": "A1", "due": answered}, {"sku": "B2", "due": None}]}
    rows = llm.extract_rows({"text": "Date 04/12/2026 A1 B2"}, config, call=_call(answer))
    assert [(r["invoice_date"], r["due"]) for r in rows] == [(kept, kept), (kept, None)]


def test_a_sized_decimal_is_checked_as_a_number():
    from lakelogic.engines.llm import _type_ok

    assert _type_ok("1,250.00", "decimal(18,2)")
    assert not _type_ok("see attached", "decimal(18,2)")
