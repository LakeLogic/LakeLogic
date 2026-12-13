"""LakeLogic reads every document first; a model reads only what it read badly, and SEES a scan
or photo (docs/specs/unstructured-extraction-pipeline.md in LakeLogic SaaS, 2026-12-12)."""

import json
from types import SimpleNamespace

import pytest

from lakelogic.core.models import ExtractionConfig
from lakelogic.engines import llm

GOOD = "Invoice No: INV-1\nSupplier: Isan Wholesale\nTotal: 31,994.97\nDate: 22/11/2026"
BLURRED = "Inv0ice No: INV-2\nSupp"


def _cfg(escalate=None, **extra):
    def pattern(name, regex, ftype="string"):
        return {"name": name, "type": ftype, "extraction_task": "metadata", "extraction_examples": [regex]}

    return ExtractionConfig(
        provider="document",
        **({"escalate": escalate} if escalate else {}),
        **extra,
        output_schema=[
            {"name": "file_path", "type": "string"},
            pattern("invoice_no", r"Invoice No: (\S+)"),
            pattern("supplier", r"Supplier: ([^\n]+)"),
            pattern("total", r"Total: (\S+)", "decimal"),
            pattern("invoice_date", r"Date: (\S+)"),
        ],
    )


TO = {"provider": "xai", "model": "grok-4.5"}


@pytest.fixture
def document(tmp_path):
    def write(text, name="a.txt"):
        path = tmp_path / name
        path.write_text(text, encoding="utf-8")
        return str(path)

    return write


def _host(reply, seen, cost=0.002):
    def call(messages, config):
        seen.append(messages[-1]["content"])
        if isinstance(reply, Exception):
            raise reply
        return {
            "content": json.dumps(reply),
            "model": config.model,
            "provider": config.provider,
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "cost_usd": cost,
        }

    return call


def test_a_document_read_well_never_reaches_the_model(document):
    seen = []
    row = llm.extract_file(document(GOOD), _cfg(TO), call=_host({}, seen))[0]
    assert seen == []
    assert row["_lakelogic_extraction_confidence"] == 1.0 and row["_lakelogic_llm_provider"] == "document"
    assert json.loads(row["_lakelogic_extraction_attempts"]) == [{"reader": "document", "confidence": 1.0}]


def test_a_document_read_badly_is_read_by_the_model_and_both_readings_are_recorded(document):
    seen, path = [], document(BLURRED)
    reply = {"invoice_no": "INV-2", "supplier": None, "total": None, "invoice_date": None}
    row = llm.extract_file(path, _cfg(TO), call=_host(reply, seen))[0]
    assert len(seen) == 1 and "exactly as the document prints it" in seen[0]
    assert row["invoice_no"] == "INV-2" and row["file_path"] == path
    assert row["_lakelogic_llm_provider"] == "xai" and row["_lakelogic_llm_cost_usd"] == 0.002
    tries = json.loads(row["_lakelogic_extraction_attempts"])
    assert [t["reader"] for t in tries] == ["document", "xai/grok-4.5"]
    # Still below the bar: one field of four. The contract's quality rule quarantines it.
    assert row["_lakelogic_extraction_confidence"] == 0.25


def test_values_keep_the_shape_the_patterns_give(document):
    """One column of one batch must not hold both 31994.97 (a number) and "31,994.97" (text)."""
    text = "Nr INV-3 from Isan Wholesale, sum 31,994.97, on 22/11/2026"
    reply = {"invoice_no": "INV-3", "supplier": "Isan Wholesale", "total": 31994.97, "invoice_date": "22/11/2026"}
    row = llm.extract_file(document(text), _cfg(TO), call=_host(reply, []))[0]
    assert row["total"] == "31994.97" and row["invoice_date"] == "22/11/2026"
    assert row["_lakelogic_extraction_confidence"] == 1.0


def test_a_list_for_a_one_value_field_becomes_its_first_item(document):
    """One row per document: the model must not lose to OCR for naming every item."""
    text, seen = "Nr INV-3 from Isan Wholesale, sums 10.50 and 20.00, on 22/11/2026", []
    reply = {"invoice_no": "INV-3", "supplier": ["Isan Wholesale"], "total": [10.50, 20.00], "invoice_date": []}
    row = llm.extract_file(document(text), _cfg(TO), call=_host(reply, seen))[0]
    assert row["total"] == "10.5" and row["supplier"] == "Isan Wholesale" and row["invoice_date"] is None
    assert row["_lakelogic_llm_provider"] == "xai" and row["_lakelogic_extraction_confidence"] == 0.75
    assert "FIRST item" in seen[0]


def test_an_invented_value_does_not_raise_the_confidence(document):
    reply = {"invoice_no": "INV-2", "supplier": "Made Up Ltd", "total": 999, "invoice_date": None}
    row = llm.extract_file(document(BLURRED), _cfg(TO), call=_host(reply, []))[0]
    assert row["_lakelogic_extraction_confidence"] == 0.25
    assert json.loads(row["_lakelogic_field_confidence"])["supplier"]["failed"] == "not found in document"


def test_the_better_reading_is_kept_and_the_cost_stays(document):
    half = "Invoice No: INV-4\nSupplier: Isan Wholesale"
    row = llm.extract_file(document(half), _cfg(TO), call=_host({"invoice_no": "INV-4"}, []))[0]
    assert row["supplier"] == "Isan Wholesale" and row["_lakelogic_llm_provider"] == "document"
    assert row["_lakelogic_llm_cost_usd"] == 0.002


def test_a_failed_model_call_keeps_lakelogics_reading_and_says_why(document):
    row = llm.extract_file(document("Invoice No: INV-5"), _cfg(TO), call=_host(RuntimeError("no credit"), []))[0]
    assert row["invoice_no"] == "INV-5"
    assert json.loads(row["_lakelogic_extraction_attempts"])[1] == {"reader": "xai/grok-4.5", "error": "no credit"}


def test_a_contract_that_does_not_ask_keeps_its_columns(document):
    row = llm.extract_file(document(GOOD), _cfg())[0]
    assert not {"_lakelogic_extraction_confidence", "_lakelogic_extraction_attempts", llm._READ_TEXT} & set(row)
    scored = llm.extract_file(document(BLURRED), _cfg(confidence={"enabled": True}))[0]
    assert scored["_lakelogic_extraction_confidence"] == 0.25  # the misread label is still matched


@pytest.mark.parametrize(
    "escalate, message",
    [
        ({"provider": "document", "model": "x"}, "model provider"),
        ({"provider": "xai", "model": "auto"}, "model is required"),
        ({**TO, "below_confidence": 1.5}, "below_confidence|less than or equal"),
    ],
)
def test_a_wrong_block_is_refused(document, escalate, message):
    with pytest.raises(Exception, match=message):
        llm.extract_file(document(GOOD), _cfg(escalate))


# ── the model sees the scan ──────────────────────────────────────────────────


@pytest.fixture
def photo(tmp_path):
    image = pytest.importorskip("PIL.Image")
    path = tmp_path / "photo.png"
    image.new("RGB", (3000, 1500), "white").save(path)
    return str(path)


def _model(**extra):
    return ExtractionConfig(
        provider="xai",
        model="grok-4.5",
        text_column="document_text",
        output_schema=[{"name": "total", "type": "decimal"}],
        **extra,
    )


def test_a_photo_is_sent_as_a_picture_and_scored_without_the_ocr_text(photo):
    seen = []
    row = {"file_path": photo, "document_text": "T0ta1 gar8led"}
    out = llm.extract_row(row, _model(send="auto"), call=_host({"total": 12.5}, seen))
    parts = seen[0]
    assert [p["type"] for p in parts] == ["text", "image_url"]
    assert parts[1]["image_url"]["url"].startswith("data:image/jpeg;base64,")
    assert out["_lakelogic_extraction_confidence"] == 1.0  # not "invented": the OCR text is what failed
    assert llm.DOCUMENT_PICTURES not in out


def test_text_is_sent_unless_the_contract_asks_and_to_a_provider_without_pictures(photo):
    for config in (_model(), _model(send="auto").model_copy(update={"provider": "deepseek"})):
        seen = []
        llm.extract_row({"file_path": photo, "document_text": "Total 12.5"}, config, call=_host({"total": 12.5}, seen))
        assert isinstance(seen[0], str)


def test_a_model_that_refuses_the_picture_is_sent_the_text(photo):
    seen = []

    def call(messages, config):
        seen.append(messages[-1]["content"])
        if isinstance(messages[-1]["content"], list):
            raise RuntimeError("this model does not support image input")
        return {"content": '{"total": 12.5}'}

    out = llm.extract_row({"file_path": photo, "document_text": "Total 12.5"}, _model(send="auto"), call=call)
    assert out["total"] == 12.5 and isinstance(seen[-1], str)


def test_pictures_are_small_enough_to_send(photo):
    import io

    from PIL import Image

    (page,) = llm.document_pictures(photo)
    assert Image.open(io.BytesIO(page)).size == (2000, 1000)


def test_each_provider_gets_the_picture_in_its_own_shape():
    prompt = llm._DocumentPrompt.of("read", [b"jpeg"])
    sent = {}
    anthropic = SimpleNamespace(
        messages=SimpleNamespace(
            create=lambda **k: sent.update(a=k)
            or SimpleNamespace(
                content=[SimpleNamespace(text="{}")], model="m", usage=SimpleNamespace(input_tokens=1, output_tokens=1)
            )
        )
    )
    llm._extract_anthropic(anthropic, _model(), prompt)
    assert [p["type"] for p in sent["a"]["messages"][0]["content"]] == ["image", "text"]
    google = SimpleNamespace(
        models=SimpleNamespace(
            generate_content=lambda **k: sent.update(g=k) or SimpleNamespace(text="{}", usage_metadata=None)
        )
    )
    llm._extract_google(google, _model(), prompt)
    assert sent["g"]["contents"][0]["parts"][0]["inline_data"]["data"] == b"jpeg"
    bedrock = SimpleNamespace(converse=lambda **k: sent.update(b=k) or {})
    llm._extract_bedrock(bedrock, _model(), prompt)
    assert sent["b"]["messages"][0]["content"][0]["image"]["source"]["bytes"] == b"jpeg"


# ── a file that cannot be read stays in the batch ────────────────────────────


def _pipeline(tmp_path, extraction):
    from lakelogic import DataProcessor

    folder = tmp_path / "in"
    folder.mkdir()
    (folder / "a.pdf").write_bytes(b"not a pdf")
    (folder / "b.pdf").write_bytes(_pdf_bytes("Invoice No: INV-1"))
    contract = {
        "version": "1.0",
        "info": {"title": "t"},
        "source": {"type": "landing", "path": f"{folder.as_posix()}/*.pdf", "format": "pdf"},
        "extraction": extraction,
        "model": {
            "fields": [
                {"name": "file_path", "type": "string"},
                {
                    "name": "invoice_no",
                    "type": "string",
                    "extraction_task": "metadata",
                    "extraction_examples": [r"Invoice No: (\S+)"],
                },
            ]
        },
        "quality": {
            "row_rules": [
                {"name": "read_well", "sql": "_lakelogic_extraction_confidence >= 0.9", "action": "quarantine"}
            ]
        },
    }
    result = DataProcessor(contract, engine="polars").run_source()
    return result.good, result.bad


def _pdf_bytes(text):
    stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode()
    objects = [
        b"<</Type/Catalog/Pages 2 0 R>>",
        b"<</Type/Pages/Kids[3 0 R]/Count 1>>",
        b"<</Type/Page/Parent 2 0 R/MediaBox[0 0 612 792]/Contents 4 0 R/Resources<</Font<</F1 5 0 R>>>>>>",
        b"<</Length %d>>stream\n%s\nendstream" % (len(stream), stream),
        b"<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>",
    ]
    out, offsets = b"%PDF-1.4\n", []
    for i, obj in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj%s endobj\n" % (i, obj)
    xref = len(out)
    out += b"xref\n0 6\n0000000000 65535 f \n" + b"".join(b"%010d 00000 n \n" % o for o in offsets)
    return out + b"trailer<</Size 6/Root 1 0 R>>\nstartxref\n%d\n%%%%EOF" % xref


def test_an_unreadable_file_is_quarantined_by_name_not_lost(tmp_path):
    good, bad = _pipeline(tmp_path, {"provider": "document", "confidence": {"enabled": True}})
    assert good["invoice_no"].to_list() == ["INV-1"]
    assert [p.rsplit("/", 1)[-1].rsplit("\\", 1)[-1] for p in bad["file_path"].to_list()] == ["a.pdf"]


def test_an_empty_reading_scores_zero_and_an_undeclared_nullable_is_optional():
    config = ExtractionConfig(
        provider="xai",
        model="m",
        output_schema=[
            {"name": "po", "type": "string"},
            {"name": "no", "type": "string"},
            {"name": "must", "type": "string", "required": True},
        ],
    )
    assert "po" not in llm.field_checks({"no": "1", "must": "2"}, config, None)
    assert llm.field_checks({"no": "1"}, config, None)["must"]["failed"] == "missing"
    assert {c["score"] for c in llm.field_checks({}, config, None).values()} == {0.0}


def test_a_damaged_file_still_sends_its_text(tmp_path):
    """The pictures failed to open and took the document's text down with them (2026-12-12)."""
    from lakelogic.engines.llm import document_pictures

    bad = tmp_path / "bad.pdf"
    bad.write_bytes(b"%PDF fake")
    assert document_pictures(str(bad)) == []


# ── a page too blurred to check ──────────────────────────────────────────────


def _page(path, blur):
    image = pytest.importorskip("PIL.Image")
    from PIL import ImageDraw, ImageFilter

    page = image.new("RGB", (900, 1200), "white")
    draw = ImageDraw.Draw(page)
    for i in range(30):
        draw.text((60, 40 + i * 36), f"Supplier: Isan Wholesale   Total: 12.50   INV-{i:05d}", fill="black")
    page.filter(ImageFilter.GaussianBlur(blur)).save(path, quality=92)
    return str(path)


READING = {"invoice_no": "INV-3", "supplier": "Ivan Wholesale", "total": "12.5", "invoice_date": "2026-12-07"}


@pytest.mark.parametrize("blur,text,checked", [(6, "", False), (6, BLURRED + " Wholesale", True), (0, "", True)])
def test_values_read_from_a_page_nothing_can_confirm_do_not_count(tmp_path, monkeypatch, blur, text, checked):
    from lakelogic.core import text_extraction

    monkeypatch.setattr(
        text_extraction, "extract_text", lambda *a, **k: text_extraction.ExtractedText(text=text, extractor="rapidocr")
    )
    (row,) = llm.extract_file(_page(tmp_path / "a.jpg", blur), _cfg(TO), call=_host(READING, []))
    assert row["supplier"] == "Ivan Wholesale"  # kept, for the person who checks it
    if checked and blur:
        # Partly read: what the two readings share is certain, what only the model saw is not.
        checks = json.loads(row["_lakelogic_field_confidence"])
        assert checks["supplier"] == {"score": 0.5, "failed": "blurred page: not confirmed by a second reading"}
        assert 0.3 < row["_lakelogic_extraction_confidence"] < 0.9 and not row.get("_lakelogic_errors")
    elif checked:
        assert row["_lakelogic_extraction_confidence"] == 1.0 and not row.get("_lakelogic_errors")
    else:
        assert row["_lakelogic_extraction_confidence"] == 0.0
        assert row["_lakelogic_errors"] == llm.TOO_BLURRED
        assert "too blurred" in json.loads(row["_lakelogic_field_confidence"])["supplier"]["failed"]


def test_a_model_reading_every_document_is_held_to_the_same(tmp_path):
    row = {"file_path": _page(tmp_path / "a.jpg", 6), "document_text": ""}
    out = llm.extract_row(row, _model(send="auto"), call=_host({"total": 12.5}, []))
    assert out["_lakelogic_extraction_confidence"] == 0.3 and out["_lakelogic_errors"] == llm.TOO_BLURRED


def test_a_model_alone_is_not_certain_of_what_a_blurred_page_does_not_confirm(tmp_path):
    """Nova Lite on a blurred delivery note, 2026-12-12: a store code read as the purchase order,
    and the document scored 1.0. The two readings must agree for a value to be certain."""
    page = _page(tmp_path / "a.jpg", 6)
    text = "Delivery note, the rest of it lost 12.5"
    agreed = llm.extract_row(
        {"file_path": page, "document_text": text}, _model(send="auto"), call=_host({"total": 12.5}, [])
    )
    assert agreed["_lakelogic_extraction_confidence"] == 1.0
    alone = llm.extract_row(
        {"file_path": page, "document_text": text}, _model(send="auto"), call=_host({"total": 99.0}, [])
    )
    assert alone["_lakelogic_extraction_confidence"] == 0.5 and alone["total"] == 99.0
    assert not alone.get("_lakelogic_errors")  # readable, so its file is not set aside


@pytest.mark.parametrize(
    "read,number",
    [
        ("6.051.53", "6051.53"),
        ("92.501.93", "92501.93"),
        ("1,092.501.93", "1092501.93"),
        ("-1.250.00", "-1250.00"),
        ("1.250,00", "1.250,00"),
        ("1.250.000", "1.250.000"),
        ("12.11.26", "12.11.26"),
        ("6.051", "6.051"),
    ],
)
def test_a_comma_ocr_read_as_a_full_stop_is_still_a_thousands_separator(read, number):
    assert llm._as_document_number(read, "decimal") == number
    assert llm._as_document_number(read, "string") == read
