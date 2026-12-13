"""A document whose contents could not be read goes to the landing zone's error folder, while the
documents read beside it are cleaned up as loaded. Real files, real runs."""

import types
from pathlib import Path

import pytest

from lakelogic import DataProcessor
from lakelogic.core.models import ExtractionConfig
from lakelogic.engines import llm
from lakelogic.pipeline.runner import LakehousePipeline

pytest.importorskip("pdfplumber")


def _pdf(text):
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


GOOD, DAMAGED, OTHER = _pdf("Invoice No: INV-1"), b"not a pdf", _pdf("Lunch menu")
BY_PATTERN = {"provider": "document", "confidence": {"enabled": True}}
BY_MODEL = {
    "provider": "xai",
    "model": "grok-4.5",
    "text_column": "document_text",
    "preprocessing": {"content_type": "pdf", "file_column": "file_path", "text_output_column": "document_text"},
}


def _contract(tmp_path, files, extraction, **post):
    landing = tmp_path / "landing"
    landing.mkdir()
    for name, data in files.items():
        (landing / name).write_bytes(data)
    return {
        "version": "1.0",
        "info": {"title": "invoices", "table_name": "invoices"},
        "dataset": "invoices",
        "source": {
            "type": "landing",
            "path": landing.as_posix(),
            "format": "pdf",
            "post_ingestion": {"archive_path": str(tmp_path / "archive"), **post},
        },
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


def _where(tmp_path):
    """``{file name: folder it is in}`` after the run."""
    out = {p.name: "landing" for p in (tmp_path / "landing").glob("*.pdf")}
    out.update({p.name: p.parent.name for p in (tmp_path / "archive").rglob("*.pdf")})
    return out


@pytest.fixture
def model(monkeypatch):
    """A model that answers from the text it is sent."""

    def call(config, prompt, client=None):
        return {"invoice_no": "INV-1", "_lakelogic_llm_cost_usd": 0.0}

    monkeypatch.setattr(llm, "_call_model", call)
    monkeypatch.setitem(llm._PROVIDER_INIT, "xai", lambda config: object())


@pytest.mark.parametrize("extraction", [BY_PATTERN, BY_MODEL], ids=["pattern", "model"])
def test_one_damaged_document_among_good_ones(tmp_path, model, extraction):
    contract = _contract(
        tmp_path, {"good.pdf": GOOD, "damaged.pdf": DAMAGED}, extraction, action="archive", on_error="move"
    )
    result = DataProcessor(contract, engine="polars").run_source()
    assert _where(tmp_path) == {"good.pdf": "success", "damaged.pdf": "error"}
    assert result.good["invoice_no"].to_list() == ["INV-1"]
    assert [Path(p).name for p in result.bad["file_path"].to_list()] == ["damaged.pdf"]


def test_a_document_that_gives_no_field_at_all_is_set_aside(tmp_path):
    contract = _contract(tmp_path, {"good.pdf": GOOD, "menu.pdf": OTHER}, BY_PATTERN, action="archive", on_error="move")
    DataProcessor(contract, engine="polars").run_source()
    assert _where(tmp_path) == {"good.pdf": "success", "menu.pdf": "error"}


def test_it_moves_even_when_loaded_files_are_kept(tmp_path):
    contract = _contract(tmp_path, {"good.pdf": GOOD, "damaged.pdf": DAMAGED}, BY_PATTERN, on_error="move")
    DataProcessor(contract, engine="polars").run_source()
    assert _where(tmp_path) == {"good.pdf": "landing", "damaged.pdf": "error"}


@pytest.mark.parametrize("action", ["delete", "archive"])
def test_without_on_error_it_stays_in_landing_and_is_never_deleted(tmp_path, action):
    contract = _contract(tmp_path, {"good.pdf": GOOD, "damaged.pdf": DAMAGED}, BY_PATTERN, action=action)
    DataProcessor(contract, engine="polars").run_source()
    assert _where(tmp_path)["damaged.pdf"] == "landing"
    assert _where(tmp_path).get("good.pdf") == ("success" if action == "archive" else None)


@pytest.mark.parametrize("extraction", [BY_PATTERN, BY_MODEL], ids=["pattern", "model"])
def test_the_pipeline_moves_it_after_its_commit_and_when_the_whole_load_fails(tmp_path, model, extraction):
    """The runner's two calls: after a commit, and for a load with nothing readable in it."""
    runner = LakehousePipeline.__new__(LakehousePipeline)
    runner.spark, runner.registry = None, types.SimpleNamespace(storage=None)
    contract = _contract(
        tmp_path, {"good.pdf": GOOD, "damaged.pdf": DAMAGED}, extraction, action="archive", on_error="move"
    )
    entry = types.SimpleNamespace(entity="invoices", contract_dict=contract)

    def load():
        processor = DataProcessor(
            {**contract, "source": {**contract["source"], "post_ingestion": None}}, engine="polars"
        )
        processor._landing_entity = "invoices"
        return processor

    processor = load()
    processor.run_source()
    assert set(_where(tmp_path).values()) == {"landing"}
    runner._execute_post_ingestion_cleanup(entry, processor)
    assert _where(tmp_path) == {"good.pdf": "success", "damaged.pdf": "error"}

    (tmp_path / "landing" / "again.pdf").write_bytes(DAMAGED)
    processor = load()
    with pytest.raises(Exception) as failure:
        processor.run_source()
    runner._move_failed_landing_files(entry, processor, failure.value)
    assert _where(tmp_path)["again.pdf"] == "error"


def test_what_counts_as_nothing_read():
    config = ExtractionConfig(
        provider="document",
        output_schema=[{"name": "file_path", "type": "string"}, {"name": "total", "type": "string"}],
    )
    assert llm.read_nothing([{"file_path": "a", "total": None}], config)
    assert llm.read_nothing([{"total": "5", "_lakelogic_errors": llm.TOO_BLURRED}], config)
    assert not llm.read_nothing([{"total": "5"}], config)
    assert not llm.read_nothing([{"total": None}, {"total": "5"}], config)


def test_the_same_on_spark(tmp_path):
    pytest.importorskip("pyspark")
    contract = _contract(
        tmp_path, {"good.pdf": GOOD, "damaged.pdf": DAMAGED}, BY_PATTERN, action="archive", on_error="move"
    )
    DataProcessor(contract, engine="spark").run_source()
    assert _where(tmp_path) == {"good.pdf": "success", "damaged.pdf": "error"}


def test_on_fabric_a_landing_folder_in_another_lakehouse_uses_fabrics_own_file_tool(monkeypatch):
    import sys
    import types

    from lakelogic.pipeline import landing_lifecycle as ll

    root = "abfss://ws@onelake.dfs.fabric.microsoft.com/landing.Lakehouse/Files"
    store = {f"{root}/invoices/{n}.pdf": n for n in ("good", "damaged")}

    def mv(src, dst, create_path=False):
        assert create_path, "Fabric refuses a move into a folder that does not exist"
        store[dst] = store.pop(src)

    fs = types.SimpleNamespace(
        mv=mv,
        exists=lambda p: p in store,
        rm=lambda p, r=False: store.pop(p),
        head=lambda p, n: store[p],
        put=lambda p, t, o=False: store.__setitem__(p, t),
    )
    monkeypatch.setitem(sys.modules, "notebookutils", types.SimpleNamespace(fs=fs))
    policy = ll.LandingPolicy(action="archive", on_error="move", archive_root=f"{root}/archive")
    files, where = list(store), {"entity": "bronze_invoices", "landing_path": f"{root}/invoices"}
    ll.set_unreadable_aside(files, [files[1]], policy, **where)
    ll.clean_after_success(ll.readable(files, [files[1]]), policy, **where)
    assert set(store) == {
        f"{root}/archive/bronze_invoices/success/good.pdf",
        f"{root}/archive/bronze_invoices/error/damaged.pdf",
    }
    manifest = ll.manifest_path(policy, "bronze_invoices")
    assert ll.read_orphans(manifest) == []
    ll.record_orphans(manifest, ["x"])
    assert ll.read_orphans(manifest) == ["x"]


@pytest.mark.parametrize("extraction", [BY_PATTERN, BY_MODEL], ids=["pattern", "model"])
def test_documents_in_cloud_storage_are_read_and_set_aside_without_spark(tmp_path, model, extraction):
    """The document readers open local files: a cloud address was opened as a path and never read."""
    fsspec = pytest.importorskip("fsspec")
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    for name, data in {"good.pdf": GOOD, "damaged.pdf": DAMAGED}.items():
        fs.pipe(f"/lake/invoices/{name}", data)
    contract = _contract(tmp_path, {}, extraction, action="archive", on_error="move")
    contract["source"]["path"] = "memory://lake/invoices/*.pdf"
    contract["source"]["post_ingestion"]["archive_path"] = "memory://lake/archive"
    result = DataProcessor(contract, engine="polars").run_source()
    assert result.good["invoice_no"].to_list() == ["INV-1"]
    assert result.good["file_path"][0].startswith("memory://")
    # A single run leaves loaded cloud files in landing: the pipeline cleans those up.
    assert sorted(fs.find("/lake")) == ["/lake/archive/invoices/error/damaged.pdf", "/lake/invoices/good.pdf"]
