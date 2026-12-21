"""A batch of documents: one spending limit, several model calls at once, Spark's workers."""

import json
import threading
import time

import pytest

from lakelogic.core import document_batch
from lakelogic.core.document_batch import ModelBudget, in_order, read_on_cluster
from lakelogic.core.models import DataContract
from lakelogic.core.processor import DataProcessor
from lakelogic.engines import llm

GOOD = "Invoice No: INV-{n}\nTotal: 10.00"
BAD = "Inv0ice INV-{n}"


def _contract(folder, **extraction):
    def field(name, pattern, ftype):
        return {"name": name, "type": ftype, "extraction_task": "metadata", "extraction_examples": [pattern]}

    return DataContract(
        **{
            "version": "1.0.0",
            "dataset": "invoices",
            "source": {"type": "landing", "path": f"{folder.as_posix()}/*.pdf", "format": "pdf"},
            "extraction": {
                "provider": "document",
                "escalate": {"provider": "xai", "model": "grok-4.5"},
                "output_schema": [
                    {"name": "file_path", "type": "string"},
                    field("invoice_no", r"Invoice No: (\S+)", "string"),
                    field("total", r"Total: (\S+)", "decimal"),
                ],
                **extraction,
            },
            "model": {"fields": [{"name": "file_path", "type": "string"}]},
        }
    )


def _files(folder, count, text=BAD):
    paths = []
    for n in range(count):
        path = folder / f"a {n:03d}.txt"
        path.write_text(text.format(n=n), encoding="utf-8")
        paths.append(path.as_posix())
    return paths


@pytest.fixture
def model(monkeypatch):
    """A model that takes a moment and costs a cent; ``busy`` is the most calls seen at once."""
    seen = {"calls": 0, "now": 0, "busy": 0}
    lock = threading.Lock()

    def call(config, prompt, client=None):
        with lock:
            seen["calls"] += 1
            seen["now"] += 1
            seen["busy"] = max(seen["busy"], seen["now"])
        time.sleep(0.05)
        with lock:
            seen["now"] -= 1
        number = str(prompt).rsplit("INV-", 1)[-1].split()[0]
        return {"invoice_no": f"INV-{number}", "total": None, "_lakelogic_llm_cost_usd": seen.get("cost", 0.01)}

    monkeypatch.setattr(llm, "_call_model", call)
    monkeypatch.setitem(llm._PROVIDER_INIT, "xai", lambda config: object())
    return seen


def _read(contract, paths, spark=None):
    return DataProcessor(contract, engine="polars")._read_document_files(spark, paths, contract.extraction)


# ── the spending limit ───────────────────────────────────────────────────────


def test_the_limit_holds_when_lakelogic_reads_first(tmp_path, model):
    """It was checked only where every document went to a model (2026-12-19)."""
    paths = _files(tmp_path, 20)
    rows = _read(_contract(tmp_path, max_cost_per_run=0.05, concurrency=8), paths)
    assert model["calls"] == 5
    assert [r["file_path"] for r in rows] == paths  # every document is still there
    unread = [r for r in rows if "spending limit" in str(r.get("_lakelogic_errors"))]
    assert len(unread) == 15
    assert all(r["_lakelogic_extraction_confidence"] < 0.9 for r in unread)
    assert llm.reader_failures(unread) == []  # the contract asked for it: not a broken model


def test_documents_read_well_cost_nothing_and_ignore_the_limit(tmp_path, model):
    rows = _read(_contract(tmp_path, max_cost_per_run=0.01), _files(tmp_path, 5, GOOD))
    assert model["calls"] == 0
    assert [r["invoice_no"] for r in rows] == [f"INV-{n}" for n in range(5)]


def test_a_limit_holds_for_calls_made_together():
    budget = ModelBudget(0.10)

    def spend(_):
        if not budget.start():
            return 0
        time.sleep(0.005)
        budget.done(0.03)
        return 1

    assert sum(in_order(list(range(40)), spend, 10)) == 4  # 3 x 0.03 is under the limit, 4 passes it
    assert budget.spent == pytest.approx(0.12)


def test_a_failed_or_unpriced_call_does_not_block_the_rest(tmp_path, model):
    model["cost"] = None
    rows = _read(_contract(tmp_path, max_cost_per_run=0.01, concurrency=4), _files(tmp_path, 12))
    assert (model["calls"], len(rows)) == (12, 12)


# ── several at once ──────────────────────────────────────────────────────────


@pytest.mark.parametrize("at_once, most", [(1, 1), (4, 4)])
def test_concurrency_is_how_many_calls_run_together(tmp_path, model, at_once, most):
    paths = _files(tmp_path, 12)
    rows = _read(_contract(tmp_path, concurrency=at_once), paths)
    assert model["busy"] == most
    assert [r["file_path"] for r in rows] == paths
    assert [r["invoice_no"] for r in rows] == [f"INV-{n}" for n in range(12)]


def test_a_model_reading_a_text_column_is_called_several_at_once_too(tmp_path, model):
    contract = _contract(tmp_path, provider="xai", model="grok-4.5", escalate=None, concurrency=4, text_column="text")
    rows = llm.extract_batch([{"text": f"INV-{n}"} for n in range(12)], contract)
    assert model["busy"] == 4
    assert [r["invoice_no"] for r in rows] == [f"INV-{n}" for n in range(12)]


# ── Spark's workers ──────────────────────────────────────────────────────────


def test_a_small_batch_is_not_sent_to_the_workers():
    assert read_on_cluster(object(), ["a.pdf"] * (document_batch.CLUSTER_FROM - 1), None) == {}


def test_a_cluster_that_cannot_do_it_leaves_every_document_to_the_driver():
    pytest.importorskip("pyspark")
    assert read_on_cluster(object(), [f"{n}.pdf" for n in range(50)], lambda p: []) == {}


@pytest.mark.parametrize(
    "spark_says, pipeline_says",
    [
        ("dbfs:/Volumes/c/s/v/a%20b.pdf", "/Volumes/c/s/v/a b.pdf"),
        ("file:/tmp/a.pdf", "file:///tmp/a.pdf"),
        (
            "abfss://w@o.dfs.fabric.microsoft.com/l/Files/a%20b.pdf",
            "abfss://w@o.dfs.fabric.microsoft.com/l/Files/a b.pdf",
        ),
    ],
)
def test_one_file_named_two_ways_is_one_file(spark_says, pipeline_says):
    assert document_batch._same_file(spark_says) == document_batch._same_file(pipeline_says)


def test_spark_workers_give_the_rows_the_driver_gives(tmp_path, model, monkeypatch):
    sql = pytest.importorskip("pyspark.sql")
    spark = sql.SparkSession.getActiveSession() or sql.SparkSession.builder.master("local[2]").getOrCreate()
    assert read_on_cluster(spark, ["a.pdf"] * 50, None) == {}  # Spark on one machine: no gain
    monkeypatch.setattr(document_batch, "_one_machine", lambda spark: False)
    paths = _files(tmp_path, 18, GOOD) + _files(tmp_path, 3, BAD)  # the first three are overwritten: read badly
    paths = sorted(set(paths))
    contract = _contract(tmp_path)
    on_driver = _read(contract, paths)
    calls = model["calls"]

    read = read_on_cluster(spark, paths, lambda local: llm.first_reading(local, contract.extraction))
    assert sorted(read) == paths  # none fell back to the driver

    monkeypatch.setattr(llm, "_extract_file_rows", lambda *a: pytest.fail("read on the driver"))
    on_workers = _read(contract, paths, spark)
    assert model["calls"] == calls * 2 == 6  # the model is still asked from the driver

    def same(rows):
        return json.dumps([{k: v for k, v in r.items() if "latency" not in k} for r in rows], sort_keys=True)

    assert same(on_workers) == same(on_driver)
