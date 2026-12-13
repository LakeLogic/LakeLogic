"""Documents rejected one by one do not fail the run: a blurred photo arriving on its own is 100% of
its batch, and it stopped every table after it (Fabric, 2026-12-12). What still fails: the reader
itself not working, and a table of rows that loses most of them."""

import json
from types import SimpleNamespace

import polars as pl
import pytest
import yaml

from lakelogic.core import document_quarantine as dq
from lakelogic.core import run_log
from lakelogic.core.models import ExtractionConfig
from lakelogic.core.registry import DomainRegistry
from lakelogic.engines import llm
from lakelogic.pipeline.runner import LakehousePipeline, rejected_documents_only, run_log_status

from tests.test_unreadable_documents_error_folder import BY_MODEL, GOOD, OTHER

pytest.importorskip("pdfplumber")

PATTERN_THEN_MODEL = {
    "provider": "document",
    "confidence": {"enabled": True},
    "escalate": {"provider": "xai", "model": "grok-4.5", "below_confidence": 0.9},
}
SCORED = {"provider": "document", "confidence": {"enabled": True}}


def _pipeline(tmp_path, files, extraction, documents=None, load_mode="full"):
    landing = tmp_path / "landing"
    landing.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (landing / name).write_bytes(data)
    plain = [{"name": "file_path", "type": "string"}, {"name": "invoice_no", "type": "string"}]
    bronze = {
        "version": "1.0",
        "info": {"title": "b", "domain": "d", "system": "s", "target_layer": "bronze"},
        "dataset": "bronze_invoices",
        "source": {"type": "landing", "path": landing.as_posix(), "format": "pdf", "load_mode": load_mode},
        "extraction": extraction,
        "model": {
            "fields": [
                plain[0],
                {**plain[1], "extraction_task": "metadata", "extraction_examples": [r"Invoice No: (\S+)"]},
            ]
        },
        "quality": {"row_rules": [{"name": "read_well", "sql": "_lakelogic_extraction_confidence >= 0.9"}]},
        "materialization": {"strategy": "append", "format": "delta", "target_path": str(tmp_path / "bronze")},
        "quarantine": {
            "enabled": True,
            "target": str(tmp_path / "quarantine"),
            **({"documents": documents} if documents else {}),
        },
        "metadata": {"run_log_table": str(tmp_path / "run_log"), "run_log_backend": "delta"},
    }
    silver = {
        "version": "1.0",
        "info": {"title": "s", "domain": "d", "system": "s", "target_layer": "silver"},
        "dataset": "silver_invoices",
        "source": {"type": "table", "path": str(tmp_path / "bronze"), "format": "delta", "load_mode": "full"},
        "model": {"fields": plain},
        # As every delivered project sets it.
        "schema_policy": {"unknown_fields": "drop"},
        "materialization": {"strategy": "overwrite", "format": "delta", "target_path": str(tmp_path / "silver")},
    }
    for name, doc in (("bronze", bronze), ("silver", silver)):
        (tmp_path / f"{name}.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    (tmp_path / "_registry.yaml").write_text(
        yaml.safe_dump(
            {
                "domain": "d",
                "system": "s",
                "storage_mode": "path",
                "storage": {"external_location_root": str(tmp_path / "lake")},
                "contracts": [
                    {"layer": n, "entity": f"{n}_invoices", "path": f"{n}.yaml"} for n in ("bronze", "silver")
                ],
            }
        ),
        encoding="utf-8",
    )
    registry = DomainRegistry.from_yaml(str(tmp_path / "_registry.yaml"), environment="dev", storage_mode="path")
    return LakehousePipeline(registry, engine="polars").run()


def _status(summary, layer="bronze"):
    return next(r["status"] for r in summary.results if r["layer"] == layer)


@pytest.fixture
def model(monkeypatch):
    """What the model does when called: answers with nothing, unless a test makes it fail."""
    state = SimpleNamespace(error=None)

    def call(config, prompt, client=None):
        if state.error:
            raise state.error
        return {"invoice_no": None, "_lakelogic_llm_cost_usd": 0.0}

    monkeypatch.setattr(llm, "_call_model", call)
    monkeypatch.setitem(llm._PROVIDER_INIT, "xai", lambda config: object())
    return state


def test_more_rejected_than_kept_warns_and_silver_is_still_built(tmp_path):
    summary = _pipeline(tmp_path, {"good.pdf": GOOD, "a.pdf": OTHER, "b.pdf": OTHER}, SCORED)
    assert _status(summary) == "documents_quarantined" and not summary.has_failures()
    assert pl.read_delta(str(tmp_path / "silver"))["invoice_no"].to_list() == ["INV-1"]
    assert run_log_status("documents_quarantined") == "partial"  # never reported as a clean success


def test_one_poor_document_on_its_own_does_not_stop_the_run(tmp_path):
    summary = _pipeline(tmp_path, {"a.pdf": OTHER}, SCORED)
    assert _status(summary) == "documents_quarantined"
    assert not summary.has_failures(), summary.failure_details()


def test_the_model_answering_badly_is_the_documents_fault(tmp_path, model):
    summary = _pipeline(tmp_path, {"a.pdf": OTHER, "b.pdf": OTHER}, PATTERN_THEN_MODEL)
    assert _status(summary) == "documents_quarantined" and not summary.has_failures()


@pytest.mark.parametrize("extraction", [PATTERN_THEN_MODEL, BY_MODEL], ids=["second reading", "every document"])
def test_a_model_that_cannot_be_called_still_fails_the_run(tmp_path, model, extraction):
    model.error = PermissionError("the API key is not valid")
    summary = _pipeline(tmp_path, {"a.pdf": OTHER, "b.pdf": OTHER}, extraction)
    assert summary.has_failures()


def test_only_a_reader_at_fault_counts_as_one():
    failed = {
        "_lakelogic_extraction_attempts": json.dumps(
            [{"reader": "document", "confidence": 0.1}, {"reader": "xai/m", "error": "401 not valid"}]
        )
    }
    no_text = {"_lakelogic_errors": f"Extraction error: {llm.NO_TEXT_READ} from this document"}
    blurred = {"_lakelogic_errors": llm.TOO_BLURRED, "_lakelogic_extraction_attempts": None}
    cut_off = {"_lakelogic_errors": "Extraction error: the model's reply was cut off at 10 tokens"}
    assert llm.reader_failures([failed, no_text, blurred, cut_off, {}]) == [
        "401 not valid",
        "the model's reply was cut off at 10 tokens",
    ]


def test_a_table_of_rows_keeps_the_guard():
    def ran(extraction, failures=()):
        config = ExtractionConfig(output_schema=[], **extraction) if extraction else None
        return SimpleNamespace(contract=SimpleNamespace(extraction=config), _reader_failures=list(failures))

    assert rejected_documents_only(ran(SCORED)) and rejected_documents_only(ran(BY_MODEL))
    assert not rejected_documents_only(ran(None))
    assert not rejected_documents_only(ran({"provider": "xai", "model": "m", "text_column": "ticket_body"}))
    assert not rejected_documents_only(ran(SCORED, ["401"]))


def _menus(n, start=0):
    return {f"menu{i}.pdf": OTHER for i in range(start, start + n)}


def test_a_changed_layout_fails_the_run_and_says_why(tmp_path):
    summary = _pipeline(tmp_path, {"good.pdf": GOOD, **_menus(10)}, SCORED)
    assert _status(summary) == "too_many_documents_rejected" and summary.has_failures()
    assert "91% of 11 documents were rejected, more than the 50%" in summary.failure_details()


def test_the_contract_sets_its_own_limit(tmp_path):
    files = {"good.pdf": GOOD, "good2.pdf": GOOD, "a.pdf": OTHER}
    strict = _pipeline(tmp_path / "a", files, SCORED, {"fail_above_rejected": 0.3, "over_at_least": 3})
    assert strict.has_failures(), "fewer rejected than kept, but more than this contract allows"
    never = _pipeline(tmp_path / "b", _menus(12), SCORED, {"fail_above_rejected": 1})
    assert _status(never) == "documents_quarantined" and not never.has_failures()


def test_documents_arriving_one_by_one_are_counted_together(tmp_path):
    """Each alone is too few to judge. The fourth rejected in a row is not a blurred photo."""
    limit = {"fail_above_rejected": 0.5, "over_at_least": 4}
    ran = []
    for i in range(4):
        for old in (tmp_path / "landing").glob("*"):
            old.unlink()
        ran.append(_pipeline(tmp_path, _menus(1, i), SCORED, limit).has_failures())
    assert ran == [False, False, False, True]
    for old in (tmp_path / "landing").glob("*"):
        old.unlink()
    put_right = _pipeline(tmp_path, {"good.pdf": GOOD}, SCORED, limit)
    assert not put_right.has_failures(), "the documents before it must not fail a good one"


def test_good_documents_between_them_are_counted_too(tmp_path):
    """Rejected every other time is half of them, not all of them."""
    limit = {"fail_above_rejected": 0.5, "over_at_least": 4}
    for i in range(6):
        for old in (tmp_path / "landing").glob("*"):
            old.unlink()
        files = {f"good{i}.pdf": GOOD} if i % 2 == 0 else _menus(1, i)
        assert not _pipeline(tmp_path, files, SCORED, limit).has_failures(), i


def test_the_rule():
    limit = dq.Limit(0.5, 10)
    assert dq.over_the_limit(50, 50, limit) and not dq.over_the_limit(40, 12, limit)
    assert not dq.over_the_limit(6, 4, limit), "too few, and no runs before"
    assert not dq.over_the_limit(1, 1, limit, [(50, 0)]), "only the most recent ten count"
    assert "the last 10 documents" in dq.over_the_limit(1, 1, limit, [(1, 1)] * 9)
    assert dq.over_the_limit(1, 1, limit, [(100, 100)]) and not dq.over_the_limit(1, 0, limit, [(100, 100)])
    assert not dq.over_the_limit(10, 5, limit), "half is not more than half"


def test_documents_are_counted_not_rows():
    contract = {"extraction": BY_MODEL}
    good = pl.DataFrame({"file_path": ["a", "a", "b"]})
    bad = pl.DataFrame({"file_path": ["a", "c", "c", "c"]})
    assert dq.count_documents(contract, good, bad) == (3, 1), "a line of `a` was rejected, not `a`"
    assert dq.count_documents(contract, pl.DataFrame({"x": [1]}), None) is None


@pytest.mark.parametrize("backend", ["delta", "duckdb", "sqlite"])
def test_earlier_runs_are_read_from_each_run_log(tmp_path, backend):
    table = str(tmp_path / "log") if backend == "delta" else "logs.run_log"
    metadata = {"run_log_table": table, "run_log_backend": backend, "run_log_database": str(tmp_path / "l.db")}
    contract = SimpleNamespace(metadata=metadata)

    def log(minute, dataset="inv", documents=None, status="partial"):
        run_log._write_run_log_table(
            {
                "run_id": str(minute),
                "timestamp": f"2026-12-12T10:{minute:02d}:00+00:00",
                "stage": "bronze",
                "dataset": dataset,
                "data_layer": "bronze",
                "status": status,
                "counts": {"total": 1},
                **({"documents": documents} if documents else {}),
            },
            contract,
            "polars",
        )

    log(1, documents={"read": 5, "rejected": 5})
    log(2, documents={"read": 3, "rejected": 1})
    log(3)  # a run that counted no documents
    log(4, documents={"read": 9, "rejected": 9}, status="failed")
    log(5, dataset="other", documents={"read": 7, "rejected": 7})
    assert run_log.recent_document_counts(metadata, ["inv"], "bronze", 10) == [(3, 1), (5, 5)]
    assert run_log.recent_document_counts(metadata, ["inv", "inv"], "bronze", 1) == [(3, 1)]
    assert run_log.recent_document_counts(metadata, ["nobody"], "bronze", 10) == []
    assert run_log.recent_document_counts({}, ["inv"], "bronze", 10) == []


def test_the_quality_service_level_asks_the_same_question(tmp_path):
    from lakelogic.core.slo import SLOValidator

    _pipeline(tmp_path, _menus(1), SCORED)
    text = (tmp_path / "_registry.yaml").read_text(encoding="utf-8")
    extra = {
        "slo": {"quality": {"min_good_ratio": 0.95, "max_quarantine_ratio": 0.05}},
        "metadata": {"run_log_table": str(tmp_path / "run_log"), "run_log_backend": "delta"},
    }

    def quality():
        (tmp_path / "_registry.yaml").write_text(yaml.safe_dump({**yaml.safe_load(text), **extra}), encoding="utf-8")
        registry = DomainRegistry.from_yaml(str(tmp_path / "_registry.yaml"), environment="dev", storage_mode="path")
        return [r for r in SLOValidator(registry, polars=True).check_quality() if r.entity == "bronze_invoices"]

    assert [r.passed for r in quality()] == [True], "one blurred photo is not a breach of 5%"
    _pipeline(tmp_path, _menus(12), SCORED)
    (result,) = quality()
    assert not result.passed and "were rejected" in result.message


SHORT_LOG = (
    "run_id {s}, timestamp {s}, engine {s}, contract {s}, contract_version {s}, stage {s}, dataset {s}, "
    "data_layer {s}, status {s}, error_message {s}, counts_total BIGINT"
)


def _keeps_the_counts(metadata, backend):
    """Delivered Fabric projects create the table themselves, without report_json: the counts of
    every run were dropped, so documents arriving one by one were never counted together."""
    for minute, rejected in ((1, 4), (2, 0)):
        assert run_log._write_run_log_table(
            {
                "run_id": str(minute),
                "timestamp": f"2026-12-12T10:0{minute}:00+00:00",
                "stage": "bronze",
                "dataset": "inv",
                "data_layer": "bronze",
                "status": "partial",
                "counts": {"total": 6},
                "documents": {"read": 6, "rejected": rejected},
            },
            SimpleNamespace(metadata=metadata),
            backend,
        )
    assert run_log.recent_document_counts(metadata, ["inv"], "bronze", 10, backend) == [(6, 0), (6, 4)]


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
def test_a_run_log_made_with_fewer_columns_still_keeps_the_counts(tmp_path, backend):
    import importlib

    db = str(tmp_path / "l.db")
    con = importlib.import_module("duckdb" if backend == "duckdb" else "sqlite3").connect(db)
    con.execute(f"CREATE TABLE run_log ({SHORT_LOG.format(s='VARCHAR')})")
    con.commit()
    con.close()
    _keeps_the_counts({"run_log_table": "run_log", "run_log_backend": backend, "run_log_database": db}, backend)


def test_a_spark_run_log_made_with_fewer_columns_still_keeps_the_counts(tmp_path):
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    spark = configure_spark_with_delta_pip(
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", tmp_path.as_uri())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    ).getOrCreate()
    spark.sql("CREATE DATABASE IF NOT EXISTS short_log")
    spark.sql("DROP TABLE IF EXISTS short_log.run_log")
    spark.sql(f"CREATE TABLE short_log.run_log ({SHORT_LOG.format(s='STRING')}) USING DELTA")
    _keeps_the_counts({"run_log_table": "short_log.run_log", "run_log_backend": "spark"}, "spark")
