"""A reprocess on Spark re-reads its whole window from a table source, and never loses a new row.

Found on a live Fabric workspace (2026-12-24): the "only new rows" filter ran before the window, so
a silver table re-read nothing it had loaded, kept its held rows out, and was recorded as done."""

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from lakelogic import DataProcessor  # noqa: E402


@pytest.fixture
def spark():
    """The suite's shared Delta session (conftest)."""
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no local Spark with Delta")
    session.sql("CREATE DATABASE IF NOT EXISTS rp")
    yield session
    session.sql("DROP DATABASE IF EXISTS rp CASCADE")


def _land(spark, rows, mode="append"):
    from pyspark.sql import functions as F

    (
        spark.createDataFrame(rows, "id string, day string, currency string")
        .withColumn("_lakelogic_processed_at", F.current_timestamp())
        .write.format("delta")
        .mode(mode)
        .saveAsTable("rp.bronze_x")
    )


def _contract(allowed, **mat):
    return {
        "version": "1.0.0",
        "dataset": "silver_x",
        "primary_key": ["id"],
        "info": {"title": "silver_x", "table_name": "silver_x", "target_layer": "silver"},
        "source": {
            "type": "table",
            "path": "table:rp.bronze_x",
            "load_mode": "incremental",
            "watermark_field": "_lakelogic_processed_at",
        },
        "model": {"fields": [{"name": n, "type": "string"} for n in ("id", "day", "currency")]},
        "quality": {"row_rules": [{"name": "known", "sql": f"currency IN ({allowed})"}]},
        "lineage": {"enabled": True},
        "metadata": {"run_log_table": "rp.run_log", "run_log_backend": "spark"},
        "materialization": {
            "strategy": "merge",
            "format": "delta",
            "target_path": "table:rp.silver_x",
            "reprocess_date_column": "day",
            **mat,
        },
    }


def _load(contract, **kw):
    proc = DataProcessor(engine="spark", contract=contract)
    result = proc.run_source(**kw)
    proc.materialize(result.good, result.bad)
    return proc


def _ids(spark):
    return sorted(r[0] for r in spark.table("rp.silver_x").select("id").collect())


@pytest.fixture
def held(spark):
    """Day 1 clean; day 2 has a row held for a currency the rule does not list."""
    spark.sql("DROP TABLE IF EXISTS rp.silver_x")
    _land(spark, [("a", "2026-12-21", "GBP")], mode="overwrite")
    _load(_contract("'GBP'"))
    _land(spark, [("b", "2026-12-22", "GBP"), ("c", "2026-12-22", "CHF")])
    _load(_contract("'GBP'"))
    assert _ids(spark) == ["a", "b"]


def test_the_window_is_read_again_not_only_the_new_rows(spark, held):
    proc = _load(_contract("'GBP', 'CHF'"), reprocess_from="2026-12-22")
    assert _ids(spark) == ["a", "b", "c"]
    checks = proc.last_report["incremental_metadata"]["reprocess_checks"]
    assert checks["after"]["rows_per_day"] == {"2026-12-22": 2}


def test_a_new_row_outside_the_window_is_loaded_too(spark, held):
    """A correction for an old day lands with the fix. The next run starts from the newest row in
    the target, which the reprocess has just moved, so it would never have been read."""
    _land(spark, [("late", "2026-12-20", "GBP")])
    proc = _load(_contract("'GBP', 'CHF'"), reprocess_from="2026-12-22")
    assert _ids(spark) == ["a", "b", "c", "late"]
    assert proc.last_report["incremental_metadata"]["reprocess_checks"]["after"]["rows_per_day"] == {"2026-12-22": 2}
    _land(spark, [("d", "2026-12-23", "GBP")])
    _load(_contract("'GBP', 'CHF'"))
    assert _ids(spark) == ["a", "b", "c", "d", "late"]
    assert "_lakelogic_unread" not in spark.table("rp.silver_x").columns


def test_a_partitioned_table_loads_new_rows_first_and_the_request_waits(spark, tmp_path, monkeypatch):
    from lakelogic.core import reprocess_requests as rr

    part = {"strategy": "append", "partition_by": ["day"]}
    spark.sql("DROP TABLE IF EXISTS rp.silver_x")
    _land(spark, [("a", "2026-12-21", "GBP"), ("c", "2026-12-22", "CHF")], mode="overwrite")
    _load(_contract("'GBP'", **part))
    _land(spark, [("late", "2026-12-20", "GBP")])
    req = rr.parse({"id": "rp-1", "from": "2026-12-22", "tables": ["silver_x"]})
    req.table = "silver_x"
    monkeypatch.setattr(rr, "pending", lambda *a, **k: req)
    fixed = _contract("'GBP', 'CHF'", **part)
    first = _load(fixed)
    assert first.last_report["stage"] != "reprocess" and _ids(spark) == ["a", "late"]
    second = _load(fixed)
    assert second.last_report["stage"] == "reprocess" and _ids(spark) == ["a", "c", "late"]
