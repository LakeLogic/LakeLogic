"""`deduplicate: {superseded: keep}` keeps the rows a deduplicate removes (2026-11-28).

They failed nothing, so they are not quarantine: they go to `superseded_{table}` through the
quarantine writer (same root and format), carry their rank and the kept row's `sort_by` values,
are masked like quarantine rows, reconcile with `counts.deduplicated`, and never fail a run or
count as quarantined. Spec: docs/specs/superseded-rows.md.
"""

from __future__ import annotations

from types import SimpleNamespace

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core.models import DataContract
from lakelogic.core.superseded import superseded_contract, superseded_table_name

ENGINES = ["polars", "duckdb"]
RANK, BY = "_lakelogic_superseded_rank", "_lakelogic_superseded_by"

# Trip 1 arrives three times, trip 2 twice, trip 3 once; one row has no key.
ROWS = [
    {"trip_id": "1", "updated_at": "2026-01-01", "rider_email": "a@x.com", "status": "requested"},
    {"trip_id": "1", "updated_at": "2026-01-03", "rider_email": "a@x.com", "status": "completed"},
    {"trip_id": "1", "updated_at": "2026-01-02", "rider_email": "a@x.com", "status": "accepted"},
    {"trip_id": "2", "updated_at": "2026-01-01", "rider_email": "b@x.com", "status": "requested"},
    {"trip_id": "2", "updated_at": "2026-01-05", "rider_email": "b@x.com", "status": "cancelled"},
    {"trip_id": "3", "updated_at": "2026-01-01", "rider_email": "c@x.com", "status": "requested"},
    {"trip_id": None, "updated_at": "2026-01-01", "rider_email": "d@x.com", "status": "requested"},
]


def _contract(tmp_path, *, superseded="keep", quarantine=None, mask=False) -> dict:
    email = {"name": "rider_email", "type": "string"}
    if mask:
        email.update({"pii": True, "masking": "redact"})
    dedup = {"on": ["trip_id"], "sort_by": ["updated_at"], "order": "desc"}
    if superseded is not None:
        dedup["superseded"] = superseded
    return {
        "version": "1.0.0",
        "info": {"title": "Trips", "table_name": "trips"},
        "model": {
            "fields": [
                {"name": "trip_id", "type": "string"},
                {"name": "updated_at", "type": "string"},
                email,
                {"name": "status", "type": "string"},
            ]
        },
        "transformations": [{"phase": "pre", "deduplicate": dedup}],
        "materialization": {"strategy": "append", "format": "parquet", "target_path": str(tmp_path / "target")},
        "quarantine": quarantine
        if quarantine is not None
        else {"target": str(tmp_path / "quarantine"), "format": "parquet"},
    }


def _run(engine, contract):
    proc = DataProcessor(engine=engine, contract=contract)
    result = proc.run(pl.DataFrame(ROWS, schema={k: pl.Utf8 for k in ROWS[0]}))
    written = proc.materialize(result.good, result.bad)
    return proc, result, written


def _read(path) -> pl.DataFrame:
    return pl.read_parquet(str(path / "*.parquet"))


def _sup(tmp_path) -> pl.DataFrame:
    # Beside the quarantine target, named superseded_{table} (the writer adds the format).
    return pl.read_parquet(str(tmp_path / "superseded_trips.parquet"))


@pytest.mark.parametrize("engine", ENGINES)
def test_kept_rows_are_written_beside_quarantine_with_rank_and_winner(engine, tmp_path):
    proc, result, written = _run(engine, _contract(tmp_path))
    sup = _sup(tmp_path).sort(["trip_id", RANK])
    # Trip 1: 2 losers ranked 2 and 3; trip 2: 1 loser. Trip 3 and the blank key: none.
    assert sup.select("trip_id", RANK, "status").rows() == [
        ("1", 2, "accepted"),
        ("1", 3, "requested"),
        ("2", 2, "requested"),
    ]
    assert set(sup[BY].to_list()) == {"updated_at=2026-01-03", "updated_at=2026-01-05"}
    assert sup["_lakelogic_superseded_at"].null_count() == 0
    # With lineage on, they carry this run's id, so they join to the good rows and the run log.
    out = tmp_path / "lineage"
    contract = _contract(out)
    contract["lineage"] = {"enabled": True}
    proc2, result2, _ = _run(engine, contract)
    good_ids = set(pl.DataFrame(result2.good)["_lakelogic_run_id"].to_list())
    assert set(_sup(out)["_lakelogic_run_id"].to_list()) == good_ids and len(good_ids) == 1
    assert written["superseded"]["rows_written"] == 3


@pytest.mark.parametrize("engine", ENGINES)
def test_the_count_reconciles_and_they_are_not_quarantine(engine, tmp_path):
    proc, result, _ = _run(engine, _contract(tmp_path))
    counts = proc.last_report["counts"]
    assert counts["deduplicated"] == 3 == _sup(tmp_path).height
    assert counts["good"] == 3 and counts["quarantined"] == 1  # the blank key, by its own rule
    assert counts["source"] == counts["good"] + counts["quarantined"] + counts["deduplicated"]
    quarantined = _read(tmp_path / "quarantine")
    assert quarantined["trip_id"].to_list() == [None]  # blank keys only, never a superseded row
    assert RANK not in quarantined.columns


@pytest.mark.parametrize("engine", ENGINES)
def test_drop_is_unchanged(engine, tmp_path):
    for superseded in (None, "drop"):
        out = tmp_path / str(superseded)
        proc, result, written = _run(engine, _contract(out, superseded=superseded))
        assert not list(out.glob("superseded_trips*"))
        assert "superseded" not in (written or {})
        assert len(result.good) == 3


@pytest.mark.parametrize("engine", ENGINES)
def test_superseded_rows_are_masked_like_quarantine(engine, tmp_path):
    _run(engine, _contract(tmp_path, mask=True))
    emails = _sup(tmp_path)["rider_email"].to_list()
    assert emails and not any(e and "@x.com" in e for e in emails), emails


@pytest.mark.parametrize("engine", ENGINES)
def test_they_never_fail_a_run_set_to_fail_on_quarantine(engine, tmp_path):
    contract = _contract(
        tmp_path,
        quarantine={
            "target": str(tmp_path / "quarantine"),
            "format": "parquet",
            "fail_on_quarantine": True,
        },
    )
    contract["model"]["fields"][0]["required"] = False
    contract["transformations"][0]["deduplicate"]["blank_keys"] = "keep"  # nothing quarantined
    proc, result, _ = _run(engine, contract)
    assert len(result.bad) == 0 and _sup(tmp_path).height == 3


def test_a_warehouse_engine_refuses_keep_instead_of_dropping(tmp_path):
    proc = DataProcessor(engine="polars", contract=_contract(tmp_path))
    proc.engine_name = "snowflake"
    with pytest.raises(ValueError, match="not supported on the snowflake engine"):
        proc.run(pl.DataFrame(ROWS, schema={k: pl.Utf8 for k in ROWS[0]}))


def test_without_a_quarantine_target_they_are_reported_not_lost_silently(tmp_path, caplog):
    contract = _contract(tmp_path, quarantine={})
    contract.pop("quarantine")
    proc, result, written = _run("polars", contract)
    assert proc.last_report["counts"]["deduplicated"] == 3
    assert not list(tmp_path.glob("superseded_trips*"))


# ── where the table goes ─────────────────────────────────────────────────────────────────────
def _dc(quarantine, metadata=None) -> DataContract:
    return DataContract(
        **{
            "version": "1.0.0",
            "info": {"title": "T", "table_name": "trips"},
            "model": {"fields": [{"name": "a", "type": "string"}]},
            "quarantine": quarantine,
            "metadata": metadata or {},
        }
    )


def test_name_follows_the_quarantine_table_and_keeps_its_storage():
    q = {
        "target": "table:cat.quarantine.quarantine_trips",
        "format": "delta",
        "write_mode": "append",
        "notifications": [{"type": "slack", "target": "#dq"}],
        "fail_on_quarantine": True,
    }
    s = superseded_contract(_dc(q)).quarantine
    assert s.target == "table:cat.quarantine.superseded_trips"
    assert (s.format, s.write_mode) == ("delta", "append")
    assert s.notifications == [] and s.fail_on_quarantine is False and s.notifications_enabled is False


def test_a_path_target_and_overrides():
    assert (
        superseded_contract(_dc({"target": "/lake/q/quarantine_trips"})).quarantine.target == "/lake/q/superseded_trips"
    )
    named = superseded_contract(_dc({"target": "table:c.s.quarantine_trips"}, {"superseded_table": "trip_versions"}))
    assert named.quarantine.target == "table:c.s.trip_versions"
    runner = superseded_contract(_dc({"target": "c.q.quarantine_trips"}, {"superseded_target": "c.q.superseded_trips"}))
    assert runner.quarantine.target == "c.q.superseded_trips"


def test_the_system_setting_resolves_like_quarantine_table_name():
    storage = SimpleNamespace(superseded_table_name=None)
    assert superseded_table_name(storage, {"domain": "marketplace"}, "trips") == "superseded_trips"
    storage.superseded_table_name = "{domain}_{table}_superseded"
    assert superseded_table_name(storage, {"domain": "marketplace"}, "trips") == "marketplace_trips_superseded"


def test_olc_accepts_only_drop_or_keep():
    from olc.models._nested import TransformationDeduplicate

    assert TransformationDeduplicate(on=["a"], sort_by=["b"]).superseded == "drop"
    with pytest.raises(Exception):
        TransformationDeduplicate(on=["a"], sort_by=["b"], superseded="quarantine")


# ── Spark (real JVM; runs with RUN_SPARK_TESTS=1) ─────────────────────────────────────────────
@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    s = SparkSession.getActiveSession()
    if s is None:
        s = (
            SparkSession.builder.master("local[1]")
            .appName("lakelogic-superseded-rows")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
    yield s


def _spark_read(path) -> pl.DataFrame:
    # Spark writes a folder of part files.
    files = sorted(p for p in path.rglob("*.parquet") if p.is_file())
    return pl.concat([pl.read_parquet(str(p)) for p in files], how="diagonal_relaxed")


def test_spark_keeps_ranks_and_reconciles(spark, tmp_path):
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([StructField(k, StringType(), True) for k in ROWS[0]])
    df = spark.createDataFrame([tuple(r[k] for k in ROWS[0]) for r in ROWS], schema)
    proc = DataProcessor(engine="spark", contract=_contract(tmp_path))
    result = proc.run(df)
    written = proc.materialize(result.good, result.bad)
    sup = _spark_read(tmp_path / "superseded_trips.parquet").sort(["trip_id", RANK])
    assert sup.select("trip_id", RANK, "status").rows() == [
        ("1", 2, "accepted"),
        ("1", 3, "requested"),
        ("2", 2, "requested"),
    ]
    assert set(sup[BY].to_list()) == {"updated_at=2026-01-03", "updated_at=2026-01-05"}
    counts = proc.last_report["counts"]
    assert counts["deduplicated"] == 3 and counts["quarantined"] == 1 and counts["good"] == 3
    assert written["superseded"]["rows_written"] == 3
