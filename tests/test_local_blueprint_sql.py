"""Spark contract SQL that failed when a whole blueprint ran on polars locally (LakeCouncil,
2026-12-16): Oracle-style truncation units, CURRENT_DATE() with brackets, and a system that holds
only gold."""

from __future__ import annotations

import datetime as dt
from types import SimpleNamespace

import duckdb
import polars as pl
import pytest

from lakelogic.engines.duckdb_sql import spark_to_duckdb


def _one(sql: str):
    return duckdb.sql("WITH t AS (SELECT DATE '2026-12-16' AS d) " + sql).fetchall()[0][0]


@pytest.mark.parametrize(
    "source_sql, expected",
    [
        ("SELECT TRUNC(d, 'MM') FROM t", dt.date(2026, 12, 1)),
        ("SELECT TRUNC(d, 'MON') FROM t", dt.date(2026, 12, 1)),
        ("SELECT TRUNC(d, 'YYYY') FROM t", dt.date(2026, 1, 1)),
        ("SELECT CAST(TRUNC(d, 'MM') AS DATE) FROM t", dt.date(2026, 12, 1)),
    ],
)
def test_trunc_units_are_written_as_duckdb_names_and_keep_a_date(source_sql, expected):
    translated = spark_to_duckdb(source_sql)
    assert "'MM'" not in translated and "'MON'" not in translated
    assert _one(translated) == expected


def test_date_trunc_with_a_spark_unit_runs():
    assert _one(spark_to_duckdb("SELECT DATE_TRUNC('MM', d) FROM t")) == dt.datetime(2026, 12, 1)


def test_trunc_in_group_by_matches_the_select():
    sql = spark_to_duckdb("SELECT TRUNC(d, 'MM') AS m, COUNT(*) FROM t GROUP BY TRUNC(d, 'MM')")
    assert duckdb.sql("WITH t AS (SELECT DATE '2026-12-16' AS d) " + sql).fetchall() == [(dt.date(2026, 12, 1), 1)]


@pytest.mark.parametrize("fn", ["CURRENT_DATE()", "CURRENT_DATE ( )", "current_date()", "CURRENT_DATE"])
def test_current_date_with_or_without_brackets_is_pinned(fn):
    from lakelogic.engines.polars import PolarsAdapter

    out = PolarsAdapter._normalize_sql(f"SELECT ADD_MONTHS({fn}, -12) AS x")
    assert "()" not in out and "( )" not in out
    assert "DATE '" in out


def test_current_timestamp_brackets_are_dropped_on_duckdb():
    from lakelogic.engines.duckdb import DuckDBAdapter

    out = DuckDBAdapter._normalize_spark_sql("SELECT CURRENT_TIMESTAMP() AS a, CURRENT_DATE() AS b")
    assert "()" not in out


def test_a_gold_only_system_is_not_skipped_for_want_of_its_own_silver():
    """golden_record holds only gold and reads another system's silver: with no silver of its
    own in this run, 'no new upstream data' must not skip it."""
    import inspect

    from lakelogic.pipeline import runner as R

    assert "any(c.layer == upstream for c in all_active)" in inspect.getsource(R)


def _system_yaml(tmp_path):
    (tmp_path / "_system.yaml").write_text(
        "domain: housing\nsystem: repairs\nstorage:\n"
        "  landing_root: /Volumes/cat_{domain}/files/landing/{system}\ncontracts: []\n",
        encoding="utf-8",
    )
    return str(tmp_path / "_system.yaml")


def test_landing_root_setting_points_a_system_at_a_local_folder(tmp_path, monkeypatch):
    from lakelogic.core.registry import DomainRegistry

    monkeypatch.setenv("LAKELOGIC_LANDING_ROOT", str(tmp_path / "landing"))
    reg = DomainRegistry.from_yaml(_system_yaml(tmp_path), environment="dev")
    assert (
        reg.storage.landing_root.replace("\\", "/") == str(tmp_path / "landing").replace("\\", "/") + "/housing/repairs"
    )


def test_a_local_run_keeps_logs_and_checkpoints_local(tmp_path, monkeypatch):
    """A stream checkpoint under the cloud {log_root} landed in one folder every run shared, so
    each later run read nothing."""
    from lakelogic.core.registry import DomainRegistry

    monkeypatch.setenv("LAKELOGIC_LANDING_ROOT", str(tmp_path / "landing"))
    monkeypatch.setenv("LAKELOGIC_CHECKPOINT_ROOT", str(tmp_path / "checkpoints"))
    reg = DomainRegistry.from_yaml(_system_yaml(tmp_path), environment="dev")
    assert reg.storage.log_root.replace("\\", "/") == (
        str(tmp_path / "checkpoints").replace("\\", "/") + "/_logs/housing/repairs"
    )


def test_without_the_setting_the_declared_landing_is_kept(tmp_path, monkeypatch):
    from lakelogic.core.registry import DomainRegistry

    monkeypatch.delenv("LAKELOGIC_LANDING_ROOT", raising=False)
    reg = DomainRegistry.from_yaml(_system_yaml(tmp_path), environment="dev")
    assert reg.storage.landing_root == "/Volumes/cat_housing/files/landing/repairs"


def test_run_log_dir_setting_writes_the_ingest_payload(tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace

    from lakelogic.core.run_log import write_run_log

    monkeypatch.setenv("LAKELOGIC_RUN_LOG_DIR", str(tmp_path))
    report = {"run_id": "r1", "status": "succeeded", "counts": {"source": 4, "good": 3, "quarantined": 1}}
    contract = SimpleNamespace(metadata={}, quality=None, info=SimpleNamespace(title="Repairs", table_name="t"))
    write_run_log(report, contract, engine_name="polars")
    payload = json.loads((tmp_path / "ingest_r1.json").read_text(encoding="utf-8"))
    assert payload["status"] == "success"
    assert payload["rows_quarantined"] == 1


def test_without_the_run_log_dir_setting_no_ingest_file_is_written(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from lakelogic.core.run_log import write_run_log

    monkeypatch.delenv("LAKELOGIC_RUN_LOG_DIR", raising=False)
    monkeypatch.chdir(tmp_path)
    write_run_log(
        {"run_id": "r2", "status": "success"}, SimpleNamespace(metadata={}, quality=None), engine_name="polars"
    )
    assert not list(tmp_path.rglob("ingest_*.json"))


def test_unix_timestamp_runs_on_polars():
    """A row rule written for Spark (LakeCouncil silver repairs: completed after reported, net of
    pauses) runs on polars: UNIX_TIMESTAMP(ts) becomes EXTRACT(EPOCH FROM ts)."""
    from lakelogic.engines.polars import PolarsAdapter

    df = pl.DataFrame(
        {
            "reported_at": [dt.datetime(2026, 1, 1, 0)],
            "completed_at": [dt.datetime(2026, 1, 1, 3)],
            "paused_hours": [2.0],
        }
    )
    sql = PolarsAdapter._normalize_sql(
        "SELECT UNIX_TIMESTAMP(completed_at)-UNIX_TIMESTAMP(reported_at) >= COALESCE(paused_hours,0)*3600 AS ok FROM t"
    )
    assert pl.SQLContext(t=df).execute(sql, eager=True)["ok"].to_list() == [True]


@pytest.mark.parametrize(
    "left_alone", ["UNIX_TIMESTAMP()", "UNIX_TIMESTAMP(s, 'yyyy-MM-dd')", "unix_timestamp(f(a, b)"]
)
def test_unix_timestamp_forms_epoch_cannot_express_are_left_alone(left_alone):
    from lakelogic.engines.polars import _unix_timestamp_to_epoch

    assert _unix_timestamp_to_epoch(left_alone) == left_alone
