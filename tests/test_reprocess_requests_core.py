"""Reprocess request files: a generated file in reprocess/ beside contracts/ runs once per table,
is recorded in the run log, waits for its upstream tables, and is never written to."""

import sqlite3

import polars as pl
import pytest
import yaml

from lakelogic import DataProcessor
from lakelogic.core.reprocess_requests import done_tables, find_folder, parse, pending, requests_for
from lakelogic.core.run_log import write_run_log

pytest.importorskip("duckdb")


def _contract(db, log):
    return {
        "version": "1.0.0",
        "dataset": "rides",
        "info": {"title": "rides"},
        "source": {
            "type": "database",
            "path": f"sqlite:///{db.as_posix()}",
            "load_mode": "incremental",
            "watermark_field": "updated_at",
        },
        "model": {
            "fields": [
                {"name": "ride_id", "type": "long", "required": True},
                {"name": "updated_at", "type": "timestamp"},
            ]
        },
        "primary_key": ["ride_id"],
        "materialization": {"reprocess_date_column": "updated_at", "strategy": "merge"},
        "metadata": {"run_log_table": "run_log", "run_log_backend": "duckdb", "run_log_database": str(log)},
    }


def _request(folder, rid, **kw):
    folder.mkdir(parents=True, exist_ok=True)
    body = {"id": rid, "from": "2026-10-15", "run": "auto", "tables": ["rides"], **kw}
    path = folder / f"{rid}.yaml"
    path.write_text(yaml.safe_dump(body), encoding="utf-8")
    return path


def _run(contract, **kw):
    proc = DataProcessor(engine="duckdb", contract=contract)
    good = proc.run_source(**kw)[0]
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
    rows = (good if isinstance(good, pl.DataFrame) else good.pl()).height
    return rows, proc


def _source(tmp_path):
    db = tmp_path / "src.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE rides (ride_id INTEGER PRIMARY KEY, updated_at TEXT)")
    con.executemany("INSERT INTO rides VALUES (?, ?)", [(i, f"2026-10-{1 + i % 20:02d} 09:00:00") for i in range(40)])
    con.commit()
    con.close()
    return db


def _stages(log):
    import duckdb

    con = duckdb.connect(str(log))
    try:
        return [r[0] for r in con.execute("select stage from run_log").fetchall()]
    finally:
        con.close()


@pytest.fixture
def setup(tmp_path, monkeypatch):
    folder = tmp_path / "reprocess"
    folder.mkdir()
    monkeypatch.setenv("LAKELOGIC_REPROCESS_DIR", str(folder))
    db, log = _source(tmp_path), tmp_path / "log.duckdb"
    return folder, _contract(db, log), log


def test_auto_request_runs_once_and_the_file_is_untouched(setup):
    folder, c, log = setup
    _run(c)  # normal first load, before the request exists
    path = _request(folder, "rp-1", reason="new column")
    before = path.read_bytes()
    rows, proc = _run(c)
    assert rows == 12  # Oct 15..20, two rides a day
    assert _run(c)[0] == 0  # done: back on the watermark
    assert _stages(log).count("reprocess") == 1
    assert path.read_bytes() == before  # status lives in the run log, never in the file


def test_failed_attempt_is_retried(setup):
    folder, c, log = setup
    req = parse({"id": "rp-x", "from": "2026-10-15", "to": "2026-10-20", "tables": ["rides"]})
    rides = _C(None)
    rides.dataset = "rides"
    failed = [
        {
            "stage": "reprocess",
            "status": "failed",
            "report_json": '{"incremental_metadata": {"reprocess_request_id": "rp-x", "reprocess_table": "rides"}}',
        }
    ]
    assert pending(rides, engine_name="duckdb", environment="", requests=[req], rows=failed).id == "rp-x"


def test_manual_request_waits_until_named(setup):
    folder, c, log = setup
    _request(folder, "rp-2", run="manual")
    _run(c)
    _run(c)
    assert "reprocess" not in _stages(log)
    assert _run(c, reprocess_request="rp-2")[0] == 12
    assert _stages(log).count("reprocess") == 1


def test_ask_is_read_as_manual():
    assert parse({"id": "a", "from": "2026-01-01", "run": "ask", "tables": ["t"]}).run == "manual"


def test_unknown_named_request_is_refused(setup):
    folder, c, log = setup
    _request(folder, "rp-3")
    with pytest.raises(ValueError):
        _run(c, reprocess_request="nope")


def test_auto_request_over_the_size_limit_waits(setup, monkeypatch):
    folder, c, log = setup
    monkeypatch.setenv("LAKELOGIC_REPROCESS_AUTO_MAX_DAYS", "3")
    _request(folder, "rp-4", **{"from": "2026-10-01", "to": "2026-10-20"})
    _run(c)
    _run(c)
    assert "reprocess" not in _stages(log)


def test_request_named_for_the_whole_run(setup, monkeypatch):
    folder, c, log = setup
    _request(folder, "rp-5", run="manual")
    _run(c)
    monkeypatch.setenv("LAKELOGIC_REPROCESS_REQUEST", "rp-5")
    assert _run(c)[0] == 12
    monkeypatch.setenv("LAKELOGIC_REPROCESS_REQUEST", "another-request")
    assert _run(c)[0] == 0  # it does not list this contract: a normal run


def test_request_for_other_tables_is_ignored(setup):
    folder, c, log = setup
    _request(folder, "rp-6", tables=["housing/repairs/silver_repairs_job"])
    _run(c)
    _run(c)
    assert "reprocess" not in _stages(log)


def test_bad_file_is_skipped_not_fatal(setup):
    folder, c, log = setup
    (folder / "broken.yaml").write_text("id: [unclosed", encoding="utf-8")
    _request(folder, "rp-7")
    _run(c)
    assert _stages(log).count("reprocess") == 1


# ── The chain: a table waits for the tables before it, or the ones it names in `after` ─────


def _rows(*done):
    return [
        {
            "stage": "reprocess",
            "status": "success",
            "report_json": '{"incremental_metadata": {"reprocess_request_id": "rp-c", "reprocess_table": "%s"}}' % t,
        }
        for t in done
    ]


class _C:
    def __init__(self, path):
        self._contract_path = path
        self.dataset = None


CHAIN = parse(
    {
        "id": "rp-c",
        "from": "2026-03-01",
        "to": "2026-03-31",
        "tables": [
            "housing/repairs/silver_repairs_job",
            "housing/repairs/gold_fact_repairs",
            {"contract": "housing/assets/gold_asset_condition.yaml", "after": ["housing/repairs/silver_repairs_job"]},
        ],
    }
)


def _pending(path, rows):
    return pending(_C(path), engine_name="duckdb", environment="dev", requests=[CHAIN], rows=rows)


def test_downstream_waits_for_upstream():
    gold = "/ws/contracts/housing/repairs/gold_fact_repairs.yaml"
    assert _pending(gold, []) is None
    assert _pending(gold, _rows("housing/repairs/silver_repairs_job")).table == "housing/repairs/gold_fact_repairs"


def test_after_overrides_list_order():
    other = "/ws/contracts/housing/assets/gold_asset_condition.yaml"
    assert _pending(other, _rows("housing/repairs/silver_repairs_job")).table == "housing/assets/gold_asset_condition"


def test_a_table_done_is_not_run_again():
    silver = "/ws/contracts/housing/repairs/silver_repairs_job.yaml"
    assert _pending(silver, []).table == "housing/repairs/silver_repairs_job"
    assert _pending(silver, _rows("housing/repairs/silver_repairs_job")) is None


def test_match_is_on_whole_path_segments():
    assert requests_for(_C("/ws/contracts/x/old_silver_repairs_job.yaml"), requests=[CHAIN]) == []


def test_done_tables_reads_only_this_request():
    rows = _rows("a") + [
        {
            "stage": "reprocess",
            "status": "success",
            "report_json": '{"incremental_metadata": {"reprocess_request_id": "rp-other", "reprocess_table": "b"}}',
        }
    ]
    assert done_tables(rows, "rp-c") == {"a"}


def test_folder_found_beside_contracts(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKELOGIC_REPROCESS_DIR", raising=False)
    (tmp_path / "reprocess").mkdir()
    (tmp_path / "contracts" / "housing").mkdir(parents=True)
    path = tmp_path / "contracts" / "housing" / "t.yaml"
    assert find_folder(_C(str(path))) == (tmp_path / "reprocess").resolve()


def test_parse_refuses_a_request_without_tables():
    with pytest.raises(ValueError):
        parse({"id": "a", "from": "2026-01-01"})


def test_driver_has_the_option():
    import inspect

    from lakelogic.cli import driver

    assert "--reprocess-request" in inspect.getsource(driver)


def test_reprocess_run_records_request_table_and_checks(setup):
    import json

    import duckdb

    folder, c, log = setup
    c["primary_key"] = ["ride_id"]
    c["materialization"].update({"strategy": "merge", "format": "parquet", "target_path": str(folder.parent / "out")})
    proc = DataProcessor(engine="duckdb", contract=c)
    good, bad = proc.run_source()[:2]
    proc.materialize(good, bad)
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
    _request(folder, "rp-8", run="manual")
    proc = DataProcessor(engine="duckdb", contract=c)
    proc.run_source(reprocess_request="rp-8")
    checks = proc.last_report["incremental_metadata"]["reprocess_checks"]
    assert checks["after"]["rows"] == 12
    assert checks["after"]["duplicate_keys"] == 0
    assert checks["after"]["rows_per_day"]["2026-10-15"] == 2
    assert checks["before"] is not None and checks["before"]["rows"] == 12
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
    con = duckdb.connect(str(log))
    raw = [r[0] for r in con.execute("select report_json from run_log where stage='reprocess'").fetchall()]
    con.close()
    meta = (raw[0] if isinstance(raw[0], dict) else json.loads(raw[0]))["incremental_metadata"]
    assert meta["reprocess_request_id"] == "rp-8" and meta["reprocess_table"] == "rides"
    assert "reprocess_checks" in meta


def test_parse_refuses_a_placeholder_date():
    with pytest.raises(ValueError):
        parse({"id": "a", "from": "YYYY-MM-DD", "tables": ["t"]})


@pytest.mark.parametrize("strategy", ["overwrite", "append"])
def test_unpartitioned_overwrite_or_append_is_refused(setup, strategy):
    folder, c, log = setup
    c["materialization"]["strategy"] = strategy
    _request(folder, "rp-u")
    _run(c)
    _run(c)
    assert "reprocess" not in _stages(log)
    _request(folder, "rp-m", run="manual")
    with pytest.raises(ValueError, match="unpartitioned"):
        _run(c, reprocess_request="rp-m")


def test_partitioned_append_is_allowed(setup):
    folder, c, log = setup
    c["materialization"].update({"strategy": "append", "partition_by": ["updated_at"]})
    _run(c)
    _request(folder, "rp-p")
    assert _run(c)[0] == 12


@pytest.mark.parametrize("strategy", ["overwrite", "append"])
def test_manual_reprocess_by_dates_is_refused_on_an_unpartitioned_table(setup, strategy):
    folder, c, log = setup
    c["materialization"]["strategy"] = strategy
    _run(c)
    with pytest.raises(ValueError, match="unpartitioned"):
        _run(c, reprocess_from="2026-10-15")


def test_manual_reprocess_by_dates_runs_on_merge(setup):
    folder, c, log = setup
    _run(c)
    assert _run(c, reprocess_from="2026-10-15")[0] == 12


def test_history_table_waits_for_a_person():
    req = parse({"id": "rp-h", "from": "2026-10-15", "to": "2026-10-20", "tables": ["dim"]})

    class Mat:
        strategy = "scd2"
        partition_by = []

    class D:
        dataset = "dim"
        _contract_path = None
        materialization = Mat()

    assert pending(D(), engine_name="polars", environment="", requests=[req], rows=[]) is None
    assert pending(D(), engine_name="polars", environment="", requests=[req], rows=[], named="rp-h").id == "rp-h"


def test_lakelogic_payload_carries_the_request_and_table():
    from lakelogic.core.run_log import build_observatory_payload

    report = {
        "dataset": "rides",
        "stage": "reprocess",
        "counts": {},
        "incremental_metadata": {
            "reprocess_request_id": "rp-9",
            "reprocess_table": "rides",
            "reprocess_from": "2026-10-15",
            "to_version": 7,
        },
    }
    meta = build_observatory_payload(report, None, "success", {})["metadata"]
    assert meta["stage"] == "reprocess"
    assert meta["incremental_metadata"] == {
        "reprocess_request_id": "rp-9",
        "reprocess_table": "rides",
        "reprocess_from": "2026-10-15",
    }


def test_manual_run_with_the_same_window_counts_towards_the_request(setup):
    folder, c, log = setup
    _run(c)
    _request(folder, "rp-m")  # auto: the next scheduled run would carry it out
    rows, proc = _run(c, reprocess_from="2026-10-15")
    assert rows == 12
    assert proc.last_report["incremental_metadata"].get("reprocess_request_id") == "rp-m"
    # The hand run counted: the next scheduled run does not reprocess the table again.
    assert _run(c)[0] == 0
    assert _stages(log).count("reprocess") == 1


def test_manual_run_with_another_window_is_not_recorded_against_a_request(setup):
    folder, c, log = setup
    _run(c)
    _request(folder, "rp-n", run="manual")
    _, proc = _run(c, reprocess_from="2026-10-16")
    assert "reprocess_request_id" not in (proc.last_report.get("incremental_metadata") or {})


def test_plan_lists_requests_and_table_order_without_running():
    from lakelogic.core.reprocess_requests import describe

    req = parse(
        {
            "id": "rp-p",
            "from": "2026-10-15",
            "to": "2026-10-20",
            "reason": "new column",
            "tables": ["a", "b", {"contract": "c", "after": ["a"]}],
        }
    )
    out = describe([req])
    assert "rp-p: from 2026-10-15 to 2026-10-20 (next scheduled run). new column" in out
    assert "  2. b  after a" in out and "  3. c  after a" in out
    assert describe([]) == "No reprocess requests found."
    big = parse({"id": "rp-big", "from": "2025-01-01", "to": "2025-12-31", "tables": ["a"]})
    assert "waits for a person" in describe([big])


def test_driver_has_a_plan_option():
    import inspect

    from lakelogic.cli import driver

    assert "--reprocess-plan" in inspect.getsource(driver)


def test_targeted_request_reads_only_the_named_records(setup):
    folder, c, log = setup
    _run(c)
    _request(folder, "rp-t", only={"column": "ride_id", "values": [15, 35]})
    rows, proc = _run(c)
    assert rows == 2
    meta = proc.last_report["incremental_metadata"]
    assert meta["reprocess_request_id"] == "rp-t"
    assert meta["reprocess_checks"]["only"] == {"column": "ride_id", "values": ["15", "35"]}
    assert _run(c)[0] == 0  # done once


@pytest.mark.parametrize("strategy", ["overwrite", "append"])
def test_targeted_request_is_refused_on_a_table_that_is_not_merge(setup, strategy):
    folder, c, log = setup
    c["materialization"]["strategy"] = strategy
    c["materialization"]["partition_by"] = ["updated_at"]  # even partitioned: other records would go
    c["materialization"]["target_path"] = str(log.parent / "out")
    c["materialization"]["format"] = "parquet"
    _run(c)
    _request(folder, "rp-t2", only={"column": "ride_id", "values": [15]})
    with pytest.raises(ValueError, match="needs a merge table"):
        _run(c, reprocess_request="rp-t2")


def test_targeted_column_must_exist_unless_the_table_names_its_own(setup):
    from lakelogic.core.reprocess_requests import unsafe_targeted

    folder, c, log = setup
    proc = DataProcessor(engine="duckdb", contract=c)
    assert "not in this table" in unsafe_targeted(proc.contract, "house_id")
    assert unsafe_targeted(proc.contract, "ride_id") is None
    req = parse(
        {
            "id": "rp-c",
            "from": "2026-10-15",
            "only": {"column": "house_id", "values": [1]},
            "tables": [{"contract": "rides", "column": "ride_id"}],
        }
    )
    assert requests_for(proc.contract, requests=[req])[0].column == "ride_id"


def test_delete_removes_only_the_named_records_in_the_window(tmp_path):
    from lakelogic.core.reprocess_requests import delete_targeted

    target = tmp_path / "t.parquet"
    pl.DataFrame({"id": [1, 1, 2, 3], "day": ["2026-10-01", "2026-10-20", "2026-10-20", "2026-10-20"]}).write_parquet(
        target
    )

    class Mat:
        strategy = "merge"
        target_path = str(target)
        format = "parquet"

    class C:
        materialization = Mat()

    import lakelogic.core.materialization as m

    orig = m._resolve_target
    m._resolve_target = lambda contract, override_path=None: (str(target), "parquet")
    try:
        n = delete_targeted(C(), "id", ["1", "2"], date_col="day", reprocess_from="2026-10-15")
    finally:
        m._resolve_target = orig
    assert n == 2
    left = pl.read_parquet(target).sort(["id", "day"])
    assert left.rows() == [(1, "2026-10-01"), (3, "2026-10-20")]


def test_manual_values_on_an_overwrite_table_are_refused(setup):
    folder, c, log = setup
    c["materialization"]["strategy"] = "overwrite"
    c["materialization"]["target_path"] = str(log.parent / "out.parquet")
    c["materialization"]["format"] = "parquet"
    _run(c)
    with pytest.raises(ValueError, match="needs a merge table"):
        _run(c, reprocess_column="ride_id", reprocess_values=["15"])


def test_delete_on_delta_removes_only_the_named_records_in_the_window(tmp_path):
    pytest.importorskip("deltalake")
    from lakelogic.core.reprocess_requests import delete_targeted

    target = tmp_path / "t"
    pl.DataFrame({"id": [1, 1, 2, 3], "day": ["2026-10-01", "2026-10-20", "2026-10-20", "2026-10-20"]}).write_delta(
        str(target)
    )
    import lakelogic.core.materialization as m

    orig = m._resolve_target
    m._resolve_target = lambda contract, override_path=None: (str(target), "delta")
    try:
        n = delete_targeted(object(), "id", ["1", "2"], date_col="day", reprocess_from="2026-10-15")
    finally:
        m._resolve_target = orig
    assert n == 2
    assert pl.read_delta(str(target)).sort(["id", "day"]).rows() == [(1, "2026-10-01"), (3, "2026-10-20")]


def test_targeted_request_on_a_delta_merge_table_rewrites_only_the_named_records(setup, tmp_path):
    pytest.importorskip("deltalake")
    folder, c, log = setup
    target = tmp_path / "rides_delta"
    c["materialization"].update({"target_path": str(target), "format": "delta"})
    proc = DataProcessor(engine="duckdb", contract=c)
    good = proc.run_source()[0]
    proc.materialize(good, None)
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
    before = pl.read_delta(str(target)).height
    _request(folder, "rp-d", only={"column": "ride_id", "values": [15, 35]})
    proc = DataProcessor(engine="duckdb", contract=c)
    good = proc.run_source()[0]
    assert (good if isinstance(good, pl.DataFrame) else good.pl()).height == 2
    proc.materialize(good, None)
    assert proc.last_report["incremental_metadata"]["reprocess_only"]["deleted"] == 2
    after = pl.read_delta(str(target))
    assert after.height == before  # every other ride untouched, the two rewritten, none doubled
    assert after.filter(pl.col("ride_id").is_in([15, 35])).height == 2


def test_window_request_on_a_delta_merge_table_keeps_every_row_once(setup, tmp_path):
    pytest.importorskip("deltalake")
    folder, c, log = setup
    target = tmp_path / "rides_delta_w"
    c["materialization"].update({"target_path": str(target), "format": "delta"})
    proc = DataProcessor(engine="duckdb", contract=c)
    proc.materialize(proc.run_source()[0], None)
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
    _request(folder, "rp-w")
    proc = DataProcessor(engine="duckdb", contract=c)
    good = proc.run_source()[0]
    assert (good if isinstance(good, pl.DataFrame) else good.pl()).height == 12
    proc.materialize(good, None)
    after = pl.read_delta(str(target))
    assert after.height == 40 and after["ride_id"].n_unique() == 40
    checks = proc.last_report["incremental_metadata"]["reprocess_checks"]
    assert checks["before"]["rows"] == 12 and checks["after"]["rows"] == 12


def _iceberg(c, tmp_path):
    pytest.importorskip("pyiceberg")
    pytest.importorskip("sqlalchemy")
    wh = tmp_path / "warehouse"
    wh.mkdir()
    c["materialization"].update({"target_path": "table:local.rides_ns.rides", "format": "iceberg"})
    c["metadata"].update(
        {
            "iceberg_catalog_type": "sql",
            "iceberg_catalog_uri": f"sqlite:///{(tmp_path / 'cat.db').as_posix()}",
            "iceberg_catalog_warehouse": wh.as_uri(),
            # pyarrow's file IO misreads Windows file URIs; fsspec does not.
            "iceberg_catalog_properties": {"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
        }
    )
    return c


def _iceberg_rows(c):
    from lakelogic.core.materialization import _iceberg_catalog

    proc = DataProcessor(engine="duckdb", contract=c)
    cat, ident, _ = _iceberg_catalog("local.rides_ns.rides", proc.contract)
    return pl.from_arrow(cat.load_table(ident).scan().to_arrow())


def test_targeted_request_on_an_iceberg_catalogue_table_rewrites_only_the_named_records(setup, tmp_path):
    folder, c, log = setup
    c = _iceberg(c, tmp_path)
    proc = DataProcessor(engine="duckdb", contract=c)
    proc.materialize(proc.run_source()[0], None)
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
    assert _iceberg_rows(c).height == 40
    _request(folder, "rp-i", only={"column": "ride_id", "values": [15, 35]})
    proc = DataProcessor(engine="duckdb", contract=c)
    proc.materialize(proc.run_source()[0], None)
    assert proc.last_report["incremental_metadata"]["reprocess_only"]["deleted"] == 2
    after = _iceberg_rows(c)
    assert after.height == 40 and after["ride_id"].n_unique() == 40


def test_path_iceberg_table_is_refused_for_a_targeted_delete(tmp_path):
    from lakelogic.core.reprocess_requests import delete_targeted

    import lakelogic.core.materialization as m

    target = tmp_path / "ice"
    target.mkdir()
    orig = m._resolve_target
    m._resolve_target = lambda contract, override_path=None: (str(target), "iceberg")
    try:
        with pytest.raises(ValueError, match="no catalogue"):
            delete_targeted(object(), "id", ["1"])
    finally:
        m._resolve_target = orig


def test_date_filter_uses_the_date_column_when_records_are_named():
    """Fabric 2026-12-23: with named records, the window filter compared the record column
    (order_id) with dates, read nothing, and the delete then removed the record for good."""
    import polars as pl

    from lakelogic import DataProcessor

    c = {
        "version": "1.0.0",
        "dataset": "t",
        "info": {"title": "t"},
        "primary_key": ["order_id"],
        "model": {"fields": [{"name": "order_id", "type": "long"}, {"name": "order_date", "type": "date"}]},
        "materialization": {"strategy": "merge", "reprocess_date_column": "order_date"},
    }
    proc = DataProcessor(engine="polars", contract=c)
    proc._reprocess_column = "order_id"
    df = pl.DataFrame({"order_id": [1, 2], "order_date": ["2026-12-22", "2026-11-01"]}).with_columns(
        pl.col("order_date").str.to_date()
    )
    out = proc._apply_reprocess_date_filter(df, "2026-12-18", None)
    assert out["order_id"].to_list() == [1]


def test_nothing_is_deleted_when_the_rewrite_read_no_rows(tmp_path):
    from types import SimpleNamespace

    from lakelogic import DataProcessor
    from lakelogic.core.processor import _frame_is_empty
    import polars as pl

    assert _frame_is_empty(pl.DataFrame({"a": []})) is True
    assert _frame_is_empty(pl.DataFrame({"a": [1]})) is False
    target = tmp_path / "t.parquet"
    pl.DataFrame({"order_id": [1, 2]}).write_parquet(target)
    c = {
        "version": "1.0.0",
        "dataset": "t",
        "info": {"title": "t"},
        "primary_key": ["order_id"],
        "model": {"fields": [{"name": "order_id", "type": "long"}]},
        "materialization": {"strategy": "merge", "format": "parquet", "target_path": str(target)},
    }
    proc = DataProcessor(engine="polars", contract=c)
    proc._reprocess_request = SimpleNamespace(id="rp-x", only={"column": "order_id", "values": [1]})
    proc._reprocess_column = "order_id"
    proc.last_report = {}
    proc._delete_targeted_records(True)
    assert pl.read_parquet(target)["order_id"].to_list() == [1, 2]
    assert proc.last_report["incremental_metadata"]["reprocess_delete_skipped"]


def test_a_table_waiting_on_another_domain_looks_in_that_domains_run_log(monkeypatch):
    """Each domain can keep its own run log. A finance table waiting on a payments table looked
    only in finance's log, so it waited for ever."""
    from types import SimpleNamespace

    from lakelogic.core import telemetry_replay

    contract = SimpleNamespace(
        dataset="gold_ledger",
        materialization=SimpleNamespace(strategy="merge"),
        _contract_path=None,
        metadata={"run_log_table": "`lake_finance`.lakelogic.lakelogic_run_log", "run_log_backend": "spark"},
    )
    req = parse(
        {
            "id": "rp-1",
            "from": "2026-12-20",
            "to": "2026-12-22",
            "tables": [
                "payments/stripe/silver_payment",
                {"contract": "finance/ledger/gold_ledger", "after": ["payments/stripe/silver_payment"]},
            ],
        }
    )
    done = {
        "stage": "reprocess",
        "status": "success",
        "report_json": {
            "incremental_metadata": {
                "reprocess_request_id": "rp-1",
                "reprocess_table": "payments/stripe/silver_payment",
            }
        },
    }
    logs, asked = {}, []

    def read(backend, table, env, **kw):
        asked.append(table)
        if table not in logs:
            raise RuntimeError("no such table")
        return logs[table]

    monkeypatch.setattr(telemetry_replay, "read_rows", read)

    def ask():
        return pending(
            contract,
            engine_name="spark",
            environment="dev",
            requests=[req],
            contract_path="/x/finance/ledger/gold_ledger.yaml",
        )

    finance, payments = (f"`lake_{d}`.lakelogic.lakelogic_run_log" for d in ("finance", "payments"))
    asked_names = lambda: {a.replace("`", "") for a in asked}  # noqa: E731
    logs[finance] = logs[finance.replace("`", "")] = []
    assert ask() is None  # the other log cannot be read: it waits
    assert any("lake_payments" in a for a in asked_names())
    logs[payments] = logs[payments.replace("`", "")] = []
    assert ask() is None  # not done there yet
    logs[payments] = logs[payments.replace("`", "")] = [done]
    assert ask().id == "rp-1"


def test_the_other_domains_log_name():
    from lakelogic.core.reprocess_requests import _name_for_domain

    assert _name_for_domain("`lake_claims`.lakelogic.log", "claims", "finance") == "`lake_finance`.lakelogic.log"
    assert _name_for_domain("main.claims.log", "claims", "finance") == "main.finance.log"
    assert _name_for_domain("claims_co_claims.x.log", "claims", "finance") == "claims_co_finance.x.log"
    assert _name_for_domain("lake.lakelogic.log", "claims", "finance") is None  # one log for all
    assert _name_for_domain(None, "claims", "finance") is None
