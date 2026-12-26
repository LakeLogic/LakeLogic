"""Settings that used to be accepted and then do nothing (2026-12-26).

Two fresh agents given only the published guide built pipelines whose mistakes Core reported as
success: unmasked emails, rules that never ran, reprocessed files loaded twice. Each test here
is one of those, on every engine.
"""

import datetime as dt
import json
import os
import sqlite3
import time

import polars as pl
import pytest

from lakelogic import DataProcessor

RUN_SPARK = os.environ.get("RUN_SPARK_TESTS", "").strip().lower() in ("1", "true", "yes")
ENGINES = [
    "polars",
    "duckdb",
    pytest.param("spark", marks=pytest.mark.skipif(not RUN_SPARK, reason="needs a real Spark JVM")),
]
every_engine = pytest.mark.parametrize("engine", ENGINES)

ROWS = [(1, -5.0, "a"), (2, 10.0, "b"), (3, 20.0, "zz")]
FIELDS = [
    {"name": "id", "type": "long"},
    {"name": "amount", "type": "double"},
    {"name": "code", "type": "string"},
]


def _contract(**extra):
    return {
        "version": "1.0.0",
        "info": {"title": "t", "table_name": "t"},
        "model": {"fields": FIELDS},
        **extra,
    }


def _frame(engine, rows=ROWS, names=("id", "amount", "code")):
    if engine == "spark":
        from pyspark.sql import SparkSession

        return SparkSession.builder.getOrCreate().createDataFrame(rows, list(names))
    return pl.DataFrame(rows, schema=list(names), orient="row")


def _rows(frame):
    if isinstance(frame, pl.DataFrame):
        return frame.to_dicts()
    if hasattr(frame, "collect") and hasattr(frame, "sparkSession"):
        return [r.asDict() for r in frame.collect()]
    return frame.pl().to_dicts()


def _run(engine, contract, frame=None):
    proc = DataProcessor(contract, engine=engine)
    result = proc.run(_frame(engine) if frame is None else frame)
    return proc, _rows(result.good), _rows(result.bad)


# ── Dataset rules ────────────────────────────────────────────────────────────


@every_engine
@pytest.mark.parametrize(
    "rule, passes",
    [
        ({"name": "r", "sql": "SELECT COUNT(*) = 3 FROM source"}, True),
        ({"name": "r", "sql": "SELECT COUNT(*) = 4 FROM source"}, False),
        # a number and nothing to judge it by is not a pass
        ({"name": "r", "sql": "SELECT COUNT(*) FROM source WHERE amount < 0"}, False),
        ({"name": "r", "sql": "SELECT COUNT(*) FROM source", "must_be_less_than": 4}, True),
        ({"row_count_between": {"min": 3}}, True),
        ({"row_count_between": {"min": 4}}, False),
        ({"row_count_between": {"max": 3}}, True),
        ({"row_count_between": {"max": 2}}, False),
        ({"null_ratio": {"field": "code", "max": 0}}, True),
    ],
)
def test_a_dataset_rule_passes_only_when_it_holds(engine, rule, passes):
    contract = _contract(quality={"fail_pipeline_on_dataset_error": True, "dataset_rules": [rule]})
    if passes:
        assert len(_run(engine, contract)[1]) == 3
    else:
        with pytest.raises(Exception, match="(?i)dataset|quality|rule"):
            _run(engine, contract)


def test_a_check_on_demand_gives_the_same_verdict_as_a_run():
    import duckdb

    from lakelogic.core.rule_check import DuckDBExecutor, check_rules

    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT 1 AS id")
    rules = [
        {"name": "yes", "sql": "SELECT COUNT(*) = 1 FROM source"},
        {"name": "no", "sql": "SELECT COUNT(*) = 2 FROM source"},
        {"name": "no_limit", "sql": "SELECT COUNT(*) FROM source"},
        {"null_ratio": {"field": "id", "max": 0, "name": "never_empty"}},
    ]
    found = check_rules(DuckDBExecutor(con), "t", {"quality": {"dataset_rules": rules}})["rule_results"]
    assert {r["name"]: r["status"] for r in found} == {
        "yes": "passed",
        "no": "failed",
        "no_limit": "not_evaluated",
        "never_empty": "passed",
    }


# ── Masking ──────────────────────────────────────────────────────────────────


def _masked(value):
    fields = [FIELDS[0], {"name": "code", "type": "string", "pii": True, "masking": value}]
    return _contract(model={"fields": fields})


@every_engine
@pytest.mark.parametrize("value", ["nullfy", "encrypt"])
def test_a_masking_value_that_cannot_be_applied_never_writes_the_real_value(engine, value, monkeypatch):
    """A misspelled value, and ``encrypt`` with no key: both used to write the data unmasked."""
    monkeypatch.delenv("LAKELOGIC_PII_KEY", raising=False)
    monkeypatch.setenv("LAKELOGIC_ON_CONTRACT_MISTAKE", "warn")  # the engine itself must refuse
    frame = _frame(engine, [(1, "a@example.com")], ("id", "code"))
    try:
        _, good, bad = _run(engine, _masked(value), frame)
    except Exception:
        return
    assert "a@example.com" not in json.dumps(good + bad, default=str)


# ── Lookup and step order ────────────────────────────────────────────────────


@every_engine
@pytest.mark.parametrize("phase", ["pre", "post"])
def test_a_lookup_fills_its_default_in_either_phase(engine, phase, tmp_path):
    ref = (tmp_path / "ref.parquet").as_posix()
    pl.DataFrame({"code": ["a"], "nm": ["Alpha"]}).write_parquet(ref)
    step = {"field": "nm", "reference": "ref", "on": "code", "key": "code", "value": "nm", "default_value": "none"}
    contract = _contract(
        links=[{"name": "ref", "path": ref, "type": "parquet"}],
        transformations=[{"phase": phase, "lookup": step}],
    )
    good = _run(engine, contract)[1]
    assert {r["id"]: r["nm"] for r in good} == {1: "Alpha", 2: "none", 3: "none"}


@every_engine
def test_a_rollup_before_validation_runs(engine):
    """``phase: pre`` rollups were skipped with no message: every source row came through."""
    contract = _contract(
        model={"fields": [{"name": "code", "type": "string"}, {"name": "total", "type": "double"}]},
        transformations=[
            {
                "phase": "pre",
                "rollup": {"group_by": ["code"], "aggregations": {"total": "SUM(amount)"}},
            }
        ],
    )
    frame = _frame(engine, [(1, 1.0, "a"), (2, 2.0, "a"), (3, 5.0, "b")])
    good = _run(engine, contract, frame)[1]
    assert {r["code"]: r["total"] for r in good} == {"a": 3.0, "b": 5.0}


@every_engine
def test_a_split_can_be_exploded(engine):
    contract = _contract(
        model={"fields": [{"name": "id", "type": "long"}, {"name": "tag", "type": "string"}]},
        transformations=[
            {"phase": "pre", "split": {"field": "tags", "output": "tag", "delimiter": "|"}},
            {"phase": "pre", "explode": {"field": "tag"}},
        ],
    )
    good = _run(engine, contract, _frame(engine, [(1, "x|y"), (2, "z")], ("id", "tags")))[1]
    assert sorted((r["id"], r["tag"]) for r in good) == [(1, "x"), (1, "y"), (2, "z")]


# ── Service levels ───────────────────────────────────────────────────────────


@every_engine
@pytest.mark.parametrize(
    "limits, passed", [({"min_rows": 3}, True), ({"min_rows": 4}, False), ({"max_rows": 2}, False)]
)
def test_a_row_count_service_level_is_measured(engine, limits, passed):
    proc, _, _ = _run(engine, _contract(service_levels={"row_count": limits}))
    assert proc.last_report["slos"]["row_count"]["passed"] is passed


# ── Loads ────────────────────────────────────────────────────────────────────


def _land(folder, name, rows):
    folder.mkdir(parents=True, exist_ok=True)
    body = "".join(f"{i},{day},{amt}\n" for i, day, amt in rows)
    (folder / f"{name}.csv").write_text("id,day,amt\n" + body)
    time.sleep(1.1)  # files are told apart by their modified time, in whole seconds on some systems


def _bronze(root, **materialization):
    return {
        "version": "1.0.0",
        "dataset": "o",
        "info": {"title": "o", "table_name": "o", "target_layer": "bronze"},
        "source": {
            "type": "landing",
            "path": f"{root}/land/*.csv",
            "format": "csv",
            "load_mode": "incremental",
        },
        "model": {
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "day", "type": "date"},
                {"name": "amt", "type": "double"},
            ]
        },
        "materialization": {
            "strategy": "append",
            "format": "delta",
            "target_path": f"{root}/out",
            **materialization,
        },
        "metadata": {
            "run_log_table": "rl",
            "run_log_backend": "duckdb",
            "run_log_database": f"{root}/log.duckdb",
        },
    }


def _load(contract, engine, **window):
    proc = DataProcessor(contract, engine=engine)
    good, bad = tuple(proc.run_source(**window))[:2]
    proc.materialize(good, bad)
    proc.write_run_log()
    return pl.read_delta(contract["materialization"]["target_path"])


@every_engine
def test_a_reprocessed_day_is_not_loaded_again_by_the_next_run(engine, tmp_path):
    root = tmp_path.as_posix()
    contract = _bronze(root, partition_by=["day"], reprocess_date_column="day")
    contract["schema_policy"] = {"evolution": "merge"}
    for n in (1, 2, 3):
        _land(tmp_path / "land", f"d{n}", [(f"{n}a", f"2026-01-0{n}", 1), (f"{n}b", f"2026-01-0{n}", 2)])
        _load(contract, engine)
    fixed = [("2a", "2026-01-02", 9), ("2b", "2026-01-02", 2), ("2c", "2026-01-02", 5)]
    _land(tmp_path / "land", "d2", fixed)

    assert _load(contract, engine, reprocess_from="2026-01-02", reprocess_to="2026-01-02").height == 7
    for _ in range(2):
        table = _load(contract, engine)
        assert table.height == 7
    assert table.filter(pl.col("id") == "2a")["amt"].to_list() == [9.0]

    # a new file afterwards still loads
    _land(tmp_path / "land", "d4", [("4a", "2026-01-04", 1)])
    assert _load(contract, engine).height == 8


@every_engine
def test_two_new_files_load_in_one_run(engine, tmp_path):
    contract = _bronze(tmp_path.as_posix())
    _land(tmp_path / "land", "a", [("1", "2026-01-01", 1)])
    assert _load(contract, engine).height == 1
    _land(tmp_path / "land", "b", [("2", "2026-01-01", 1)])
    _land(tmp_path / "land", "c", [("3", "2026-01-01", 1)])
    assert _load(contract, engine).height == 3


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_an_incremental_load_remembers_through_a_database_run_log(engine, tmp_path):
    source, target = tmp_path / "s.db", tmp_path / "t.db"
    con = sqlite3.connect(source)
    con.execute("CREATE TABLE o(id INT, upd TEXT)")
    con.executemany("INSERT INTO o VALUES(?,?)", [(1, "2026-01-01 00:00:00"), (2, "2026-01-02 00:00:00")])
    con.commit()
    url = "sqlite:///" + target.as_posix()
    contract = {
        "version": "1.0.0",
        "dataset": "o",
        "info": {"title": "o", "table_name": "o"},
        "source": {
            "type": "database",
            "path": "sqlite:///" + source.as_posix(),
            "load_mode": "incremental",
            "watermark_field": "upd",
        },
        "model": {"fields": [{"name": "id", "type": "long"}, {"name": "upd", "type": "timestamp"}]},
        "materialization": {"format": "database", "connection": url, "table": "o", "strategy": "append"},
        "metadata": {"run_log_backend": "database", "run_log_table": "rl", "run_log_connection": url},
    }
    seen = []
    for n in range(3):
        if n == 2:
            con.execute("INSERT INTO o VALUES(3,'2026-01-03 00:00:00')")
            con.commit()
        proc = DataProcessor(contract, engine=engine)
        good, bad = tuple(proc.run_source())[:2]
        proc.materialize(good, bad)
        proc.write_run_log()
        out = sqlite3.connect(target)
        seen.append(out.execute("SELECT COUNT(*) FROM o").fetchone()[0])
        out.close()
    con.close()
    assert seen == [2, 2, 3]


# ── A wrong key or value stops the run ───────────────────────────────────────

WRONG = [
    (_contract(quality={"row_rules": [{"range": {"field": "amount", "minimum": 0}}]}), "min"),
    (_contract(service_levels={"freshness": "banana"}), "banana"),
    (_masked("nullfy"), "nullify"),
]


@pytest.mark.parametrize("contract, says", WRONG)
def test_a_wrong_key_or_value_stops_the_run_and_names_the_fix(contract, says, monkeypatch):
    pytest.importorskip("olc.authoring")
    monkeypatch.delenv("LAKELOGIC_ON_CONTRACT_MISTAKE", raising=False)
    with pytest.raises(ValueError, match=says):
        _run("polars", contract)


OLD_KEYS = _contract(
    retention={"subject_identifier": "id"},
    transformations=[{"split": {"field": "code", "seperator": "|"}}],
)


def test_keys_olc_does_not_define_are_one_warning_and_kept_in_the_run_log(monkeypatch):
    pytest.importorskip("olc.authoring")
    monkeypatch.delenv("LAKELOGIC_ON_CONTRACT_MISTAKE", raising=False)
    from loguru import logger

    from lakelogic.core.run_log import report_json_payload

    said = []
    sink = logger.add(lambda m: said.append(m.record["message"]), level="WARNING")
    try:
        proc, good, _ = _run("polars", OLD_KEYS)
    finally:
        logger.remove(sink)
    said = [line for line in said if "OLC does not define" in line]
    assert len(good) == 3 and len(said) == 1
    assert "compliance.erasure.subject_id_column" in said[0] and "`seperator`" in said[0]
    assert "seperator" in str(report_json_payload(proc.last_report))


def test_keys_a_pipeline_adds_are_not_the_authors_mistake(tmp_path):
    pytest.importorskip("olc.authoring")
    from lakelogic.core.contract_mistakes import as_authored, unknown_keys

    path = tmp_path / "o.yaml"
    path.write_text("version: 1.0.0\ninfo: {title: t}\nmodel: {fields: [{name: id, type: long}]}\n")
    run = {"version": "1.0.0", "ownership": {}, "quarantine": {"mode": "x"}, "__file__": str(path)}
    assert unknown_keys(run) and unknown_keys(as_authored(run)) == []


def test_strict_stops_on_a_key_olc_does_not_define(monkeypatch):
    pytest.importorskip("olc.authoring")
    monkeypatch.setenv("LAKELOGIC_ON_CONTRACT_MISTAKE", "strict")
    with pytest.raises(ValueError, match="seperator"):
        _run("polars", OLD_KEYS)


def test_an_older_olc_does_not_stop_a_run(monkeypatch):
    import sys

    from lakelogic.core.contract_mistakes import contract_mistakes

    monkeypatch.setitem(sys.modules, "olc.authoring", None)
    assert contract_mistakes(WRONG[1][0]) == []


def test_every_type_core_reads_is_one_the_checker_accepts():
    authoring = pytest.importorskip("olc.authoring")
    from lakelogic.core.types import known_types

    assert [t for t in known_types() if not authoring.is_type(t)] == []


# ── Commands that said "success" ─────────────────────────────────────────────


def test_the_driver_exits_1_when_it_ran_nothing(tmp_path):
    from types import SimpleNamespace

    from lakelogic.cli.driver import _exit_when_nothing_ran

    registry = tmp_path / "_registry.yaml"
    registry.write_text("contracts: [{layer: bronze, entity: o, path: o.yaml}]\n")

    def ended(**metrics):
        return SimpleNamespace(summary={"metrics": metrics})

    with pytest.raises(SystemExit, match="entries:"):
        _exit_when_nothing_ran(ended(total_contracts=0), registry)
    with pytest.raises(SystemExit, match="1 contract"):
        _exit_when_nothing_ran(ended(total_contracts=2, failed=1), registry)
    _exit_when_nothing_ran(ended(total_contracts=2, successful=2), registry)


def test_freshness_reads_a_duration_in_words():
    from lakelogic.core.slo import _parse_duration_seconds

    day = int(dt.timedelta(days=1).total_seconds())
    assert _parse_duration_seconds("24 hours") == day
    assert _parse_duration_seconds("2 days") == 2 * day
