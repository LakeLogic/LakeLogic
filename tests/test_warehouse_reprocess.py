"""A reprocess request where the project writes its tables as warehouse SQL (BigQuery, Snowflake).
DuckDB stands in for the warehouse: the step sends plain SQL and reads rows back."""

import json
from types import SimpleNamespace

import duckdb
import pytest

from lakelogic import DataProcessor
from lakelogic.core import warehouse_reprocess as wr

REQ = """id: rp-1
from: 2026-12-22
to: 2026-12-22
tables:
  - contract: pay/stripe/contracts/silver/silver_pay
  - contract: fin/ledger/contracts/gold/gold_ledger
"""


def _contract(name="silver_pay", domain="pay", **over):
    c = {
        "version": "1.0.0",
        "dataset": name,
        "info": {"title": name, "domain": domain},
        "primary_key": ["id"],
        "source": {"type": "table", "path": "table:pay.bronze_pay", "load_mode": "incremental"},
        "model": {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "day", "type": "string"},
                {"name": "v", "type": "string"},
            ]
        },
        "materialization": {"strategy": "merge", "reprocess_date_column": "day"},
        "metadata": {"domain": domain, "run_log_table": f"{domain}.run_log", "run_log_backend": "snowflake"},
    }
    for k, v in over.items():
        c[k] = {**c[k], **v} if isinstance(v, dict) else v
    return c


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKELOGIC_REPROCESS_REQUEST", raising=False)
    monkeypatch.setenv("LAKELOGIC_ENV", "dev")
    (tmp_path / "reprocess").mkdir()
    (tmp_path / "reprocess" / "rp-1.yaml").write_text(REQ, encoding="utf-8")
    db = duckdb.connect()
    for d in ("pay", "fin"):
        db.execute(f"CREATE SCHEMA {d}")
        db.execute(
            f"CREATE TABLE {d}.run_log (stage VARCHAR, status VARCHAR, report_json VARCHAR, environment VARCHAR)"
        )
    db.execute(
        "CREATE TABLE pay.bronze_pay AS SELECT * FROM (VALUES (1,'2026-12-21','a'),(2,'2026-12-22','b'),"
        "(3,'2026-12-22','c')) t(id, day, v)"
    )
    db.execute("CREATE TABLE pay.silver_pay AS SELECT * FROM pay.bronze_pay WHERE id <> 3")
    return SimpleNamespace(root=tmp_path, db=db, query=lambda sql: db.execute(sql).fetchall())


def _begin(
    lake,
    contract,
    path="pay/stripe/contracts/silver/silver_pay.yaml",
    target="pay.silver_pay",
    source="table:pay.bronze_pay",
):
    proc = DataProcessor(contract, engine="polars")
    proc._resolved_environment = "dev"
    return proc, wr.begin(
        proc,
        dialect="snowflake",
        query=lake.query,
        target=target,
        source=source,
        contract_path=lake.root / "contracts" / path,
    )


def test_the_window_is_read_written_and_proved(lake):
    proc, rp = _begin(lake, _contract())
    assert [r[0] for r in lake.query(f"SELECT id FROM pay.bronze_pay WHERE {rp.predicate} ORDER BY 1")] == [2, 3]
    import polars as pl

    proc.run(pl.DataFrame({"id": [2, 3], "day": ["2026-12-22"] * 2, "v": ["b", "c"]}))
    lake.db.execute("INSERT INTO pay.silver_pay VALUES (3, '2026-12-22', 'c')")
    rp.record(proc)
    rep = proc.last_report
    inc = rep["incremental_metadata"]
    assert rep["stage"] == "reprocess"
    assert (inc["reprocess_request_id"], inc["reprocess_table"], inc["reprocess_from"]) == (
        "rp-1",
        "pay/stripe/contracts/silver/silver_pay",
        "2026-12-22",
    )
    checks = inc["reprocess_checks"]
    assert checks["before"]["rows_per_day"] == {"2026-12-22": 1}
    assert checks["after"]["rows_per_day"] == {"2026-12-22": 2}
    assert checks["after"]["duplicate_keys"] == 0 and checks["after"]["nulls"] == {"id": 0, "day": 0, "v": 0}


def _done(lake, domain, table):
    meta = {"incremental_metadata": {"reprocess_request_id": "rp-1", "reprocess_table": table}}
    lake.db.execute(f"INSERT INTO {domain}.run_log VALUES ('reprocess', 'succeeded', ?, 'dev')", [json.dumps(meta)])


def test_done_once_and_another_domain_waits_for_it(lake):
    lake.db.execute("CREATE TABLE fin.gold_ledger AS SELECT * FROM pay.silver_pay")
    ledger = _contract("gold_ledger", "fin", source={"path": "table:pay.silver_pay"})
    at = dict(
        path="fin/ledger/contracts/gold/gold_ledger.yaml", target="fin.gold_ledger", source="table:pay.silver_pay"
    )
    assert _begin(lake, ledger, **at)[1] is None  # payments has not done it
    _done(lake, "pay", "pay/stripe/contracts/silver/silver_pay")
    assert _begin(lake, _contract())[1] is None  # payments never does it twice
    assert _begin(lake, ledger, **at)[1] is not None  # finance sees it in payments' log


@pytest.mark.parametrize(
    "over",
    [
        {"materialization": {"strategy": "append", "partition_by": ["day"]}},
        {"materialization": {"strategy": "overwrite", "partition_by": ["day"]}},
        {"primary_key": []},
        {"materialization": {"reprocess_date_column": "not_there"}},
        {
            "transformations": [
                {"phase": "pre", "sql": "select date_trunc('month', day) m, count(*) n from source group by 1"}
            ]
        },
    ],
)
def test_what_cannot_be_repaired_in_place_runs_as_normal(lake, over):
    proc, rp = _begin(lake, _contract(**over))
    assert rp is None and not getattr(proc, "_is_reprocess", False)


def test_landing_files_wait_and_a_named_request_says_why(lake, monkeypatch):
    assert _begin(lake, _contract(source={"type": "landing"}), source="gs://b/x")[1] is None
    monkeypatch.setenv("LAKELOGIC_REPROCESS_REQUEST", "rp-1")
    with pytest.raises(ValueError, match="landing files"):
        _begin(lake, _contract(source={"type": "landing"}), source="gs://b/x")


def test_a_full_load_already_reads_the_window(lake):
    assert _begin(lake, _contract(source={"load_mode": "full"}))[1] is not None


def test_named_records_only(lake):
    (lake.root / "reprocess" / "rp-1.yaml").write_text(REQ + 'only: {column: id, values: ["3"]}\n', encoding="utf-8")
    _, rp = _begin(lake, _contract())
    assert lake.query(f"SELECT id FROM pay.bronze_pay WHERE {rp.predicate}") == [(3,)]


def test_bigquery_sql_is_quoted_and_escaped():
    req = SimpleNamespace(from_="2026-12-22", to=None, only={"values": ["O'Neil"]}, column="name")
    rp = wr.WarehouseReprocess(req, "day", ["id"], "p-1.d.t", "bigquery", lambda s: [])
    assert rp.predicate == (
        "SUBSTR(CAST(`day` AS STRING), 1, 10) >= '2026-12-22' AND CAST(`name` AS STRING) IN ('O\\'Neil')"
    )
