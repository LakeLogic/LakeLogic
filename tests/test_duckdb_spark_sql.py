"""Contracts are written in Spark SQL. On the DuckDB engine a function DuckDB does not have
(`SHA2(x, 256)`, `x RLIKE '...'`) errored, so a contract that runs on Databricks failed every
DuckDB run (LakeWell member match and customer feedback, 2026-12-03). SQL DuckDB refuses is
read as Spark and written as DuckDB; SQL it accepts runs exactly as written."""

import polars as pl

from lakelogic import DataProcessor
from lakelogic.engines.duckdb import DuckDBAdapter


def _run(sql, rows, fields):
    contract = {
        "version": "1.0.0",
        "info": {"title": "T", "table_name": "t"},
        "model": {"fields": fields},
        "transformations": [{"phase": "pre", "sql": sql}],
    }
    out = DataProcessor(engine="duckdb", contract=contract).run(rows)
    good = out[0] if isinstance(out, tuple) else out.good
    return good.to_dicts()


def test_spark_sha2_and_rlike_run_on_duckdb():
    rows = pl.DataFrame({"id": ["a", "b"], "email": ["x@y.com", None], "note": ["call 081-234-5678", "fine"]})
    got = _run(
        "SELECT id, SHA2(COALESCE(email, id), 256) AS h, note RLIKE '[0-9]{3}-[0-9]{3}-[0-9]{4}' AS has_phone FROM source",
        rows,
        [{"name": "id", "type": "string"}, {"name": "h", "type": "string"}, {"name": "has_phone", "type": "boolean"}],
    )
    by_id = {r["id"]: r for r in got}
    assert len(by_id["a"]["h"]) == 64 and by_id["a"]["has_phone"] is True and by_id["b"]["has_phone"] is False


def test_the_translation_writes_duckdb_functions():
    assert DuckDBAdapter._spark_to_duckdb("SELECT SHA2(x, 256) FROM t") == "SELECT SHA256(x) FROM t"


def test_sql_duckdb_already_accepts_runs_as_written(monkeypatch):
    calls = []
    monkeypatch.setattr(DuckDBAdapter, "_spark_to_duckdb", staticmethod(lambda sql: calls.append(sql) or sql))
    rows = pl.DataFrame({"id": ["a"]})
    assert _run("SELECT id FROM source", rows, [{"name": "id", "type": "string"}]) == [{"id": "a"}]
    assert calls == []  # never translated
