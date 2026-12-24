"""Raw Bronze (`server.cast_to_string`) on Spark keeps a JSON value the declared type cannot hold.

Found on a live Fabric workspace (2026-12-24): the reader was given the contract's types, so a
reserve sent as "TBC" was already NULL when Bronze turned it into text."""

import json

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from lakelogic import DataProcessor  # noqa: E402


@pytest.fixture
def spark():
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no local Spark with Delta")
    session.sql("CREATE DATABASE IF NOT EXISTS rawb")
    yield session
    session.sql("DROP DATABASE IF EXISTS rawb CASCADE")


@pytest.mark.parametrize("engine", ["spark", "polars", "duckdb"])
def test_a_value_of_the_wrong_type_is_kept_as_text(spark, tmp_path, engine):
    (tmp_path / "a.json").write_text(
        '{"id": 1, "amount": 12.50, "ok": true, "lines": [{"n": 1}]}\n'
        '{"id": 2, "amount": "TBC", "ok": "maybe", "lines": []}\n',
        encoding="utf-8",
    )
    contract = {
        "version": "1.0.0",
        "dataset": "bronze_reserve",
        "info": {"title": "bronze_reserve", "target_layer": "bronze"},
        "server": {"type": "local", "path": str(tmp_path), "format": "json", "mode": "ingest", "cast_to_string": True},
        "source": {
            "type": "landing",
            "path": str(tmp_path / "*.json") if engine != "spark" else str(tmp_path),
            "format": "json",
            "options": {"multiline": False},
        },
        "model": {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "amount", "type": "decimal"},
                {"name": "ok", "type": "boolean"},
                {"name": "lines", "type": "array<struct<n:int>>"},
            ]
        },
    }
    good = DataProcessor(engine=engine, contract=contract).run_source().good
    if engine == "spark":
        rows = [r.asDict() for r in good.collect()]
    else:
        frame = good.pl() if hasattr(good, "pl") else good
        rows = frame.to_dicts()
    got = {str(r["id"]): (r["amount"], r["ok"]) for r in rows}
    assert got["2"] == ("TBC", "maybe")
    assert float(got["1"][0]) == 12.5
    if engine == "spark":
        assert json.loads({r["id"]: r["lines"] for r in rows}["1"]) == [{"n": 1}]
