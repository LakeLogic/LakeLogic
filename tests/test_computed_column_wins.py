"""A SQL step that computes a column its input already has (owner, 2026-12-09).

`SELECT *, <expr> AS x FROM source` with `x` already in the input: Spark kept two `x` columns and
failed later with AMBIGUOUS_REFERENCE (LakeClinic `silver_patient_admin_patient`); DuckDB renamed
the new one `x_1` and kept the OLD value under `x`, silently; Polars refused. On every engine the
computed value now wins, one column per name, and a warning says so.
"""

import polars as pl
import pytest
from loguru import logger

from lakelogic import DataProcessor
from lakelogic.core.sql_source import last_wins_order, suffixed_duplicates

ROWS = pl.DataFrame({"id": [1, 2], "status": ["live", "merged"], "n": [7, 7]})
MODEL = [
    {"name": "id", "type": "integer"},
    {"name": "status", "type": "string"},
    {"name": "n", "type": "long"},
]


def _contract(sql: str, phase: str = "pre") -> dict:
    return {
        "version": "1.0.0",
        "info": {"title": "T", "table_name": "t"},
        "model": {"fields": MODEL},
        "transformations": [{"phase": phase, "sql": sql}],
        "quality": {"row_rules": [{"name": "n_is_computed", "sql": "n = 99"}]},
    }


@pytest.fixture()
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    # Function scope on purpose: conftest's autouse fixture builds the suite's shared Delta
    # session first. A module fixture ran before it and built a plain session, which started
    # the JVM without the Delta/Iceberg jars and broke every later Spark module.
    session = SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no shared Spark session here")
    return session


@pytest.fixture()
def warnings():
    seen: list = []
    hid = logger.add(lambda m: seen.append(str(m)), level="WARNING")
    yield seen
    logger.remove(hid)


def _good(result):
    good = result.good if hasattr(result, "good") else result[0]
    return good.to_polars() if hasattr(good, "to_polars") else good


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
@pytest.mark.parametrize("phase", ["pre", "post"])
def test_the_computed_column_replaces_the_input_one(engine, phase, warnings):
    result = DataProcessor(engine=engine, contract=_contract("SELECT *, 99 AS n FROM source", phase)).run(ROWS)
    good = _good(result)
    assert list(good.columns).count("n") == 1
    assert not [c for c in good.columns if c.startswith("n_")]
    assert good["n"].to_list() == [99, 99]
    assert any("computed column(s) n" in w for w in warnings)


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_a_computed_column_that_reads_the_input_one_still_wins(engine, warnings):
    # `n + 92 AS n` reads the input `n`: it must not be dropped before the step runs.
    result = DataProcessor(engine=engine, contract=_contract("SELECT *, n + 92 AS n FROM source")).run(ROWS)
    good = _good(result)
    assert list(good.columns).count("n") == 1
    assert good["n"].to_list() == [99, 99]


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_no_clash_no_warning(engine, warnings):
    contract = _contract("SELECT id, status, 99 AS n FROM source")
    DataProcessor(engine=engine, contract=contract).run(ROWS)
    assert not any("computed column(s)" in w for w in warnings)


def test_spark_keeps_the_computed_column(spark, warnings):
    from lakelogic.engines.spark import SparkAdapter

    df = spark.sql("SELECT 1 AS id, 7 AS n").selectExpr("*", "99 AS n")
    assert df.columns == ["id", "n", "n"]
    fixed = SparkAdapter._one_column_per_name(df)
    assert fixed.columns == ["id", "n"]
    assert [r["n"] for r in fixed.collect()] == [99]
    assert any("computed column(s) n" in w for w in warnings)


def test_helpers():
    assert last_wins_order(["id", "n", "status", "n"]) == [0, 3, 2]
    assert suffixed_duplicates(["id", "n"], ["id", "n", "n_1"]) == {"n": "n_1"}
    assert suffixed_duplicates(["id", "n"], ["id", "n", "n_1", "n_2"]) == {"n": "n_2"}
    # A real column named like a copy is left alone.
    assert suffixed_duplicates(["id", "n", "n_1"], ["id", "n", "n_1"]) == {}
    assert suffixed_duplicates(["id"], ["id", "x_1"]) == {}


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_a_declared_column_the_input_lacks_computed_after_alignment(engine, warnings):
    # LakeClinic silver_patient_admin_patient: no phase (post), the column is declared but not in
    # the input, so schema alignment adds it empty before `SELECT *, ... AS col` runs.
    rows = pl.DataFrame({"id": [1, 2, 3], "status": ["live", "live", "merged"], "hn": ["H1", "H1", "H2"]})
    contract = {
        "version": "1.0.0",
        "info": {"title": "T", "table_name": "t"},
        "model": {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "status", "type": "string"},
                {"name": "hn", "type": "string"},
                {"name": "live", "type": "long"},
            ]
        },
        "transformations": [
            {
                "sql": (
                    "SELECT *, SUM(CASE WHEN status <> 'merged' THEN 1 ELSE 0 END) OVER (PARTITION BY hn) AS live FROM source"
                )
            }
        ],
        "quality": {"row_rules": [{"name": "one_live", "sql": "status = 'merged' OR live = 1"}]},
    }
    result = DataProcessor(engine=engine, contract=contract).run(rows)
    good = _good(result)
    assert list(good.columns).count("live") == 1
    assert good["id"].to_list() == [3]  # the two live H1 records are held back, as the rule says


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_a_column_read_through_its_table_alias_is_not_dropped_first(engine):
    """`COALESCE(f.status, 'x') AS status ... FROM source f`: the input is read as `f.status`.
    Dropping it before the SQL failed "no column named 'status' found in table 'f'"
    (LakeWell `gold_fact_feedback_daily`, 2026-12-09)."""
    sql = "SELECT f.id, COALESCE(f.status, 'none') AS status, 99 AS n FROM source f"
    good = _good(DataProcessor(_contract(sql), engine=engine).run(ROWS))
    assert sorted(good["status"].to_list()) == ["live", "merged"]


def test_declared_metrics_are_a_known_contract_key(warnings):
    """OLC declares `metrics:` on gold contracts; Core warned it would be ignored (2026-12-09)."""
    contract = {**_contract("SELECT id, status, 99 AS n FROM source"), "metrics": [{"name": "m"}]}
    DataProcessor(contract, engine="polars").run(ROWS)
    assert not any("Unknown key 'metrics'" in w for w in warnings)
