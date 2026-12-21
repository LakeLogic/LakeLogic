"""Spark SQL that DuckDB and Polars ran without an error but with a different answer.

Contracts are written in Spark SQL. Three shapes ran on DuckDB or Polars SQL as written and came
back wrong, with no error (blueprint Gold contracts, 2026-12-20/21):

- a list read by position, ``SPLIT(p, ' ')[0]``: Spark counts from 0, DuckDB and Polars from 1,
  so DuckDB gave NULL (LakeFreight origin_depot_id on every lane) and Polars the wrong item;
- ``DATEDIFF(MINUTE, a, b)``: the translation cut both times down to dates, so minutes came out 0;
- ``MONTHS_BETWEEN(a, b) / 12``: the translation lost its brackets, so only the fraction of a
  month was divided by 12.

Each case runs through the engine, and the answer must be Spark's. ``SPARK`` holds what Spark 4.0
returned; ``test_spark_gives_these_answers`` checks it against a real Spark when Spark tests run.
"""

from datetime import datetime

import polars as pl
import pytest

from lakelogic import DataProcessor

#: (name, Spark SQL expression over the columns of ``_rows``, Spark's answer)
CASES = [
    ("list_first", "split(postcode, ' ')[0]", "AB1"),
    ("list_second", "split(postcode, ' ')[1]", "2CD"),
    ("minutes", "datediff(MINUTE, started_at, ended_at)", 150),
    ("hours_not_boundaries", "datediff(HOUR, edge_from, edge_to)", 0),
    ("days_of_timestamps", "datediff(DAY, late, next_morning)", 0),
    ("days_two_args", "datediff(ended_at, started_at)", 0),
    ("months", "months_between(later, earlier)", 2.51612903),
    ("months_over_12", "months_between(later, earlier) / 12", 0.20967741916666668),
    ("months_both_month_end", "months_between(feb_end, jan_end)", 1.0),
    ("months_same_day_with_time", "months_between(mid_noon, mid_midnight)", 2.0),
]
SPARK = {name: answer for name, _, answer in CASES}


def _rows() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "postcode": ["AB1 2CD"],
            "started_at": [datetime(2026, 3, 1, 10, 0, 0)],
            "ended_at": [datetime(2026, 3, 1, 12, 30, 0)],
            "edge_from": [datetime(2026, 3, 1, 10, 59, 59)],
            "edge_to": [datetime(2026, 3, 1, 11, 0, 0)],
            "late": [datetime(2026, 3, 1, 23, 0, 0)],
            "next_morning": [datetime(2026, 3, 2, 1, 0, 0)],
            "later": [datetime(2026, 3, 31)],
            "earlier": [datetime(2026, 1, 15)],
            "feb_end": [datetime(2026, 2, 28)],
            "jan_end": [datetime(2026, 1, 31)],
            "mid_noon": [datetime(2026, 3, 15, 12, 0, 0)],
            "mid_midnight": [datetime(2026, 1, 15, 0, 0, 0)],
        }
    )


def _contract(expr: str) -> dict:
    return {
        "version": "1.0",
        "info": {"title": "spark answers", "target_layer": "gold"},
        "model": {"fields": [{"name": "v", "type": "string"}]},
        "transformations": [{"phase": "pre", "sql": f"SELECT CAST({expr} AS STRING) AS v FROM source"}],
    }


def _same(got, want) -> bool:
    if isinstance(want, float):
        return got is not None and abs(float(got) - want) < 1e-6
    return str(got) == str(want)


@pytest.mark.parametrize("engine", ["duckdb", "polars"])
@pytest.mark.parametrize("name,expr,want", CASES, ids=[c[0] for c in CASES])
def test_the_answer_is_sparks(engine, name, expr, want):
    result = DataProcessor(_contract(expr), engine=engine).run(_rows())
    got = (result.good["v"].to_list() or [None])[0]
    assert _same(got, want), f"{engine} {name}: {expr} gave {got!r}, Spark gives {want!r}"


def test_spark_gives_these_answers(spark):
    row = spark.createDataFrame(_rows().to_pandas())
    row.createOrReplaceTempView("source")
    for name, expr, want in CASES:
        got = spark.sql(f"SELECT {expr} AS v FROM source").collect()[0][0]
        assert _same(got, want), f"Spark {name}: {expr} gave {got!r}, expected {want!r}"


@pytest.fixture
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        session = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    return session
