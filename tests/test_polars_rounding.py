"""A half rounds away from zero on Polars, as it does on DuckDB, Spark and SQL Server.

Polars rounds a half to the even digit: VAT of 0.005 was 0.00 on Polars and 0.01 everywhere else.
"""

from decimal import Decimal as D

import duckdb
import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.engines.polars_sql import SQLContext

DECIMALS = ["0.005", "0.015", "0.025", "-0.005", "-0.025", "0.004", "0.0049", "0.0051", "2.5", "-2.5", "0", None]
FLOATS = [0.5, 1.5, 2.5, -2.5, 0.125, 0.375, 1.005, 2.675, 0.285, -0.125, 1e15, None]
N = len(DECIMALS)
ROWS = pl.DataFrame(
    {
        "id": list(range(N)),
        "d": [None if x is None else D(x) for x in DECIMALS],
        "rate": [D("0.175")] * N,
        "f": FLOATS,
        "s": DECIMALS,
        "n": list(range(N)),
    },
    schema={
        "id": pl.Int64,
        "d": pl.Decimal(18, 4),
        "rate": pl.Decimal(5, 3),
        "f": pl.Float64,
        "s": pl.String,
        "n": pl.Int64,
    },
)

EXPRESSIONS = [
    "ROUND(d, 2)",
    "ROUND(d)",
    "round( d , 2 )",
    "CAST(d AS DECIMAL(18, 2))",
    "CAST(d AS NUMERIC(18,2))",
    "TRY_CAST(d AS DECIMAL(18, 2))",
    "d::DECIMAL(18, 2)",
    "t.d::DECIMAL(18, 2)",
    "(d + 1)::DECIMAL(18, 2)",
    "ABS(d)::DECIMAL(18, 2)",
    "CAST(d * rate AS DECIMAL(18, 2))",
    "CAST(d * 2 AS DECIMAL(18, 2))",
    "ROUND(CAST(d AS DECIMAL(18, 3)), 2)",
    "ROUND(ROUND(d, 3), 2) + ROUND(d, 1)",
    "CAST(COALESCE(d, 0) AS DECIMAL(18, 2))",
    "CAST(CASE WHEN n > 3 THEN d ELSE -d END AS DECIMAL(18, 2))",
    "CAST(s AS DECIMAL(18, 2))",
    "ROUND(f, 2)",
    "ROUND(f)",
    "CAST(f AS DECIMAL(20, 2))",
    "ROUND(f * 3, 1)",
    "ROUND(d / 3, 3)",
    "ROUND(n / 8, 2)",
    "ROUND(n, 2)",
    "ROUND(d, 6)",
    "CASE WHEN ROUND(d, 2) = 0.01 THEN 'ROUND(d, 2)' ELSE 'no, CAST(d AS DECIMAL(4,1))' END",
]


def _same(sql):
    con = duckdb.connect()
    con.register("t", ROWS.to_arrow())
    ours, theirs = SQLContext(t=ROWS).execute(sql).collect().rows(), con.execute(sql).fetchall()
    assert len(ours) == len(theirs)
    for mine, other in zip(ours, theirs):
        for a, b in zip(mine, other):
            if a is None or b is None or isinstance(b, str):
                assert a == b
            else:
                assert float(a) == pytest.approx(float(b), abs=1e-12)


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_an_expression_rounds_as_duckdb_does(expression):
    _same(f"SELECT id, {expression} AS x FROM t ORDER BY id")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT CAST(SUM(d) AS DECIMAL(18, 2)) AS x, ROUND(AVG(f), 1) AS y FROM t WHERE f < 100",
        "SELECT ROUND(d, 2) AS k, COUNT(*) AS n FROM t GROUP BY ROUND(d, 2) ORDER BY k NULLS LAST",
        "WITH w AS (SELECT id, d * rate AS tax FROM t) SELECT id, CAST(tax AS DECIMAL(18, 5)) AS x FROM w ORDER BY id",
        "SELECT id, ROUND(SUM(d) OVER (ORDER BY id), 2) AS x FROM t ORDER BY id",
        "SELECT a.id, CAST(a.d * b.rate AS DECIMAL(18, 3)) AS x FROM t a JOIN t b ON a.id = b.id ORDER BY a.id",
    ],
)
def test_a_query_rounds_as_duckdb_does(sql):
    _same(sql)


def test_a_cast_keeps_its_declared_type():
    out = SQLContext(t=ROWS).execute("SELECT CAST(d AS DECIMAL(18, 2)) AS x, d::DECIMAL(9, 1) AS y FROM t").collect()
    assert out.schema == {"x": pl.Decimal(18, 2), "y": pl.Decimal(9, 1)}


def _contract(**extra):
    return {
        "version": "1.0.0",
        "info": {"title": "vat"},
        "dataset": "vat",
        "model": {"fields": [{"name": "id", "type": "integer"}, {"name": "v", "type": "decimal(18,2)"}]},
        **extra,
    }


@pytest.mark.parametrize(
    "extra", [{}, {"transformations": [{"cast": {"columns": {"v": "decimal(18,2)"}}, "phase": "pre"}]}]
)
@pytest.mark.parametrize("column", ["d", "f", "s"])
def test_loading_a_column_rounds_the_same_on_both_engines(column, extra):
    rows = ROWS.select("id", pl.col(column).alias("v"))
    found = []
    for engine in ("polars", "duckdb"):
        good = DataProcessor(contract=_contract(**extra), engine=engine).run(rows).good
        good = (
            good
            if isinstance(good, pl.DataFrame)
            else pl.from_arrow(good.to_arrow_table())
            if hasattr(good, "to_arrow_table")
            else pl.DataFrame(good)
        )
        found.append(good.sort("id").select("id", pl.col("v").cast(pl.Decimal(18, 2))).rows())
    assert found[0] == found[1]
    assert column == "f" or found[0][0][1] == D("0.01")


def test_a_long_number_in_text_keeps_every_digit():
    from lakelogic.engines.polars_rounding import as_decimal

    df = pl.DataFrame({"s": ["12345678901234567890123456.50", "abc", "1.005"]})
    assert df.select(as_decimal(pl.col("s"), pl.String, pl.Decimal(38, 2)))["s"].to_list() == [
        D("12345678901234567890123456.50"),
        None,
        D("1.01"),
    ]


def test_a_decimal_of_nearly_38_digits_is_not_lost():
    from lakelogic.engines.polars_rounding import as_decimal

    big = pl.DataFrame({"x": [D("9999999999999999999999999999.1234567891")]}, schema={"x": pl.Decimal(38, 10)})
    want = [D("9999999999999999999999999999.12")]
    assert big.select(as_decimal(pl.col("x"), big.schema["x"], pl.Decimal(38, 2)))["x"].to_list() == want
    assert SQLContext(t=big).execute("SELECT CAST(x AS DECIMAL(38, 2)) AS x FROM t").collect()["x"].to_list() == want
