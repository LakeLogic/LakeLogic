"""Decimal arithmetic gives the same number on Polars as on DuckDB.

Polars keeps the wider scale of the two inputs, so 12.34 / 100.00 was 0.12 and 0.175 * 0.175 was
0.031 on Polars, against 0.1234 and 0.030625 on DuckDB and Spark, with no error (2026-12-20).
"""

from decimal import Decimal as D

import duckdb
import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.engines.polars_sql import SQLContext, keep_decimals

ROWS = pl.DataFrame(
    {
        "id": [1, 2, 3],
        "net": [D("12.34"), D("1.00"), D("-7.77")],
        "total": [D("100.00"), D("3.00"), D("9.99")],
        "rate": [D("0.175")] * 3,
        "qty": [3, 7, 11],
        "weight": [0.5, 1.25, 2.0],
        "name": ["a/b", "a*b", "c"],
    },
    schema={
        "id": pl.Int64,
        "net": pl.Decimal(18, 2),
        "total": pl.Decimal(18, 2),
        "rate": pl.Decimal(18, 3),
        "qty": pl.Int64,
        "weight": pl.Float64,
        "name": pl.String,
    },
)

EXPRESSIONS = [
    "net / total",
    "net/total",
    "net / qty",
    "qty / total",
    "1 / total",
    "qty / id",
    "net * rate",
    "rate * rate",
    "rate * rate * rate",
    "net * qty",
    "net * weight",
    "net * 0.175",
    "net * (1 - rate)",
    "(net + total) * (rate - 1)",
    "-net * rate",
    "net * -rate",
    "net - total / 3",
    "net / total * 100",
    "100 * net / total",
    "(total - net) / total * 100",
    "net * rate / total",
    "net / (total * rate)",
    "ROUND(net / total, 4)",
    "ROUND(net * rate, 4)",
    "ABS(net * rate)",
    "COALESCE(net * rate, 0)",
    "CASE WHEN total > 0 THEN net / total ELSE 0 END",
    "CASE WHEN total > 0 THEN net * rate END",
    "net / NULLIF(total, 0)",
    "CAST(weight AS DECIMAL(10, 2)) * rate",
    "CAST(net AS DOUBLE) / total",
    "net * rate > 0.0306 AND net / total < 0.5",
    "name = 'a/b' OR name = 'a*b'",
]


def _both(sql):
    con = duckdb.connect()
    con.register("t", ROWS.to_arrow())
    ours = SQLContext(t=ROWS).execute(sql).collect()
    return ours.rows(), con.execute(sql).fetchall()


def _same(ours, theirs):
    assert len(ours) == len(theirs)
    for mine, other in zip(ours, theirs):
        for a, b in zip(mine, other):
            numeric = isinstance(b, (int, float, D)) and not isinstance(b, bool)
            assert (float(a) == pytest.approx(float(b), abs=1e-12)) if numeric and a is not None else a == b


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_an_expression_gives_the_duckdb_number(expression):
    _same(*_both(f"SELECT id, {expression} AS x FROM t ORDER BY id"))


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(net) / SUM(total) AS x FROM t",
        "SELECT SUM(net * rate) AS x, COUNT(*) AS n FROM t",
        "SELECT SUM(net * rate) / SUM(total) AS x FROM t WHERE net / total < 0.5",
        "SELECT qty > 5 AS big, SUM(net * rate) AS x FROM t GROUP BY qty > 5 ORDER BY big",
        "WITH w AS (SELECT id, net * rate AS tax FROM t) SELECT id, tax * tax AS x FROM w ORDER BY id",
        "SELECT s.id, s.margin * 100 AS x FROM (SELECT id, net / total AS margin FROM t) s ORDER BY s.id",
        "SELECT a.id, a.net * b.rate AS x FROM t a JOIN t b ON a.id = b.id ORDER BY a.id",
    ],
)
def test_a_query_gives_the_duckdb_number(sql):
    _same(*_both(sql))


def test_the_money_columns_themselves_are_untouched():
    out = SQLContext(t=ROWS).execute("SELECT *, net * rate AS tax FROM t").collect()
    assert out.drop("tax").equals(ROWS) and out.drop("tax").schema == ROWS.schema
    assert out["tax"].dtype == pl.Decimal(38, 5) and out["tax"][0] == D("2.15950")


def test_sql_without_decimals_is_not_rewritten():
    sql = "SELECT *, qty / id AS x, COUNT(*) OVER () AS n FROM t"
    assert keep_decimals(sql, {"qty": None, "id": None}) == sql


def test_stars_that_are_not_multiplication_are_left_alone():
    sql = "SELECT t.*, COUNT(*) AS n, 'a * b / c' AS s FROM t -- net / total"
    assert keep_decimals(sql, {"net": 2}) == sql


def _run(engine, **contract):
    base = {
        "version": "1.0",
        "info": {"title": "t", "version": "1.0"},
        "dataset": "sales",
        "model": {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "net", "type": "decimal(18,2)"},
                {"name": "total", "type": "decimal(18,2)"},
                {"name": "rate", "type": "decimal(18,3)"},
            ]
        },
    }
    processor = DataProcessor(contract={**base, **contract}, engine=engine)
    result = processor.run(ROWS.select("id", "net", "total", "rate"))
    return processor, result


@pytest.mark.parametrize(
    "steps",
    [
        [{"phase": "post", "sql": "SELECT *, net / total AS margin, net * rate AS tax FROM source"}],
        [
            {"phase": "post", "derive": {"field": "margin", "sql": "net / total"}},
            {"phase": "post", "derive": {"field": "tax", "sql": "net * rate"}},
        ],
    ],
    ids=["sql", "derive"],
)
def test_a_contract_gives_one_answer_on_both_engines(steps):
    got = {}
    for engine in ("polars", "duckdb"):
        _, result = _run(engine, transformations=steps)
        good = result.good if isinstance(result.good, pl.DataFrame) else result.good.pl()
        got[engine] = good.sort("id").select("id", "margin", "tax").rows()
    _same(got["polars"], got["duckdb"])
    assert float(got["polars"][0][1]) == pytest.approx(0.1234)


def test_rules_judge_the_full_number():
    quality = {"row_rules": [{"name": "margin_floor", "sql": "net / total > 0.1230 OR id <> 1"}]}
    for engine in ("polars", "duckdb"):
        _, result = _run(engine, quality=quality)
        assert len(result.good) == 3, engine


# ── Writing: what the table keeps ────────────────────────────────────────────


def _write(path, first, *, declared=None, strategy="append", partition=None, steps=None, rate="0.175"):
    """One run of a contract that computes `margin` and `tax`, and the table after it."""
    deltalake = pytest.importorskip("deltalake")
    rows = ROWS.head(2).select("net", "total", "rate").with_columns(id=pl.Series([first, first + 1]))
    rows = rows.with_columns(rate=pl.Series([D(rate)] * 2, dtype=pl.Decimal(18, 3)))
    fields = [("id", "integer"), ("net", "decimal(18,2)"), ("total", "decimal(18,2)"), ("rate", "decimal(18,3)")]
    mat = {"strategy": strategy, "target_path": str(path), "format": "delta"}
    if partition:
        mat["partition_by"] = [partition]
    if strategy == "scd2":
        mat["scd2"] = {"track_columns": ["margin", "tax"]}
    contract = {
        "version": "1.0",
        "info": {"title": "t", "version": "1.0"},
        "dataset": "sales",
        "primary_key": ["id"],
        "model": {"fields": [{"name": n, "type": t} for n, t in fields + list((declared or {}).items())]},
        "transformations": steps
        or [{"phase": "post", "sql": "SELECT *, net / total AS margin, net * rate AS tax FROM source"}],
        "materialization": mat,
    }
    processor = DataProcessor(contract=contract, engine="polars")
    result = processor.run(rows)
    processor.materialize(result.good, result.bad, target_path=str(path))
    return pl.from_arrow(deltalake.DeltaTable(str(path)).to_pyarrow_table()).sort("id")


#: What Core before 2026-12-20 computed, so a table it created can be rebuilt here.
OLD = [
    {
        "phase": "post",
        "sql": "SELECT *, CAST(net / total AS DECIMAL(18, 2)) AS margin, CAST(net * rate AS DECIMAL(18, 3)) AS tax "
        "FROM source",
    }
]


def test_a_declared_type_keeps_the_digits(tmp_path):
    out = _write(tmp_path / "t", 1, declared={"margin": "decimal(18,4)", "tax": "decimal(18,5)"})
    assert out["margin"].to_list() == [D("0.1234"), D("0.3333")]
    assert out["tax"][0] == D("2.15950")


def test_a_declared_type_with_fewer_places_is_rounded_and_the_next_run_works(tmp_path):
    declared = {"margin": "decimal(18,2)", "tax": "decimal(18,2)"}
    _write(tmp_path / "t", 1, declared=declared)
    out = _write(tmp_path / "t", 3, declared=declared)
    assert out.schema["tax"] == pl.Decimal(18, 2) and out.height == 4
    assert out["tax"].to_list() == [D("2.16"), D("0.18")] * 2  # half up: 0.175 -> 0.18


@pytest.mark.parametrize("partition", [None, "rate"])
@pytest.mark.parametrize("strategy", ["append", "overwrite", "merge"])
def test_a_table_created_with_rounded_columns_still_takes_new_rows(tmp_path, strategy, partition):
    before = _write(tmp_path / "t", 1, strategy=strategy, partition=partition, steps=OLD)
    after = _write(tmp_path / "t", 3, strategy=strategy, partition=partition)
    assert [after.schema[c] for c in ("margin", "tax")] == [before.schema[c] for c in ("margin", "tax")]
    assert after.filter(pl.col("id") == 3)["tax"].to_list() == [D("2.160")]


@pytest.mark.parametrize("partition", [None, "id"])
def test_history_does_not_open_a_version_for_digits_the_table_never_kept(tmp_path, partition):
    _write(tmp_path / "t", 1, strategy="scd2", partition=partition, steps=OLD)
    same = _write(tmp_path / "t", 1, strategy="scd2", partition=partition)
    assert same.filter(pl.col("id").is_in([1, 2])).height == 2
    changed = _write(tmp_path / "t", 1, strategy="scd2", partition=partition, rate="0.300")
    assert changed.filter(pl.col("id").is_in([1, 2])).height == 4
