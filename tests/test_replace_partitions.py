"""``materialization.strategy: replace_partitions``: a load replaces the partitions it has rows for
and leaves every other one, on every target that can do it, and is refused on the ones that cannot.

The same check on real Spark found that reprocessing one day of an Iceberg or Parquet TABLE deleted
every other day: ``saveAsTable`` ignores the partition overwrite mode for them (2026-12-31).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from lakelogic.core.materialization import materialize_dataframe
from lakelogic.core.models import DataContract

D1, D2, D3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)
FIRST = [(D1, "a", 1), (D2, "a", 2), (D2, "b", 3), (None, "z", 4)]


def _contract(fmt="delta", target=None, metadata=None, **mat) -> DataContract:
    mat = {"strategy": "replace_partitions", "partition_by": ["day"], "format": fmt, **mat}
    if target:
        mat["target_path"] = target
    return DataContract(
        version="1.0.0",
        dataset="sales",
        info={"title": "sales", "table_name": "sales"},
        model={
            "fields": [{"name": "day", "type": "date"}, {"name": "k", "type": "string"}, {"name": "n", "type": "long"}]
        },
        metadata=metadata or {},
        materialization=mat,
    )


def _frame(rows, **extra) -> pl.DataFrame:
    frame = pl.DataFrame(rows, schema={"day": pl.Date, "k": pl.String, "n": pl.Int64}, orient="row")
    return frame.with_columns(**extra) if extra else frame


class _Lake:
    """One target per table format, written off Spark."""

    def __init__(self, kind: str, root: Path, monkeypatch):
        self.kind, self.root = kind, root
        meta = {}
        if kind == "iceberg":
            pytest.importorskip("pyiceberg")
            pytest.importorskip("sqlalchemy")
            (root / "ice").mkdir()
            for key, value in {
                "ICEBERG_CATALOG_TYPE": "sql",
                "ICEBERG_CATALOG_URI": f"sqlite:///{(root / 'cat.db').as_posix()}",
                "ICEBERG_WAREHOUSE": f"file://{(root / 'ice').as_posix()}",
            }.items():
                monkeypatch.setenv(key, value)
            target = "table:lake.shop.sales"
        elif kind == "ducklake":
            meta = {"ducklake_metadata": str(root / "c.ducklake"), "ducklake_data_path": str(root / "data") + "/"}
            target = "table:lake.shop.sales"
        else:
            target = str(root / "sales")
        self.target, self.meta = target, meta

    def load(self, frame, **mat):
        fmt = mat.pop("format", self.kind)
        contract = _contract(fmt, self.target, self.meta, **mat)
        target = self.target if self.target.startswith("table:") else Path(self.target)
        return materialize_dataframe(frame, contract, target, engine_name="polars")

    def rows(self):
        if self.kind == "delta":
            frame = pl.read_delta(self.target)
        elif self.kind == "parquet":
            files = Path(self.target).rglob("*.parquet")
            frame = pl.concat([pl.read_parquet(f, hive_partitioning=False) for f in files], how="vertical_relaxed")
        elif self.kind == "iceberg":
            from lakelogic.core.materialization import _iceberg_catalog

            catalog, name, _ = _iceberg_catalog("lake.shop.sales", _contract())
            frame = pl.from_arrow(catalog.load_table(name).scan().to_arrow())
        else:
            import duckdb

            con = duckdb.connect()
            con.execute("LOAD ducklake")
            con.execute(f"ATTACH 'ducklake:{self.meta['ducklake_metadata']}' AS lake")
            frame = pl.from_arrow(con.execute("SELECT * FROM lake.shop.sales").to_arrow_table())
            con.close()
        return sorted(frame["n"].to_list())


@pytest.fixture(params=["delta", "parquet", "iceberg", "ducklake"])
def lake(request, tmp_path, monkeypatch):
    if request.param == "ducklake":
        import duckdb

        try:
            duckdb.connect().execute("LOAD ducklake")
        except Exception:
            pytest.skip("the DuckLake extension is not installed")
    return _Lake(request.param, tmp_path, monkeypatch)


def test_only_the_partitions_with_rows_are_replaced(lake):
    lake.load(_frame(FIRST))
    assert lake.rows() == [1, 2, 3, 4]
    lake.load(_frame([(D2, "a", 20), (D3, "a", 30)]))  # one known day, one new
    assert lake.rows() == [1, 4, 20, 30]
    lake.load(_frame([(D2, "a", 20), (D3, "a", 30)]))  # the same load again changes nothing
    assert lake.rows() == [1, 4, 20, 30]
    lake.load(_frame([(None, "y", 40)]))  # rows with no day are a partition of their own
    assert lake.rows() == [1, 20, 30, 40]


def test_an_empty_load_replaces_nothing(lake):
    lake.load(_frame(FIRST))
    lake.load(_frame([]))
    assert lake.rows() == [1, 2, 3, 4]


def test_every_partition_column_counts(lake):
    lake.load(_frame(FIRST), partition_by=["day", "k"])
    lake.load(_frame([(D2, "b", 30)]), partition_by=["day", "k"])
    assert lake.rows() == [1, 2, 4, 30]


def test_data_without_the_partition_column_is_refused(lake):
    lake.load(_frame(FIRST))
    with pytest.raises(ValueError, match="needs the partition column"):
        lake.load(_frame([(D2, "a", 20)]).drop("day"))
    assert lake.rows() == [1, 2, 3, 4]


def test_a_new_column_is_added_and_the_rows_that_stay_have_none(tmp_path, monkeypatch):
    for kind in ("delta", "iceberg"):
        root = tmp_path / kind
        root.mkdir()
        lake = _Lake(kind, root, monkeypatch)
        lake.load(_frame(FIRST))
        if kind == "delta":
            contract = _contract("delta", lake.target).model_copy(update={"schema_policy": {"evolution": "append"}})
            materialize_dataframe(_frame([(D2, "a", 20)], note=pl.lit("x")), contract, Path(lake.target))
            stored = pl.read_delta(lake.target)
            assert dict(stored.select("n", "note").rows()) == {1: None, 4: None, 20: "x"}
        else:
            lake.load(_frame([(D2, "a", 20)], note=pl.lit("x")))
            assert lake.rows() == [1, 4, 20]


def test_a_delta_table_made_without_partitions_still_keeps_the_other_days(tmp_path):
    target = tmp_path / "sales"
    _frame(FIRST).write_delta(str(target))
    materialize_dataframe(_frame([(D2, "a", 20)]), _contract("delta", str(target)), target, engine_name="polars")
    assert sorted(pl.read_delta(str(target))["n"]) == [1, 4, 20]


@pytest.mark.parametrize("kind", ["iceberg", "ducklake"])
def test_reprocessing_a_day_of_a_catalog_table_keeps_the_others(kind, tmp_path, monkeypatch):
    lake = _Lake(kind, tmp_path, monkeypatch)
    lake.load(_frame(FIRST))
    contract = _contract(kind, lake.target, lake.meta, strategy="append")
    materialize_dataframe(_frame([(D2, "a", 20)]), contract, lake.target, engine_name="polars", is_reprocess=True)
    assert lake.rows() == [1, 4, 20]


@pytest.mark.parametrize(
    ("mat", "says"),
    [
        ({"partition_by": []}, "needs partition_by"),
        ({"format": "dlt", "dlt_destination": "duckdb"}, "cannot replace only some partitions|needs a lakehouse table"),
        (
            {"format": "database", "connection": "env:X", "table": "a.b"},
            "cannot replace only some partitions|needs a lakehouse table",
        ),
        ({"secondary_targets": [{"format": "dlt", "dlt_destination": "duckdb"}]}, "secondary target"),
        ({"strategy": "replace_partition"}, "not known to this version"),
    ],
)
def test_what_cannot_be_done_is_refused_before_anything_is_written(tmp_path, mat, says):
    target = tmp_path / "sales"
    with pytest.raises(ValueError, match=says):
        materialize_dataframe(_frame(FIRST), _contract(target=str(target), **mat), target)
    assert not target.exists()


# ── replace_keys: everything held for a key ──────────────────────────────────

KEYED = {"strategy": "replace_keys", "partition_by": [], "replace_keys": ["k"]}


@pytest.fixture(params=["delta", "iceberg", "ducklake"])
def table(request, tmp_path, monkeypatch):
    return _Lake(request.param, tmp_path, monkeypatch)


def test_a_document_sent_again_loses_its_old_lines(table):
    table.load(_frame([(D1, "a", 1), (D1, "a", 2), (D1, "a", 3), (D2, "b", 4), (D2, "b", 5)]), **KEYED)
    table.load(_frame([(D3, "a", 9), (D3, "c", 6), (D3, "c", 6)]), **KEYED)
    assert table.rows() == [4, 5, 6, 6, 9]


def test_a_row_with_no_key_replaces_nothing(table):
    table.load(_frame([(D1, None, 1), (D1, "a", 2)]), **KEYED)
    table.load(_frame([(D2, None, 3)]), **KEYED)
    assert table.rows() == [1, 2, 3]


def test_an_empty_load_of_keys_changes_nothing(table):
    table.load(_frame([(D1, "a", 1)]), **KEYED)
    table.load(_frame([]), **KEYED)
    assert table.rows() == [1]


def test_every_replace_key_counts(table):
    both = {**KEYED, "replace_keys": ["day", "k"]}
    table.load(_frame([(D1, "a", 1), (D2, "a", 2)]), **both)
    table.load(_frame([(D2, "a", 7), (D2, "a", 8)]), **both)
    assert table.rows() == [1, 7, 8]


@pytest.mark.parametrize(
    ("mat", "says"),
    [
        ({"replace_keys": []}, "needs replace_keys"),
        ({"format": "parquet"}, "by key|delta, iceberg"),
        ({"replace_keys": ["region"]}, "region"),
    ],
)
def test_a_key_load_that_cannot_work_is_refused(tmp_path, mat, says):
    with pytest.raises(ValueError, match=says):
        lake = _Lake("delta", tmp_path, None)
        lake.load(_frame([(D1, "a", 1)]), **{**KEYED, **mat})
        lake.load(_frame([(D1, "a", 2)]), **{**KEYED, **mat})


@pytest.mark.parametrize(
    ("fmt", "where"), [("delta", "table:k_delta"), ("delta", "path"), ("iceberg", "table:local.shop.k_ice")]
)
def test_spark_replaces_everything_held_for_a_key(spark, tmp_path, fmt, where):
    if fmt == "iceberg" and not spark.has_iceberg:
        pytest.skip("no Iceberg in this session")
    target = where if where.startswith("table:") else (tmp_path / "k").as_posix()
    if where.startswith("table:"):
        spark.sql(f"DROP TABLE IF EXISTS {where[6:]}")
    schema = "day date, k string, n long"
    for rows in (
        [(D1, "a", 1), (D1, "a", 2), (D2, "b", 4), (D2, None, 5)],
        [(D3, "a", 9), (D3, "c", 6), (D3, "c", 6), (D3, None, 7)],
    ):
        materialize_dataframe(
            spark.createDataFrame(rows, schema),
            _contract(fmt, target, **KEYED),
            target if where.startswith("table:") else Path(target),
            engine_name="spark",
        )
    held = spark.table(where[6:]) if where.startswith("table:") else spark.read.format("delta").load(target)
    assert sorted((r.k or "", r.n) for r in held.collect()) == [
        ("", 5),
        ("", 7),
        ("a", 9),
        ("b", 4),
        ("c", 6),
        ("c", 6),
    ]


# ── Snowflake and BigQuery: the statements ───────────────────────────────────


def test_snowflake_deletes_then_inserts_in_one_transaction():
    from lakelogic.engines.snowflake import SnowflakeAdapter

    said = []

    class Cursor:
        description = [("DAY", 3, None, None, None, None, True), ("N", 0, None, None, 38, 0, True)]
        rowcount = 2

        def execute(self, sql, *a, **k):
            said.append(sql)
            if self.fail and sql.startswith("INSERT"):
                raise RuntimeError("no room")

        def close(self):
            pass

    conn = type("Conn", (), {"cursor": lambda self: Cursor()})()
    adapter = SnowflakeAdapter(_contract())
    Cursor.fail = False
    rows = adapter.write_in_place(conn, "SELECT * FROM G", "T", "replace_partitions", partition_by=["day"])
    assert rows == 2
    steps = [s.split()[0] for s in said if not s.startswith("SELECT")]
    assert steps == ["CREATE", "BEGIN", "DELETE", "INSERT", "COMMIT", "DROP"]
    assert 't."DAY" IS NOT DISTINCT FROM s."DAY"' in next(s for s in said if s.startswith("DELETE"))
    said.clear()
    Cursor.fail = True
    with pytest.raises(RuntimeError):
        adapter.write_in_place(conn, "SELECT * FROM G", "T", "replace_partitions", partition_by=["day"])
    assert said[-1] == "ROLLBACK" and "COMMIT" not in said
    with pytest.raises(ValueError, match="partition_by"):
        adapter.write_in_place(conn, "SELECT * FROM G", "T", "replace_partitions", partition_by=["region"])
    said.clear()
    Cursor.fail = False
    adapter.write_in_place(conn, "SELECT * FROM G", "T", "replace_keys", merge_keys=["n"])
    assert 't."N" = s."N"' in next(s for s in said if s.startswith("DELETE")) and said[-2] == "COMMIT"


def test_bigquery_replaces_in_one_statement(monkeypatch):
    from types import SimpleNamespace as NS

    from lakelogic.engines.bigquery import BigQueryAdapter

    adapter = BigQueryAdapter.__new__(BigQueryAdapter)
    adapter.contract, adapter.good_table = _contract(), "`p.d.good`"
    monkeypatch.setattr(adapter, "_job_config", lambda: None)
    made = []
    monkeypatch.setattr(adapter, "_execute", lambda client, sql: made.append(sql))
    answer = NS(result=lambda: NS(schema=[NS(name="day"), NS(name="n")]))
    sql = adapter._replace_partitions_sql(NS(query=lambda *a, **k: answer), "`p.d.sales`")
    assert sql.count("MERGE") == 1 and "ON FALSE" in sql
    assert "TO_JSON_STRING(STRUCT(t.`day`)) IN UNNEST(held) THEN DELETE" in sql
    assert made and made[0].startswith("CREATE TABLE IF NOT EXISTS")
    adapter.contract = _contract(**{**KEYED, "replace_keys": ["n"]})
    sql = adapter._replace_partitions_sql(NS(query=lambda *a, **k: answer), "`p.d.sales`", by_key=True)
    assert "WHERE s.`n` IS NOT NULL" in sql and "STRUCT(t.`n`)" in sql


# ── Real Spark ───────────────────────────────────────────────────────────────


@pytest.fixture
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()  # conftest built it, with Delta and Iceberg
    session.has_iceberg = bool(session.conf.get("spark.sql.catalog.local", None))
    if session.has_iceberg:
        session.sql("CREATE NAMESPACE IF NOT EXISTS local.shop")
    yield session


@pytest.mark.parametrize("strategy", ["replace_partitions", "append"])
@pytest.mark.parametrize(
    ("fmt", "where"),
    [
        ("delta", "table:d_{}"),
        ("delta", "path"),
        ("parquet", "table:p_{}"),
        ("parquet", "path"),
        ("iceberg", "table:local.shop.i_{}"),
    ],
)
def test_spark_replaces_only_the_partitions_with_rows(spark, tmp_path, fmt, where, strategy):
    """``append`` is a reprocess, which must do the same thing."""
    if fmt == "iceberg" and not spark.has_iceberg:
        pytest.skip("Iceberg runtime jar not in the local Ivy cache")
    from lakelogic.core.materialization import URIPath

    target = str(tmp_path / "t") if where == "path" else where.format(strategy)
    contract = _contract(fmt, target, strategy=strategy)

    def load(rows, again=True):
        frame = spark.createDataFrame(rows, "day date, k string, n long")
        materialize_dataframe(
            frame,
            contract,
            URIPath(target) if where != "path" else Path(target),
            engine_name="spark",
            is_reprocess=again and strategy == "append",
        )

    def stored():
        frame = spark.table(target[6:]) if where != "path" else spark.read.format(fmt).load(target)
        return sorted(r.n for r in frame.collect())

    load(FIRST, again=False)
    load([(D2, "a", 20), (D3, "a", 30)])
    assert stored() == [1, 4, 20, 30]
    load([(None, "y", 40)])
    assert stored() == [1, 20, 30, 40]
    load([])
    assert stored() == [1, 20, 30, 40]


def test_spark_refuses_a_table_laid_out_another_way(spark, tmp_path):
    target = str(tmp_path / "t")
    spark.createDataFrame(FIRST, "day date, k string, n long").write.format("delta").save(target)
    with pytest.raises(ValueError, match="would replace the wrong rows"):
        materialize_dataframe(
            spark.createDataFrame([(D2, "a", 20)], "day date, k string, n long"),
            _contract("delta", target),
            Path(target),
            engine_name="spark",
        )
    assert spark.read.format("delta").load(target).count() == 4
