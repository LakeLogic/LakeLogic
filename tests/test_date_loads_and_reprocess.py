"""Loads that go by a plain date (found while onboarding an old platform, 2026-12-25).

1. A reprocess of an incremental TABLE source logged "watermark bypassed" and then applied the
   watermark, so it read nothing and changed nothing.
2. An SCD2 ``timestamp_field`` of type date failed on the second load: the new version started
   with a date and the stored ones with a timestamp.
3. A reprocessed partition of a Delta table was appended to, not replaced, off Spark.
4. A joined Delta table brought back rows it had replaced, when Polars handed the query to DuckDB.
5. Spark read a Delta folder in full on every incremental run, and on a first run read only the
   last 90 days of the source.
"""

from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pytest
import yaml

from lakelogic import DataProcessor

pytest.importorskip("deltalake")


def _contract(root: Path, name: str, reads: str, fields: dict, **rest) -> str:
    doc = {
        "version": "1.0.0",
        "dataset": name,
        "info": {"title": name, "table_name": name},
        "source": {"type": "table", "path": str(root / reads), "format": "delta", **rest.pop("source", {})},
        "model": {"fields": [{"name": k, "type": v} for k, v in fields.items()]},
        "lineage": {"enabled": False},
        "metadata": {"run_log_dir": str(root / "runs")},
        **rest,
    }
    doc["materialization"] = {"format": "delta", "target_path": str(root / name), **doc["materialization"]}
    path = root / f"{name}.yaml"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return str(path)


def _run(contract: str, engine: str, **kwargs) -> None:
    proc = DataProcessor(engine=engine, contract=contract)
    good, bad = proc.run_source(**kwargs)[:2]
    proc.materialize(good, bad)


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_reprocessing_a_day_replaces_only_that_day(tmp_path, engine):
    contract = _contract(
        tmp_path,
        "daily_sales",
        "sales",
        {"sale_day": "date", "product": "string", "net": "double"},
        source={"load_mode": "incremental", "watermark_field": "sale_day"},
        transformations=[
            {"phase": "pre", "sql": "SELECT sale_day, product, SUM(net) AS net FROM source GROUP BY sale_day, product"}
        ],
        materialization={"strategy": "append", "partition_by": ["sale_day"], "reprocess_date_column": "sale_day"},
    )

    def sales(rows, mode):
        frame = pl.DataFrame([{"sale_day": date(2026, 12, d), "product": p, "net": n} for d, p, n in rows])
        frame.write_delta(str(tmp_path / "sales"), mode=mode)

    def stored():
        rows = pl.read_delta(str(tmp_path / "daily_sales")).select("sale_day", "product", "net").rows()
        return sorted((d.day, p, n) for d, p, n in rows)

    for day in ([(1, "A", 10.0), (1, "A", 5.0)], [(2, "A", 7.0), (2, "B", 1.0)], [(3, "B", 4.0)]):
        sales(day, "append")
        _run(contract, engine)
    _run(contract, engine)
    assert stored() == [(1, "A", 15.0), (2, "A", 7.0), (2, "B", 1.0), (3, "B", 4.0)]

    # Every day changes in the source, but only day two is asked for: B is gone from it.
    sales([(1, "A", 99.0), (2, "A", 9.0), (3, "B", 99.0)], "overwrite")
    _run(contract, engine, reprocess_from="2026-12-02", reprocess_to="2026-12-02")
    assert stored() == [(1, "A", 15.0), (2, "A", 9.0), (3, "B", 4.0)]


@pytest.mark.parametrize("start", ["the default", None])
@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_scd2_by_a_plain_date_keeps_history(tmp_path, engine, start):
    """A null ``start_date_default`` starts a key's first version on its own change date (Spark's
    answer; the others wrote no date at all)."""
    cfg = {"timestamp_field": "changed_on", "track_columns": ["town"]}
    if start is None:
        cfg["start_date_default"] = None
    contract = _contract(
        tmp_path,
        "dim_customer",
        "customers",
        {"customer_id": "long", "town": "string", "changed_on": "date"},
        primary_key=["customer_id"],
        materialization={"strategy": "scd2", "scd2": cfg},
    )
    loads = [
        [(1, "Leeds", 1), (2, "York", 1)],
        [(1, "Hull", 2), (2, "York", 2), (3, "Bath", 2)],
        [(1, "Hull", 2), (2, "York", 2), (3, "Bath", 2)],
        [(1, "Ripon", 3), (2, "York", 3)],
    ]
    for rows in loads:
        pl.DataFrame([{"customer_id": i, "town": t, "changed_on": date(2026, 12, d)} for i, t, d in rows]).write_delta(
            str(tmp_path / "customers"), mode="overwrite"
        )
        _run(contract, engine)
    stored = pl.read_delta(str(tmp_path / "dim_customer")).sort("customer_id", "_version")
    seen = [
        (i, v, t, str(f)[:10], str(e)[:10], c)
        for i, v, t, f, e, c in stored.select(
            "customer_id", "_version", "town", "effective_from", "effective_to", "is_current"
        ).rows()
    ]
    first = (
        {1: "2026-12-01", 2: "2026-12-01", 3: "2026-12-02"} if start is None else dict.fromkeys((1, 2, 3), "1900-01-01")
    )
    assert seen == [
        (1, 1, "Leeds", first[1], "2026-12-02", False),
        (1, 2, "Hull", "2026-12-02", "2026-12-03", False),
        (1, 3, "Ripon", "2026-12-03", "9999-12-31", True),
        (2, 1, "York", first[2], "9999-12-31", True),
        (3, 1, "Bath", first[3], "9999-12-31", True),
    ]


@pytest.mark.parametrize(
    "values",
    [
        [date(2026, 12, 1), date(2026, 12, 2), None],
        ["O'Hara", "plain", None],
        [1, 2, None],
        [True, False, None],
        [datetime(2026, 12, 1, 9, 30), datetime(2026, 12, 2), None],
        [datetime(2026, 12, 1, 9, 30, tzinfo=timezone.utc), datetime(2026, 12, 2, tzinfo=timezone.utc), None],
    ],
    ids=["date", "text", "number", "flag", "timestamp", "timestamp with zone"],
)
def test_only_the_partitions_in_the_batch_are_replaced(tmp_path, values):
    from deltalake import DeltaTable, write_deltalake

    from lakelogic.core.materialization import _partitions_held

    target = str(tmp_path / "t")
    rows = pl.DataFrame({"part": values, "region": ["n", "n", "s"], "n": [1, 2, 3]}).to_arrow()
    write_deltalake(target, rows, partition_by=["part", "region"])
    for i in (0, 2):  # a value, then the partition with no value
        batch = rows.slice(i, 1).set_column(2, "n", pl.Series([10 * (i + 1)]).to_arrow())
        write_deltalake(target, batch, mode="overwrite", predicate=_partitions_held(batch, ["part", "region"]))
    assert sorted(DeltaTable(target).to_pyarrow_table()["n"].to_pylist()) == [2, 10, 30]


def test_reprocessing_a_day_of_an_overwrite_table_keeps_the_other_days(tmp_path):
    contract = _contract(
        tmp_path,
        "by_day",
        "src",
        {"day": "date", "n": "long"},
        materialization={"strategy": "overwrite", "partition_by": ["day"], "reprocess_date_column": "day"},
    )

    def load(values, **kwargs):
        days = [date(2026, 12, d) for d in (1, 2, 3)]
        pl.DataFrame({"day": days, "n": values}).write_delta(str(tmp_path / "src"), mode="overwrite")
        _run(contract, "polars", **kwargs)
        rows = pl.read_delta(str(tmp_path / "by_day")).select("day", "n").rows()
        return sorted((d.day, n) for d, n in rows)

    assert load([1, 2, 3]) == [(1, 1), (2, 2), (3, 3)]
    assert load([99, 20, 99], reprocess_from="2026-12-02", reprocess_to="2026-12-02") == [(1, 1), (2, 20), (3, 3)]
    assert load([7, 8, 9]) == [(1, 7), (2, 8), (3, 9)]


def test_spark_gets_its_own_partition_setting_back():
    from lakelogic.core.materialization import _spark_partition_overwrite

    class Conf(dict):
        def get(self, key, default=None):
            return dict.get(self, key, default)

        def set(self, key, value):
            self[key] = value

        def unset(self, key):
            self.pop(key, None)

    class Spark:
        conf = Conf()

    key = "spark.sql.sources.partitionOverwriteMode"
    for before in ({}, {key: "static"}):
        Spark.conf = Conf(before)
        with _spark_partition_overwrite(Spark, False):
            assert Spark.conf == before
        with pytest.raises(RuntimeError), _spark_partition_overwrite(Spark, True):
            assert Spark.conf[key] == "dynamic"
            raise RuntimeError
        assert Spark.conf == before


def test_a_joined_delta_table_gives_only_its_current_rows(tmp_path):
    """The hand-over to DuckDB read every parquet file in the folder, replaced ones included."""
    pl.DataFrame({"town_id": [1], "net": [8.0]}).write_delta(str(tmp_path / "sales"))
    for name in ("Old", "Older", "York"):
        pl.DataFrame({"town_id": [1], "town": [name]}).write_delta(str(tmp_path / "towns"), mode="overwrite")
    contract = _contract(
        tmp_path,
        "by_town",
        "sales",
        {"town": "string", "net": "double", "label": "string"},
        links=[{"name": "towns", "type": "delta", "path": str(tmp_path / "towns")}],
        # DATE_FORMAT is Spark's: Polars cannot run it, so DuckDB does.
        transformations=[
            {
                "phase": "pre",
                "sql": "SELECT t.town, s.net, DATE_FORMAT(DATE '2026-12-01', 'yyyy') AS label "
                "FROM source s JOIN towns t ON s.town_id = t.town_id",
            }
        ],
        materialization={"strategy": "overwrite"},
    )
    _run(contract, "polars")
    assert pl.read_delta(str(tmp_path / "by_town")).select("town", "net", "label").rows() == [("York", 8.0, "2026")]


@pytest.mark.parametrize("kind", ["folder", "table"])
def test_spark_loads_old_history_first_then_only_new_days(tmp_path, kind):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession()
    if spark is None:
        pytest.skip("no local Spark with Delta")
    spark.sql("DROP DATABASE IF EXISTS dl CASCADE")
    spark.sql("CREATE DATABASE dl")
    at = (lambda n: f"table:dl.{n}") if kind == "table" else (lambda n: (tmp_path / n).as_posix())
    contract = {
        "version": "1.0.0",
        "dataset": "daily",
        "info": {"title": "daily", "table_name": "daily"},
        "source": {
            "type": "table",
            "path": at("src"),
            "format": "delta",
            "load_mode": "incremental",
            "watermark_field": "day",
        },
        "model": {"fields": [{"name": "day", "type": "date"}, {"name": "n", "type": "long"}]},
        "lineage": {"enabled": False},
        "metadata": {"run_log_dir": str(tmp_path / "runs")},
        "materialization": {
            "strategy": "append",
            "format": "delta",
            "partition_by": ["day"],
            "target_path": at("daily"),
        },
    }

    def load(rows):
        writer = spark.createDataFrame(rows, "day date, n long").write.format("delta").mode("append")
        writer.saveAsTable("dl.src") if kind == "table" else writer.save(at("src"))
        proc = DataProcessor(engine="spark", contract=contract)
        result = proc.run_source()
        proc.materialize(result.good, result.bad)
        out = spark.table("dl.daily") if kind == "table" else spark.read.format("delta").load(at("daily"))
        return sorted((str(r.day), r.n) for r in out.collect())

    try:
        first = [("2019-03-01", 1), ("2026-12-01", 2)]
        assert load([(date(2019, 3, 1), 1), (date(2026, 12, 1), 2)]) == first
        assert load([(date(2026, 12, 2), 3)]) == [*first, ("2026-12-02", 3)]
    finally:
        spark.sql("DROP DATABASE IF EXISTS dl CASCADE")
