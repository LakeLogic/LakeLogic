"""Spark + Iceberg behaviours found running RideFlow on Dataproc and AWS Glue (2026-11-29).

1. A merge with ``merge_dedup_guard`` succeeds on Iceberg: the guard's "keep the newest row" order
   was ``monotonically_increasing_id()``, non-deterministic, and Iceberg's MERGE INTO refused the
   source (INVALID_NON_DETERMINISTIC_EXPRESSIONS) -- every silver table failed on its second run.
2. An append to a missing Iceberg table creates it as an ``append`` snapshot, which an Iceberg
   streaming reader accepts; an ``overwrite`` snapshot made every stream fail on its first run.
3. A lineage column with no value is typed text: a bare NULL is Spark's void type, which Iceberg v2
   cannot store ("unknown is not supported until v3").

Skipped without a real Spark (RUN_SPARK_TESTS=1) or the Iceberg runtime in the local Ivy cache.
"""

from pathlib import Path

import pytest

JAR = next(
    iter(
        sorted((Path.home() / ".ivy2.5.2" / "jars").glob("org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-*.jar"))
        + sorted((Path.home() / ".ivy2" / "jars").glob("org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-*.jar"))
    ),
    None,
)


@pytest.fixture(scope="module")
def iceberg_spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    if JAR is None:
        pytest.skip("Iceberg Spark runtime jar not in the local Ivy cache")
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    shared = active is not None and bool(active.conf.get("spark.sql.catalog.local", None))
    if active is not None and not shared:
        active.stop()
    warehouse = tmp_path_factory.mktemp("iceberg_fixes_wh").as_posix()
    spark = (
        active
        if shared
        else (
            SparkSession.builder.master("local[1]")
            .appName("lakelogic-iceberg-platform-fixes")
            .config("spark.jars", str(JAR))
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", warehouse)
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
    yield spark
    if not shared:
        spark.stop()  # the shared conftest session stays up for later modules


def _contract(strategy, **mat):
    return {
        "version": "1.0.0",
        "info": {"title": "Trips", "table_name": "trips"},
        "primary_key": ["id"],
        "model": {"fields": [{"name": "id", "type": "integer"}, {"name": "fare", "type": "double"}]},
        "materialization": {"strategy": strategy, "format": "iceberg", **mat},
    }


def test_a_guarded_merge_succeeds_on_iceberg_and_keeps_one_row_per_key(iceberg_spark):
    from lakelogic import DataProcessor

    spark = iceberg_spark
    target = "table:local.silver.trips_merge"
    contract = _contract("merge", merge_dedup_guard=True)
    first = spark.createDataFrame([(1, 10.0), (2, 20.0)], "id int, fare double")
    DataProcessor(engine="spark", contract=contract).run(first, materialize=True, materialize_target=target)
    # The second run MERGEs into the existing table, with a duplicate key in the batch.
    second = spark.createDataFrame([(2, 21.0), (2, 22.0), (3, 30.0)], "id int, fare double")
    DataProcessor(engine="spark", contract=contract).run(second, materialize=True, materialize_target=target)
    rows = {r["id"]: r["fare"] for r in spark.table("local.silver.trips_merge").collect()}
    assert sorted(rows) == [1, 2, 3]
    assert rows[2] in (21.0, 22.0)


def test_the_dedup_order_is_deterministic(iceberg_spark):
    from lakelogic.core.materialization import _merge_dedup_order

    df = iceberg_spark.createDataFrame([(1, 1.0)], "id int, fare double")
    plan = df.orderBy(*_merge_dedup_order(df))._jdf.queryExecution().analyzed()
    assert plan.deterministic()


def test_an_append_creates_an_iceberg_table_with_an_append_snapshot(iceberg_spark):
    from lakelogic import DataProcessor

    spark = iceberg_spark
    df = spark.createDataFrame([(1, 10.0)], "id int, fare double")
    DataProcessor(engine="spark", contract=_contract("append")).run(
        df, materialize=True, materialize_target="table:local.silver.trips_append"
    )
    ops = [r["operation"] for r in spark.sql("SELECT operation FROM local.silver.trips_append.snapshots").collect()]
    assert ops == ["append"]


def test_an_empty_lineage_value_is_typed_text(iceberg_spark):
    from lakelogic.core.lineage import inject_lineage
    from lakelogic.core.models import DataContract

    df = iceberg_spark.createDataFrame([(1,)], "id int")
    contract = DataContract(**{**_contract("append"), "lineage": {"enabled": True}})
    # A stream has no one source path: source_path=None, so `_lakelogic_source` has no value.
    good, _bad = inject_lineage(df, df, contract, "spark", "run-1", None, None)
    types = {f.name: f.dataType.simpleString() for f in good.schema}
    assert "_lakelogic_source" in types, types
    assert "void" not in types.values(), types
    # And Iceberg stores it.
    good.writeTo("local.silver.trips_lineage").create()
    assert iceberg_spark.table("local.silver.trips_lineage").count() == 1
