"""A contract's descriptions reach the Delta table, on creation and on every later update.

Fabric and Databricks showed "Add description" on every table and column a pipeline wrote:
  - path tables (every Fabric lakehouse table) were created by delta-rs with no comments, and the
    Spark path write never set any;
  - the table-level description was never written on any path;
  - an existing table kept whatever it had when created (``CREATE TABLE IF NOT EXISTS``).

These run against REAL Delta tables: delta-rs always, delta-spark when Spark, Delta and Java are
available (the Spark half skips otherwise).
"""

from __future__ import annotations

import copy

import polars as pl
import pytest
from deltalake import DeltaTable

from lakelogic.core.ddl import create_table
from lakelogic.core.materialization import materialize_dataframe
from lakelogic.core.models import DataContract
from lakelogic.core.table_descriptions import contract_descriptions

TABLE_DESC = "Text messages exchanged with customers.\n  Folded by YAML onto two lines."
BASE = {
    "version": "1.0.0",
    "info": {"title": "SMS logs", "description": TABLE_DESC},
    "model": {
        "fields": [
            {"name": "message_sid", "type": "string", "description": "Unique id of the message."},
            {"name": "body", "type": "string", "description": "It's the text \\ as sent."},
            {"name": "price", "type": "double"},
        ]
    },
    "primary_key": ["message_sid"],
}


def _contract(target: str, strategy: str = "append", **overrides) -> DataContract:
    data = copy.deepcopy(BASE)
    data["materialization"] = {"strategy": strategy, "target_path": target, "format": "delta"}
    for col, desc in overrides.items():
        if col == "_table":
            data["info"]["description"] = desc
        else:
            next(f for f in data["model"]["fields"] if f["name"] == col)["description"] = desc
    return DataContract(**data)


def _rows():
    return pl.DataFrame({"message_sid": ["m1", "m2"], "body": ["hi", "yo"], "price": [0.1, 0.2]})


def _deltars_state(path: str):
    dt = DeltaTable(path)
    cols = {f.name: dict(f.metadata or {}).get("comment") for f in dt.schema().fields}
    return dt.metadata().description, cols, dt.version()


def test_descriptions_are_single_line_and_skip_blanks():
    table_desc, cols = contract_descriptions(_contract("x"))
    assert table_desc == "Text messages exchanged with customers. Folded by YAML onto two lines."
    assert cols == {"message_sid": "Unique id of the message.", "body": "It's the text \\ as sent."}


# ── delta-rs ─────────────────────────────────────────────────────────────────


def test_deltars_create_writes_table_and_column_descriptions(tmp_path):
    """THE DEFECT: DDL mode on a path created the table with no description at all."""
    path = (tmp_path / "sms").as_posix()
    create_table(_contract(path), "polars")
    desc, cols, _ = _deltars_state(path)
    assert desc == "Text messages exchanged with customers. Folded by YAML onto two lines."
    assert cols["message_sid"] == "Unique id of the message."
    assert cols["body"] == "It's the text \\ as sent."
    assert cols["price"] is None


def test_deltars_first_write_without_ddl_gets_descriptions(tmp_path):
    path = (tmp_path / "sms").as_posix()
    materialize_dataframe(_rows(), _contract(path), engine_name="polars")
    desc, cols, _ = _deltars_state(path)
    assert desc.startswith("Text messages")
    assert cols["message_sid"] == "Unique id of the message."


@pytest.mark.parametrize("strategy", ["append", "overwrite", "merge"])
def test_deltars_rerun_with_nothing_changed_adds_no_commits(tmp_path, strategy):
    path = (tmp_path / "sms").as_posix()
    contract = _contract(path, strategy)
    materialize_dataframe(_rows(), contract, engine_name="polars")
    _, _, v1 = _deltars_state(path)
    materialize_dataframe(_rows(), contract, engine_name="polars")
    desc, cols, v2 = _deltars_state(path)
    assert v2 == v1 + 1, "the data write only: descriptions already matched"
    assert desc.startswith("Text messages") and cols["body"] == "It's the text \\ as sent."


def test_deltars_update_reaches_an_existing_table(tmp_path):
    """A description edited in the contract reaches the table on its next create AND write."""
    path = (tmp_path / "sms").as_posix()
    create_table(_contract(path), "polars")

    create_table(_contract(path, message_sid="Twilio message SID."), "polars")
    assert _deltars_state(path)[1]["message_sid"] == "Twilio message SID."

    materialize_dataframe(
        _rows(), _contract(path, _table="Customer SMS.", price="Charge in USD."), engine_name="polars"
    )
    desc, cols, _ = _deltars_state(path)
    assert desc == "Customer SMS."
    assert cols["price"] == "Charge in USD."
    assert cols["message_sid"] == "Unique id of the message."  # the contract is the source: back to its text


# ── Spark ────────────────────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None and "DeltaSparkSessionExtension" in (active.conf.get("spark.sql.extensions", "") or ""):
        yield active
        return
    builder = (
        SparkSession.builder.appName("lakelogic-description-tests")
        .master("local[1]")
        .config("spark.sql.warehouse.dir", tmp_path_factory.mktemp("warehouse").as_posix())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
    )
    try:
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception as exc:
        pytest.skip(f"Spark with Delta is unavailable here: {exc}")
    session.sparkContext.setLogLevel("ERROR")
    yield session  # not stopped: one SparkContext per JVM, later modules reuse it


def _spark_state(spark, ref: str):
    cols = {f.name: (f.metadata or {}).get("comment") for f in spark.table(ref).schema.fields}
    detail = spark.sql(f"DESCRIBE DETAIL {ref}").first()
    version = spark.sql(f"DESCRIBE HISTORY {ref}").agg({"version": "max"}).first()[0]
    return detail["description"], cols, version


def _spark_rows(spark):
    return spark.createDataFrame([("m1", "hi", 0.1), ("m2", "yo", 0.2)], ["message_sid", "body", "price"])


@pytest.mark.parametrize("strategy", ["append", "overwrite", "merge"])
def test_spark_path_table_gets_descriptions_and_updates(spark, tmp_path, strategy):
    """THE FABRIC DEFECT: a Spark write BY PATH never set a description."""
    path = (tmp_path / f"sms_{strategy}").as_posix()
    ref = f"delta.`{path}`"
    materialize_dataframe(_spark_rows(spark), _contract(path, strategy), engine_name="spark")
    desc, cols, v1 = _spark_state(spark, ref)
    assert desc == "Text messages exchanged with customers. Folded by YAML onto two lines."
    assert cols["message_sid"] == "Unique id of the message."
    assert cols["body"] == "It's the text \\ as sent."

    materialize_dataframe(_spark_rows(spark), _contract(path, strategy), engine_name="spark")
    _, _, v2 = _spark_state(spark, ref)
    if strategy != "overwrite":
        # An overwrite may replace the schema, and with it the comments it then re-sets.
        assert v2 == v1 + 1, "the data write only: descriptions already matched"

    materialize_dataframe(
        _spark_rows(spark), _contract(path, strategy, _table="Customer SMS.", body="Text."), engine_name="spark"
    )
    desc, cols, _ = _spark_state(spark, ref)
    assert desc == "Customer SMS."
    assert cols["body"] == "Text."
    assert cols["message_sid"] == "Unique id of the message."


def test_spark_catalog_table_create_then_update(spark):
    """Databricks: DDL created the table with column comments but no table description, and an
    existing table never picked up an edited description."""
    name = "default.sms_descriptions_test"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    try:
        create_table(_contract(f"table:{name}"), "spark")
        desc, cols, _ = _spark_state(spark, name)
        assert desc == "Text messages exchanged with customers. Folded by YAML onto two lines."
        assert cols["message_sid"] == "Unique id of the message."

        create_table(_contract(f"table:{name}", message_sid="Twilio message SID."), "spark")
        assert _spark_state(spark, name)[1]["message_sid"] == "Twilio message SID."

        materialize_dataframe(
            _spark_rows(spark), _contract(f"table:{name}", _table="Customer SMS."), engine_name="spark"
        )
        desc, cols, _ = _spark_state(spark, name)
        assert desc == "Customer SMS."
        assert cols["message_sid"] == "Unique id of the message."  # this contract's value again
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
