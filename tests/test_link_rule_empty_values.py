"""A ``referential_integrity`` rule checks that a link points to a real record. An empty value
points to nothing, so it passes, the same on every engine and as dbt's ``relationships`` test."""

from __future__ import annotations

import polars as pl
import pytest
import yaml

from lakelogic import DataProcessor
from lakelogic.adapters import dbt

ORDERS = {"order_id": ["1", "2", "3"], "customer_id": ["c1", "unknown", None]}


def _contract(tmp_path, **extra):
    pl.DataFrame({"customer_id": ["c1", "c2", None]}).write_parquet(tmp_path / "customers.parquet")
    doc = {
        "version": "1.0.0",
        "dataset": "orders",
        "info": {"title": "Orders", "table_name": "orders", "target_layer": "silver"},
        "model": {
            "fields": [{"name": "order_id", "type": "string"}, {"name": "customer_id", "type": "string", **extra}]
        },
        "links": [{"name": "customers", "path": (tmp_path / "customers.parquet").as_posix(), "type": "parquet"}],
        "quality": {
            "row_rules": [
                {"referential_integrity": {"field": "customer_id", "reference": "customers", "key": "customer_id"}}
            ]
        },
    }
    path = tmp_path / "orders.yaml"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return path


def _ids(frame):
    if hasattr(frame, "toPandas"):
        return sorted(r["order_id"] for r in frame.select("order_id").collect())
    frame = frame.pl() if hasattr(frame, "pl") else frame
    return sorted(frame["order_id"].to_list())


def _run(path, engine):
    source = pl.DataFrame(ORDERS)
    if engine == "spark":
        pytest.importorskip("pyspark")
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
        source = spark.createDataFrame(list(zip(*ORDERS.values())), "order_id string, customer_id string")
    result = DataProcessor(contract=str(path), engine=engine).run(source)
    good, bad = (result.good, result.bad) if hasattr(result, "good") else result
    return _ids(good), _ids(bad)


@pytest.mark.parametrize("engine", ["polars", "duckdb", "spark"])
def test_an_empty_link_passes_and_a_broken_one_does_not(tmp_path, engine):
    assert _run(_contract(tmp_path), engine) == (["1", "3"], ["2"])


@pytest.mark.parametrize("engine", ["duckdb", "spark"])
def test_a_hand_written_check_is_not_fooled_by_an_empty_key_in_the_linked_table(tmp_path, engine):
    """The linked table has a row with no key. On Spark every broken link passed as good."""
    path = _contract(tmp_path)
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    sql = "customer_id IS NULL OR customer_id IN (SELECT customer_id FROM customers)"
    doc["quality"]["row_rules"] = [{"name": "known_customer", "sql": sql}]
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    assert _run(path, engine) == (["1", "3"], ["2"])


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_a_required_link_still_refuses_an_empty_value(tmp_path, engine):
    assert _run(_contract(tmp_path, required=True), engine) == (["1"], ["2", "3"])


def _import(tmp_path, tests, key="data_tests"):
    column = {"name": "customer_id", key: tests}
    schema = tmp_path / "schema.yml"
    schema.write_text(yaml.safe_dump({"models": [{"name": "orders", "columns": [column]}]}), encoding="utf-8")
    return dbt.DbtAdapter(schema)


@pytest.fixture
def warnings():
    from loguru import logger

    seen: list[str] = []
    sink = logger.add(lambda m: seen.append(str(m)), level="WARNING")
    yield seen
    logger.remove(sink)


@pytest.mark.parametrize("key", ["tests", "data_tests"])
@pytest.mark.parametrize("nested", [True, False])
def test_every_spelling_of_a_dbt_relationship_is_a_real_link_check(tmp_path, key, nested):
    args = {"to": "ref('customers')", "field": "customer_id"}
    contract = _import(tmp_path, [{"relationships": {"arguments": args} if nested else args}], key).model_to_contract()
    rule = contract.quality.row_rules[0].referential_integrity
    assert (rule["field"], rule["reference"], rule["key"]) == ("customer_id", "customers", "customer_id")
    assert [(link.name, link.path) for link in contract.links] == [("customers", "table:customers")]


@pytest.mark.parametrize(
    "to, name, table",
    [
        ("source('raw', 'customers')", "raw_customers", "raw.customers"),
        ("ref('crm', 'customers')", "customers", "customers"),
        ("ref('customers', v=2)", "customers_v2", "customers_v2"),
        ("ref('orders')", "orders_ref", "orders"),
        ("{{ ref('customers') }}", "customers", "customers"),
    ],
)
def test_where_a_dbt_relationship_points(tmp_path, to, name, table):
    contract = _import(tmp_path, [{"relationships": {"to": to, "field": "id"}}]).model_to_contract()
    assert [(link.name, link.path) for link in contract.links] == [(name, f"table:{table}")]


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_an_imported_relationship_runs_and_quarantines_the_broken_link(tmp_path, engine):
    adapter = _import(tmp_path, [{"relationships": {"arguments": {"to": "ref('customers')", "field": "customer_id"}}}])
    doc = yaml.safe_load(adapter.to_yaml())
    pl.DataFrame({"customer_id": ["c1"]}).write_parquet(tmp_path / "customers.parquet")
    doc["links"][0].update(path=(tmp_path / "customers.parquet").as_posix(), type="parquet")
    doc["model"]["fields"].insert(0, {"name": "order_id", "type": "string"})
    path = tmp_path / "imported.yaml"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    assert _run(path, engine) == (["1", "3"], ["2"])


@pytest.mark.parametrize(
    "test",
    [
        {"relationships": {"to": "somewhere", "field": "id"}},
        {"relationships": {"to": "ref('customers')"}},
        {"relationships": {"to": "ref('customers')", "field": "id", "config": {"where": "status = 'open'"}}},
        {"not_null": {"config": {"where": "status = 'open'"}}},
        {"our_own_test": {"limit": 3}},
        "our_other_test",
    ],
)
def test_a_dbt_test_that_cannot_come_across_is_named_not_dropped_silently(tmp_path, warnings, test):
    contract = _import(tmp_path, [test]).model_to_contract()
    assert contract.quality is None and contract.model.fields[0].required is False
    assert any("orders.customer_id" in w and "NOT imported" in w for w in warnings)
