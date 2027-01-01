"""Snowflake and BigQuery hand their rows back as pandas tables. From 2.19.0 to 2.21.0 every such
run stopped with "The truth value of a Index is ambiguous", and no test ran one end to end."""

import importlib

import pandas as pd
import pytest

from lakelogic import DataProcessor

CONTRACT = """
version: 1.0.0
dataset: orders
info: {title: Orders, table_name: orders, target_layer: silver}
model: {fields: [{name: id, type: string}]}
"""


@pytest.mark.parametrize("engine, adapter", [("snowflake", "SnowflakeAdapter"), ("bigquery", "BigQueryAdapter")])
@pytest.mark.parametrize("columns", [["id"], ["id", "_source_file"], []])
def test_a_run_that_returns_pandas_finishes(engine, adapter, columns, tmp_path, monkeypatch):
    cls = getattr(importlib.import_module(f"lakelogic.engines.{engine}"), adapter)
    rows = {c: ["01"] for c in columns}
    monkeypatch.setattr(cls, "execute", lambda self, df: (pd.DataFrame(rows), pd.DataFrame(rows)))
    path = tmp_path / "orders.yaml"
    path.write_text(CONTRACT, encoding="utf-8")
    result = DataProcessor(contract=str(path), engine=engine).run("db.orders")
    expected = [c for c in columns if c != "_source_file"]
    assert [c for c in result.good.columns if c in rows] == expected
    assert [c for c in result.bad.columns if c in rows] == expected


def test_documents_are_counted_in_a_pandas_table():
    from lakelogic.core.document_quarantine import _documents_in

    assert _documents_in(pd.DataFrame({"doc": ["a", "a", "b"]}), "doc") == {"a", "b"}
    assert _documents_in(pd.DataFrame(), "doc") == set()
