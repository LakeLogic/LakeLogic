"""`server.cast_to_string` lands raw Bronze as text: nested values become JSON, and the
table's text columns are not a type change the next load must migrate (2026-12-23)."""

import json

import polars as pl

from lakelogic.core.schema_alignment import contract_spark_types


class _Field:
    def __init__(self, name, type_):
        self.name, self.type = name, type_


class _Server:
    cast_to_string = True


class _Contract:
    def __init__(self, cast):
        self.model = type("M", (), {"fields": [_Field("amount", "decimal"), _Field("n", "integer")]})()
        self.server = _Server() if cast else None
        self.materialization = None


def test_text_bronze_expects_text_columns():
    assert contract_spark_types(_Contract(cast=True)) == {"amount": "string", "n": "string"}


def test_typed_contract_keeps_declared_types():
    types = contract_spark_types(_Contract(cast=False))
    assert types["n"] != "string" and types["amount"] != "string"


def test_nested_values_land_as_json():
    from lakelogic.engines.polars import PolarsAdapter

    adapter = PolarsAdapter.__new__(PolarsAdapter)
    adapter.contract = _Contract(cast=True)
    df = pl.DataFrame({"drivers": [[{"no": 1, "dob": "1990-01-01"}], None], "n": [1, 2], "_lakelogic_run_id": [7, 7]})
    out = df.with_columns(adapter._all_as_text(df.schema))
    assert out.schema["drivers"] == pl.Utf8 and out.schema["n"] == pl.Utf8
    assert json.loads(out["drivers"][0]) == [{"no": 1, "dob": "1990-01-01"}]
    assert out["drivers"][1] is None
    assert out.schema["_lakelogic_run_id"] == pl.Int64  # LakeLogic's own columns keep their type
