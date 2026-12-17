"""`decimal(p,s)` is an exact decimal on every engine; a bare `decimal` stays double.

LakeLet on AWS Glue, 2026-12-10: a contract cast `agreed_rent` to DECIMAL(10,2), the first run
created the Iceberg column as decimal(10,2), and every later run stopped with "needs migration":
the schema check could not map a parameterised decimal (only the DDL knew it).
"""

import pytest

from lakelogic.core import types as t
from lakelogic.core.schema_alignment import plan_alignment


@pytest.mark.parametrize(
    "dialect,expected",
    [
        ("spark", "DECIMAL(10,2)"),
        ("databricks", "DECIMAL(10,2)"),
        ("duckdb", "DECIMAL(10,2)"),
        ("snowflake", "NUMBER(10,2)"),
        ("bigquery", "NUMERIC(10,2)"),
        ("postgresql", "NUMERIC(10,2)"),
        ("mysql", "DECIMAL(10,2)"),
        ("mssql", "DECIMAL(10,2)"),
        ("sqlite", "NUMERIC"),
    ],
)
def test_decimal_p_s_creates_and_casts_the_same_exact_type(dialect, expected):
    assert t.ddl_type("decimal(10,2)", dialect) == expected
    assert t.cast_type("decimal(10, 2)", dialect) == expected
    assert t.kind_of("numeric(10,2)") == t.DECIMAL


def test_bare_decimal_is_still_double():
    assert t.cast_type("decimal", "spark") == "DOUBLE"
    assert t.spark_type_name("decimal") == "double"


def test_engine_maps_answer_for_decimal_p_s():
    m = t.as_cast_map("duckdb")
    assert m.get("decimal(12,4)") == "DECIMAL(12,4)"
    assert "decimal(12,4)" in m
    assert m["numeric(9)"] == "DECIMAL(9,0)"
    assert m.get("no_such_type", "VARCHAR") == "VARCHAR"
    assert t.as_arrow_map().get("decimal(10,2)") == "decimal128(10, 2)"
    assert t.as_ddl_map()["decimal(10,2)"]["snowflake"] == "NUMBER(10,2)"


def test_bigquery_switches_to_bignumeric_past_numeric_limits():
    assert t.cast_type("decimal(38,9)", "bigquery") == "NUMERIC(38,9)"
    assert t.cast_type("decimal(40,12)", "bigquery") == "BIGNUMERIC(40,12)"


def test_arrow_polars_and_spark_names():
    pa = pytest.importorskip("pyarrow")
    pl = pytest.importorskip("polars")
    assert t.pyarrow_type("decimal(10,2)") == pa.decimal128(10, 2)
    assert t.pyarrow_type("decimal(50,10)") == pa.decimal256(50, 10)
    assert t.polars_dtype("decimal(10,2)") == pl.Decimal(10, 2)
    assert t.spark_type_name("decimal(10,2)") == "decimal(10,2)"


def test_invalid_precision_is_refused_not_guessed():
    with pytest.raises(t.UnknownContractType):
        t.spec_for("decimal(5,9)")
    with pytest.raises(t.UnknownContractType):
        t.spec_for("decimal(0,0)")
    assert not t.is_known("decimal(5,9)")
    assert t.is_known("decimal(10,2)")


def test_schema_check_matches_a_decimal_table_and_widens_precision():
    same = plan_alignment({"agreed_rent": "decimal(10,2)"}, {"agreed_rent": t.spark_type_name("decimal(10,2)")})
    assert not (same.rewrite or same.widen or same.add)
    wider = plan_alignment({"x": "decimal(10,2)"}, {"x": t.spark_type_name("decimal(12,2)")})
    assert wider.widen == [("x", "decimal(10,2)", "decimal(12,2)")] and not wider.rewrite
    to_double = plan_alignment({"x": "decimal(10,2)"}, {"x": t.spark_type_name("decimal")})
    assert to_double.rewrite  # still a real type change, still a migration


def test_generator_makes_exact_decimals():
    pytest.importorskip("polars")
    import yaml

    from lakelogic.core.generator import DataGenerator

    doc = {
        "version": "1.0.0",
        "info": {"table_name": "t"},
        "model": {"fields": [{"name": "id", "type": "string"}, {"name": "amt", "type": "decimal(10,2)"}]},
    }
    df = DataGenerator.generate_related({"t": yaml.safe_dump(doc)}, rows=5, seed=1, output_format="polars")["t"]
    assert str(df.schema["amt"]).startswith("Decimal")


def test_a_local_table_wider_than_the_contract_needs_nothing():
    """The local engines store float as double and int as bigint. The next run onto that table
    used to be refused as a narrowing."""
    from lakelogic.core.schema_alignment import plan_alignment

    plan = plan_alignment({"rating": "double", "trips": "bigint"}, {"rating": "float", "trips": "int"},
                          accept_wider_table=True)
    assert plan.rewrite == [] and plan.widen == []
    strict = plan_alignment({"rating": "double"}, {"rating": "float"})
    assert strict.rewrite == [("rating", "double", "float")]
