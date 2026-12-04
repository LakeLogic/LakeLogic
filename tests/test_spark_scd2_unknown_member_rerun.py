"""Spark SCD2: a re-run keeps one unknown member, under its '-1' key, and every version's reason.

Measured on Databricks (2026-12-04): LakeWell `gold_dim_crm_member` re-ran with nothing changed and
came back with two current "Unknown" members. The Spark rewrite re-hashed the unknown member's
'-1' key and blanked `_change_reason` on every carried-forward version, which erased both marks
the unknown-member injection checks, so it added another. Facts pointing at '-1' then matched the
new row while the old one lingered as a duplicate current version.

Skipped when Spark, Delta or Java are unavailable.
"""

from __future__ import annotations

import pytest

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

from lakelogic.core.ddl import generate_ddl  # noqa: E402
from lakelogic.core.materialization import _materialize_spark_dataframe  # noqa: E402
from lakelogic.core.models import DataContract  # noqa: E402

from .test_spark_scd2_ddl_table import spark  # noqa: E402,F401  (shared Delta session fixture)

TABLE = "ll_scd2_unknown.dim_member"


def _contract():
    return DataContract(
        **{
            "version": "1.0",
            "info": {"title": "dim_member"},
            "primary_key": ["member_id"],
            "model": {
                "fields": [
                    {"name": "member_sk", "type": "string"},
                    {"name": "member_id", "type": "string"},
                    {"name": "status", "type": "string"},
                    {"name": "effective_from", "type": "timestamp"},
                    {"name": "effective_to", "type": "timestamp"},
                    {"name": "is_current", "type": "boolean"},
                    {"name": "version_number", "type": "long"},
                ]
            },
            "materialization": {
                "strategy": "scd2",
                "format": "delta",
                "scd2": {
                    "surrogate_key": "member_sk",
                    "effective_from_field": "effective_from",
                    "effective_to_field": "effective_to",
                    "current_flag_field": "is_current",
                    "version_column": "version_number",
                    "track_columns": ["status"],
                    # Not the 1900 default: Python on Windows cannot convert it when Spark
                    # returns a row (see test_spark_scd2_ddl_table.py).
                    "effective_from_default": "2000-01-01 00:00:00",
                    "effective_to_default": "2999-12-31 00:00:00",
                    "unknown_member": {"enabled": True, "default_values": {"member_id": "Unknown"}},
                },
            },
        }
    )


def _rows(spark):
    return spark.table(TABLE).select("member_sk", "member_id", "status", "_change_reason", "is_current").collect()


def test_a_rerun_keeps_one_unknown_member_and_the_reasons(spark):  # noqa: F811
    spark.sql("CREATE SCHEMA IF NOT EXISTS ll_scd2_unknown")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    contract = _contract()
    spark.sql(generate_ddl(contract, "spark", table_name=TABLE))

    first = spark.createDataFrame([("M1", "Active"), ("M2", "Active")], ["member_id", "status"])
    _materialize_spark_dataframe(first, contract, f"table:{TABLE}", "delta")
    before = {r["member_id"]: r for r in _rows(spark)}
    assert before["Unknown"]["member_sk"] == "-1"

    # The same rows again (nothing changed), then a real change for M2.
    _materialize_spark_dataframe(first, contract, f"table:{TABLE}", "delta")
    changed = spark.createDataFrame([("M1", "Active"), ("M2", "Lapsed")], ["member_id", "status"])
    _materialize_spark_dataframe(changed, contract, f"table:{TABLE}", "delta")

    rows = _rows(spark)
    unknown = [r for r in rows if r["member_id"] == "Unknown"]
    assert len(unknown) == 1, unknown
    assert unknown[0]["member_sk"] == "-1" and unknown[0]["_change_reason"] == "unknown_member"
    # M1 never changed: its first version keeps the reason it was opened with.
    m1 = [r for r in rows if r["member_id"] == "M1"]
    assert len(m1) == 1 and m1[0]["_change_reason"] == before["M1"]["_change_reason"] is not None
    # M2 changed once: two versions, one current.
    m2 = [r for r in rows if r["member_id"] == "M2"]
    assert len(m2) == 2 and sum(r["is_current"] for r in m2) == 1
