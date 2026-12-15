"""Spark SCD2: a NULL change date falls back to the run's time, so history stays in order.

LakeConform on Spark (2026-12-10): with no ``timestamp_field`` the change date is the
``effective_from`` column itself, which schema alignment had already added to the incoming
frame as NULL. ``_spark_scd2_dataframe`` copied that NULL: the new version got a NULL
``effective_from``, the closed row a NULL ``effective_to``, and the version numbering (NULLs
first) put C003's 800 limit as version 1 and the old 500 as the current version 2.

Runs with RUN_SPARK_TESTS=1.
"""

from __future__ import annotations

import pytest

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

from lakelogic.core.ddl import generate_ddl  # noqa: E402
from lakelogic.core.materialization import _materialize_spark_dataframe  # noqa: E402
from lakelogic.core.models import DataContract  # noqa: E402

from .test_spark_scd2_ddl_table import spark  # noqa: E402,F401  (shared Delta session fixture)

TABLE = "ll_scd2_null_cd.dim_customer"


def _contract(now: str) -> DataContract:
    return DataContract(
        **{
            "version": "1.0",
            "info": {"title": "dim_customer"},
            "primary_key": ["customer_id"],
            "model": {
                "fields": [
                    {"name": "customer_sk", "type": "string"},
                    {"name": "customer_id", "type": "string"},
                    {"name": "credit_limit", "type": "double"},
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
                    "surrogate_key": "customer_sk",
                    "effective_from_field": "effective_from",
                    "effective_to_field": "effective_to",
                    "current_flag_field": "is_current",
                    "version_column": "version_number",
                    "track_columns": ["credit_limit"],
                    "effective_from_default": "2000-01-01 00:00:00",
                    "effective_to_default": "2999-12-31 00:00:00",
                    "default_effective_from": now,
                },
            },
        }
    )


def _batch(spark, rows):  # noqa: F811
    # As schema alignment hands it over: the SCD2 control columns present, all NULL.
    return spark.createDataFrame(
        rows,
        "customer_id string, credit_limit double, effective_from timestamp, effective_to timestamp, is_current boolean",
    )


def test_null_effective_from_falls_back_to_now_and_versions_stay_ordered(spark):  # noqa: F811
    spark.sql("CREATE SCHEMA IF NOT EXISTS ll_scd2_null_cd")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    spark.sql(generate_ddl(_contract("2026-12-01 06:00:00"), "spark", table_name=TABLE))

    first = _batch(spark, [("C003", 500.0, None, None, None), ("C004", 100.0, None, None, None)])
    _materialize_spark_dataframe(first, _contract("2026-12-01 06:00:00"), f"table:{TABLE}", "delta")
    second = _batch(spark, [("C003", 800.0, None, None, None), ("C004", 100.0, None, None, None)])
    _materialize_spark_dataframe(second, _contract("2026-12-02 06:00:00"), f"table:{TABLE}", "delta")

    rows = (
        spark.table(TABLE)
        .where("customer_id = 'C003'")
        .orderBy("version_number")
        .selectExpr(
            "credit_limit",
            "is_current",
            "version_number",
            "CAST(effective_from AS STRING) AS ef",
            "CAST(effective_to AS STRING) AS et",
        )
        .collect()
    )
    assert [(r.credit_limit, r.is_current, r.version_number) for r in rows] == [(500.0, False, 1), (800.0, True, 2)]
    assert rows[1].ef is not None and rows[1].ef.startswith("2026-12-02 06:00:00")
    assert rows[0].et is not None and rows[0].et.startswith("2026-12-02 06:00:00")
    assert spark.table(TABLE).where("customer_id = 'C004'").count() == 1
