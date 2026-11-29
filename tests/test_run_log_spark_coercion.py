"""A clean run's int 0 must reach a DoubleType run-log column as 0.0 (Dataproc, 2026-11-29)."""

import pytest

types = pytest.importorskip("pyspark.sql.types")

from lakelogic.core.run_log import _coerce_to_schema  # noqa: E402


def test_values_take_their_column_type():
    schema = types.StructType(
        [
            types.StructField("quarantine_ratio", types.DoubleType(), True),
            types.StructField("counts_good", types.LongType(), True),
            types.StructField("status", types.StringType(), True),
            types.StructField("estimated_cost", types.DoubleType(), True),
        ]
    )
    out = _coerce_to_schema(
        {"quarantine_ratio": 0, "counts_good": 12.0, "status": 5, "estimated_cost": None, "extra": 1},
        schema,
    )
    assert out == {"quarantine_ratio": 0.0, "counts_good": 12, "status": "5", "estimated_cost": None, "extra": 1}
    assert isinstance(out["quarantine_ratio"], float) and isinstance(out["counts_good"], int)
    # The exact check Spark runs in createDataFrame, without a JVM.
    from pyspark.sql.types import _make_type_verifier

    _make_type_verifier(schema)(tuple(out[f.name] for f in schema.fields))
