"""The columns a merge writes for soft deletes are never in the source, so their absence is not drift.

Reported as missing they marked every clean load of such a table as a problem (LakeBank, 2026-12-27).
The merge must still leave the stored flags alone when the batch does not carry them.
"""

import polars as pl
import pytest

from lakelogic.core.models import DataContract
from lakelogic.core.processor import DataProcessor


def _processor(target, fmt="parquet", source=None):
    return DataProcessor(
        contract=DataContract.model_validate(
            {
                "version": "1.0.0",
                "info": {"title": "pending", "table_name": "pending"},
                "dataset": "pending",
                **({"source": source} if source else {}),
                "primary_key": ["id"],
                "model": {
                    "fields": [
                        {"name": "id", "type": "string"},
                        {"name": "status", "type": "string"},
                        {"name": "is_deleted", "type": "boolean"},
                        {"name": "deleted_at", "type": "timestamp"},
                    ]
                },
                "materialization": {
                    "strategy": "merge",
                    "format": fmt,
                    "target_path": str(target),
                    "soft_delete_column": "is_deleted",
                    "soft_delete_time_column": "deleted_at",
                    "deletion": {"strategy": "snapshot_reconcile", "max_delete_ratio": 0.9},
                },
            }
        ),
        engine="polars",
    )


def test_soft_delete_columns_are_not_reported_missing_but_a_real_gap_is(tmp_path):
    proc = _processor(tmp_path / "t")
    proc.run(pl.DataFrame({"id": ["1"], "status": ["open"]}))
    assert proc.adapter.schema_drift["missing_fields"] == []
    assert proc._soft_delete_absent == ["deleted_at", "is_deleted"]
    proc.run(pl.DataFrame({"id": ["1"]}))
    assert proc.adapter.schema_drift["missing_fields"] == ["status"]


def test_a_source_that_carries_the_flag_is_not_ignored(tmp_path):
    proc = _processor(tmp_path / "t")
    proc.run(pl.DataFrame({"id": ["1"], "status": ["open"], "is_deleted": [True]}))
    assert proc._soft_delete_absent == ["deleted_at"]


@pytest.mark.parametrize(
    "source", [None, {"type": "landing", "path": "unused", "format": "csv"}], ids=["no source", "source"]
)
def test_a_later_load_keeps_the_stored_flags(tmp_path, source):
    pytest.importorskip("deltalake")
    target = tmp_path / "pending"

    def load(rows):
        proc = _processor(target, fmt="delta", source=source)
        result = proc.run(pl.DataFrame(rows, schema=["id", "status"], orient="row"))
        proc.materialize(result.good, result.bad)
        return {r["id"]: r for r in pl.read_delta(str(target)).iter_rows(named=True)}

    load([("1", "open"), ("2", "open")])
    gone = load([("1", "open")])
    assert gone["2"]["is_deleted"] is True and gone["2"]["deleted_at"] is not None
    again = load([("1", "closed")])
    assert again["1"]["status"] == "closed" and not again["1"]["is_deleted"]
    assert again["2"]["is_deleted"] is True and again["2"]["deleted_at"] == gone["2"]["deleted_at"]


@pytest.mark.parametrize("declared", [True, False])
def test_spark_creates_the_delete_columns_with_the_contracts_types(tmp_path, declared):
    """Always text before, so the second load refused the table it had just made (Fabric, 2026-12-27)."""
    from pyspark.sql import SparkSession

    from lakelogic.core.materialization import _seed_soft_delete_columns_spark

    spark = SparkSession.builder.getOrCreate()
    contract = _processor(tmp_path / "t").contract if declared else None
    frame = spark.createDataFrame([("1", "I"), ("2", "D")], "id string, op string")
    args = (frame, "is_deleted", "deleted_at", None, "op", ["D"], True, None, contract)
    out = _seed_soft_delete_columns_spark(*args)
    assert dict(out.dtypes)["deleted_at"] == ("timestamp" if declared else "string")
    rows = {r["id"]: r for r in out.collect()}
    assert rows["2"]["is_deleted"] and rows["2"]["deleted_at"] is not None
    assert not rows["1"]["is_deleted"] and rows["1"]["deleted_at"] is None
