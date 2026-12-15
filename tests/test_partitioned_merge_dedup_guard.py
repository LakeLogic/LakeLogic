"""merge_dedup_guard holds for a partitioned merge and for a first write.

LakeConform (2026-12-10): silver_beta_trip (merge, partition_by trip_date) kept duplicate
primary keys when a batch repeated a key. The partition-aware path applied the guard only
inside each partition's merge and only once the table existed, so a first write, or a key
repeated across two partitions, kept every copy. The unpartitioned first write had the same gap.
"""

from __future__ import annotations

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("deltalake")


def _contract(target: str, partitioned: bool) -> dict:
    mat = {"strategy": "merge", "format": "delta", "target_path": target, "merge_dedup_guard": True}
    if partitioned:
        mat["partition_by"] = ["trip_date"]
    return {
        "version": "1.0.0",
        "dataset": "trip",
        "info": {"title": "Trip", "target_layer": "silver"},
        "primary_key": ["trip_id"],
        "model": {
            "fields": [
                {"name": "trip_id", "type": "string"},
                {"name": "fare", "type": "double"},
                {"name": "trip_date", "type": "date"},
            ]
        },
        "materialization": mat,
    }


def _load(tmp_path, engine, partitioned, name, rows):
    from lakelogic import DataProcessor

    (tmp_path / name).write_text("trip_id,fare,trip_date\n" + rows, encoding="utf-8")
    proc = DataProcessor(_contract(str(tmp_path / "trips"), partitioned), engine=engine)
    result = proc.run_source(str(tmp_path / name))
    proc.materialize(result.good, result.bad)
    return pl.read_delta(str(tmp_path / "trips")).sort("trip_id").select("trip_id", "fare").rows()


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
@pytest.mark.parametrize("partitioned", [True, False])
def test_repeated_keys_are_dropped_on_first_and_later_writes(tmp_path, engine, partitioned):
    first = _load(tmp_path, engine, partitioned, "a.csv", "T1,1,2026-12-01\nT1,2,2026-12-01\nT2,3,2026-12-01\n")
    assert first == [("T1", 2.0), ("T2", 3.0)]
    # T2 repeated, and T3 repeated across two partitions.
    second = _load(
        tmp_path,
        engine,
        partitioned,
        "b.csv",
        "T2,4,2026-12-01\nT2,5,2026-12-01\nT3,6,2026-12-01\nT3,7,2026-12-02\n",
    )
    assert second == [("T1", 2.0), ("T2", 5.0), ("T3", 7.0)]
