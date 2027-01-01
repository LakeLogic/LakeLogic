"""Merge and SCD2 against tables already written: large whole numbers stay exact, cleared values clear."""

import time

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core.materialization import _scd2_frames, _to_pandas

BIG = 2**60 + 1  # a float cannot hold it
SCHEMA = {"k": pl.Int64, "v": pl.Utf8, "n": pl.Int64}


def _write(frame, target, strategy, fmt, **extra):
    contract = {
        "version": "1.0",
        "dataset": "d",
        "primary_key": ["k"],
        "lineage": {"enabled": False},
        "materialization": {"strategy": strategy, "format": fmt, "target_path": str(target), **extra},
    }
    proc = DataProcessor(contract=contract, engine="polars")
    result = proc.run(frame)
    proc.materialize(result.good, result.bad)


@pytest.mark.parametrize("fmt,extra", [("delta", {}), ("parquet", {}), ("csv", {}), ("delta", {"partition_by": ["p"]})])
def test_a_value_cleared_in_the_source_is_cleared_in_the_table(tmp_path, fmt, extra):
    target = tmp_path / ("t" if fmt == "delta" else f"t.{fmt}")
    first = pl.DataFrame({"k": [1, 2], "v": ["a", "b"], "n": [5, BIG]}, schema=SCHEMA).with_columns(p=pl.lit("x"))
    _write(first, target, "merge", fmt, **extra)
    second = pl.DataFrame({"k": [1], "v": [None], "n": [None]}, schema=SCHEMA).with_columns(p=pl.lit("x"))
    _write(second, target, "merge", fmt, **extra)
    read = {"csv": pl.read_csv, "parquet": pl.read_parquet, "delta": pl.read_delta}[fmt]
    assert read(str(target)).select("k", "v", "n").sort("k").rows() == [(1, None, None), (2, "b", BIG)]


def test_a_column_that_did_not_arrive_is_left_alone(tmp_path):
    target = tmp_path / "t.parquet"
    _write(pl.DataFrame({"k": [1], "v": ["a"], "n": [5]}, schema=SCHEMA), target, "merge", "parquet")
    _write(pl.DataFrame({"k": [1], "v": ["b"]}), target, "merge", "parquet")
    assert pl.read_parquet(target).select("k", "v", "n").rows() == [(1, "b", 5)]


def test_scd2_leaves_large_numbers_in_untouched_rows_exact(tmp_path):
    target = tmp_path / "t"
    rows = pl.DataFrame({"k": [1, 2, 3], "v": ["a", "b", "c"], "n": [None, BIG, 1]}, schema=SCHEMA)
    cfg = {"scd2": {"change_date_field": "ts"}}
    _write(rows.with_columns(ts=pl.lit("2026-01-01")), target, "scd2", "delta", **cfg)
    keys = dict(pl.read_delta(str(target)).select("k", "_sk").rows())
    changed = pl.DataFrame({"k": [3], "v": ["d"], "n": [2]}, schema=SCHEMA).with_columns(ts=pl.lit("2026-02-01"))
    _write(changed, target, "scd2", "delta", **cfg)
    after = pl.read_delta(str(target))
    assert after.filter(pl.col("k") == 2)["n"].to_list() == [BIG]
    assert dict(after.filter(pl.col("k") < 3).select("k", "_sk").rows()) == {k: keys[k] for k in (1, 2)}


def test_scd2_time_grows_with_the_rows_not_their_square():
    cfg = {"change_date_field": "ts", "track_columns": ["v"]}

    def load(n, v, day):
        return _to_pandas(pl.DataFrame({"k": range(n), "v": [v] * n, "ts": [day] * n}))

    stored = _scd2_frames(load(20_000, "a", "2026-01-01").iloc[:0], load(20_000, "a", "2026-01-01"), ["k"], cfg)
    start = time.perf_counter()
    after = _scd2_frames(stored, load(20_000, "b", "2026-02-01"), ["k"], cfg)
    assert len(after) == 40_000 and int(after["is_current"].sum()) == 20_000
    assert time.perf_counter() - start < 30  # about 0.5 s; row by row it took minutes


@pytest.mark.parametrize(
    "strategy,fmt", [("scd2", "delta"), ("scd2", "parquet"), ("merge", "delta"), ("merge", "parquet")]
)
@pytest.mark.parametrize("made_by", ["hash", "uuid"])
def test_a_stored_surrogate_key_never_changes(tmp_path, strategy, fmt, made_by):
    target = tmp_path / ("t" if fmt == "delta" else "t.parquet")
    cfg = {"surrogate_key": "sk", "surrogate_key_strategy": made_by}
    extra = (
        {"scd2": {**cfg, "change_date_field": "ts", "track_columns": ["v"]}} if strategy == "scd2" else {"scd1": cfg}
    )
    read = pl.read_delta if fmt == "delta" else pl.read_parquet
    keys = []
    for day in ("2026-01-01", "2026-02-01", "2026-03-01"):
        _write(pl.DataFrame({"k": [1], "v": ["a"], "ts": [day]}), target, strategy, fmt, **extra)
        keys.append(read(str(target)).filter(pl.col("k") == 1)["sk"].to_list())
    assert len(keys[0]) == 1 and keys[0] == keys[1] == keys[2]


@pytest.mark.parametrize("stored", ["int64", "int32", "Int64", "Int32"])
@pytest.mark.parametrize("arriving", ["int64", "int32", "Int64", "Int32"])
@pytest.mark.parametrize("deleting", [False, True])
def test_a_key_matches_whichever_whole_number_type_each_side_holds(stored, arriving, deleting):
    """pandas 3 refused to update a table whose key was ``int64`` from rows whose key was ``Int64``."""
    import pandas as pd

    from lakelogic.core.materialization import _merge_frames

    # Past 2**53 a key survives only if it is never turned into a decimal number on the way.
    low = 2**53 if "64" in stored and "64" in arriving else 1
    table = pd.DataFrame({"k": pd.Series([low, low + 1], dtype=stored), "v": ["a", "b"], "gone": [False, False]})
    rows = pd.DataFrame({"k": pd.Series([low + 1, low + 2], dtype=arriving), "v": ["B", "c"], "op": ["U", "U"]})
    if deleting:
        rows["op"] = ["D", "U"]
    merged = _merge_frames(
        table, rows, ["k"], soft_delete_col="gone", soft_delete_val=True, cdc_op_field="op", cdc_delete_values=["D"]
    )
    got = {int(k): (v, bool(g)) for k, v, g in zip(merged["k"], merged["v"], merged["gone"])}
    assert got == {low: ("a", False), low + 1: ("B", deleting), low + 2: ("c", False)}
