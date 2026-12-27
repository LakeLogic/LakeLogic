"""A JSON column is typed from the whole file, not its first 100 rows (2026-12-27).

A value that first appeared later failed the load, a column that first appeared later was dropped
without a word, and a later 1.5 in a column of whole numbers could be read as 1.
"""

import json

import pytest

from lakelogic import DataProcessor
from lakelogic.core.file_schema import probe_schema_bytes

LATE = 300  # past any 100 row sample


def _rows():
    rows = [{"id": i, "note": None, "amount": 1} for i in range(LATE)]
    return rows + [{"id": LATE, "note": "late", "amount": 1.5, "coupon": "SAVE10"}]


def _write(folder, shape):
    rows = _rows()
    path = folder / ("orders.json" if shape == "array" else "orders.jsonl")
    path.write_text(json.dumps(rows) if shape == "array" else "\n".join(map(json.dumps, rows)), encoding="utf-8")
    return path


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
@pytest.mark.parametrize("shape", ["array", "lines"])
def test_a_value_after_the_first_rows_is_read_as_sent(tmp_path, engine, shape):
    fields = [("id", "integer"), ("note", "string"), ("amount", "double"), ("coupon", "string")]
    contract = {
        "version": "1.0",
        "info": {"title": "Orders", "version": "1.0.0"},
        "dataset": "orders",
        "model": {"fields": [{"name": n, "type": t} for n, t in fields]},
    }
    result = DataProcessor(contract=contract, engine=engine).run_source(str(_write(tmp_path, shape)))
    good = result.good.to_dicts() if hasattr(result.good, "to_dicts") else result.good.df().to_dict("records")
    assert len(good) == LATE + 1
    last = next(r for r in good if r["id"] == LATE)
    assert (last["note"], last["amount"], last["coupon"]) == ("late", 1.5, "SAVE10")


def test_a_file_probe_lists_a_column_that_starts_late(tmp_path):
    data = _write(tmp_path, "lines").read_bytes()
    assert "coupon" in str(probe_schema_bytes(data, file_name="orders.jsonl"))
