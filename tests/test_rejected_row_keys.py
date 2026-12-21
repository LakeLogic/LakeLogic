"""A rejected row's key is stored in the quarantine table, so it must not change between Polars versions."""

from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import polars as pl

from lakelogic.core.processor import DataProcessor


def test_rejected_row_keys_are_the_same_on_every_polars_version():
    frame = pl.DataFrame(
        {
            "a": [1, 2],
            "s": ["x", None],
            "f": [1.5, float("nan")],
            "t": [datetime(2024, 1, 1, 2, 3, 4), None],
            "m": [Decimal("1.50"), None],
            "l": [["p"], []],
            "st": [{"k": 1}, {"k": None}],
            "b": [b"\xff", None],
            "_lakelogic_run": [1, 2],
        }
    )
    stub = SimpleNamespace(adapter=SimpleNamespace())
    keyed, batch_key = DataProcessor._with_row_keys(stub, frame)
    assert batch_key
    assert keyed["_lakelogic_batch_key"].to_list() == ["row-7ddf0a913f2f72b2767cc3da", "row-57e40802570de8198d4e7745"]
    again, _ = DataProcessor._with_row_keys(stub, frame.with_columns(_lakelogic_run=pl.lit(9)))
    assert again["_lakelogic_batch_key"].to_list() == keyed["_lakelogic_batch_key"].to_list()
