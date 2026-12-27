"""A column that is empty on the first load gets the contract's type, not text.

A soft-delete time is empty until something is deleted. The first load wrote it as text, and the
second stopped with SchemaChangeNeedsMigration, because the table no longer matched its contract
(LakeCover's lookup tables, 2026-12-26). Every case loads twice and reads the table back.
"""

import polars as pl
import pytest
from deltalake import DeltaTable

from lakelogic.core.materialization import materialize_dataframe
from lakelogic.core.models import DataContract
from lakelogic.core.schema_alignment import delta_table_types

FIELDS = [
    ("code", "string"),
    ("region", "string"),
    ("seen_on", "date"),
    ("deleted_at", "timestamp"),
    ("amount", "decimal(18,2)"),
    ("active", "boolean"),
    ("note", "string"),
]
EXPECTED = {"seen_on": "date", "amount": "decimal(18,2)", "active": "boolean", "note": "string"}


def _contract(materialization, server=None):
    return DataContract(
        **{
            "version": "1.0",
            "info": {"title": "lookup"},
            "primary_key": ["code"],
            "model": {"fields": [{"name": n, "type": t} for n, t in FIELDS]},
            "materialization": {"format": "delta", **materialization},
            **({"server": server} if server else {}),
        }
    )


def _rows(*codes, **filled):
    empty = {n: None for n, _ in FIELDS}
    return pl.DataFrame([{**empty, "code": c, "region": "north", **filled} for c in codes])


@pytest.mark.parametrize(
    "materialization",
    [
        {"strategy": "append"},
        {"strategy": "overwrite"},
        {"strategy": "merge"},
        {"strategy": "merge", "partition_by": ["region"]},
        {"strategy": "merge", "scd1": {"surrogate_key": "sk"}},
        {
            "strategy": "merge",
            "soft_delete_column": "active",
            "soft_delete_time_column": "deleted_at",
            "deletion": {"strategy": "snapshot_reconcile", "max_delete_ratio": 0.9},
        },
        {"strategy": "scd2", "scd2": {"track_columns": ["region"]}},
    ],
    ids=["append", "overwrite", "merge", "partitioned", "scd1", "soft_delete", "scd2"],
)
def test_the_second_load_runs_and_can_fill_the_column(tmp_path, materialization):
    from datetime import datetime

    path, contract = (tmp_path / "lookup").as_posix(), _contract(materialization)
    materialize_dataframe(_rows("a", "b"), contract, target_path=path, output_format="delta", engine_name="polars")
    types = delta_table_types(DeltaTable(path))
    assert types["deleted_at"].startswith("timestamp")
    assert {k: types[k] for k in EXPECTED} == EXPECTED

    when = datetime(2026, 12, 26, 9, 30)
    materialize_dataframe(
        _rows("a", "c", deleted_at=when, region="south" if "scd2" in str(materialization) else "north"),
        contract,
        target_path=path,
        output_format="delta",
        engine_name="polars",
    )
    assert delta_table_types(DeltaTable(path))["deleted_at"] == types["deleted_at"]
    stored = DeltaTable(path).to_pandas()
    assert (stored.loc[stored["code"] == "c", "deleted_at"].astype(str).str[:16] == "2026-12-26 09:30").all()


def test_a_table_that_lands_as_text_stays_text(tmp_path):
    path = (tmp_path / "bronze").as_posix()
    contract = _contract({"strategy": "append"}, server={"type": "local", "path": path, "cast_to_string": True})
    materialize_dataframe(_rows("a"), contract, target_path=path, output_format="delta", engine_name="polars")
    assert delta_table_types(DeltaTable(path))["deleted_at"] == "string"
    materialize_dataframe(
        _rows("b", deleted_at="2026-12-26"), contract, target_path=path, output_format="delta", engine_name="polars"
    )
    assert DeltaTable(path).to_pandas().shape[0] == 2
