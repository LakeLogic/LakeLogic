"""Fixed-width on Spark records each row's file through `_metadata.file_path` (2026-12-09).

The reader used `input_file_name()`, which Unity Catalog refuses (UC_COMMAND_NOT_SUPPORTED): every
fixed-width bronze failed on Databricks (LakeAir `bronze_schedule_planning_scheduled_flight`,
LakeSignal `bronze_number_porting_number_port`).
"""

import inspect

import pytest

from lakelogic import DataProcessor
from lakelogic.core import processor as processor_module

LAYOUT = [
    {"name": "id", "start": 1, "width": 4},
    {"name": "name", "start": 5, "width": 6},
]


def _contract(path):
    return {
        "version": "1.0",
        "info": {"title": "fw"},
        "source": {"type": "landing", "path": str(path), "format": "fixed_width", "options": {"columns": LAYOUT}},
        "model": {"fields": [{"name": "id", "type": "long", "required": True}, {"name": "name", "type": "string"}]},
    }


def test_the_spark_fixed_width_reader_does_not_call_input_file_name():
    src = inspect.getsource(processor_module.DataProcessor._spark_read_fixed_width)
    code = [line for line in src.splitlines() if not line.strip().startswith("#")]
    assert not any("input_file_name(" in line for line in code)
    assert "_metadata.file_path" in src


def test_spark_fixed_width_rows_carry_their_file(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession()
    if spark is None:
        pytest.skip("no shared Spark session here")
    p = tmp_path / "flights.txt"
    p.write_text("0001Ada   \n0002Bo    \n")
    proc = DataProcessor(engine="spark", contract=_contract(p))
    df = proc._spark_read_fixed_width(spark, [str(p)], {"columns": LAYOUT}, None)
    rows = df.collect()
    assert len(rows) == 2
    assert all(r["_source_file"].endswith("flights.txt") for r in rows)
