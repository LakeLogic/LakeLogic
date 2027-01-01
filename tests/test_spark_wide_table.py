"""A wide table is checked on Spark in reasonable time, and every failure is still counted.

Counting the errors used ``explode``. Spark then added its own filters on the error arrays and planned
them again and again: 10 columns took seconds, 15 most of a minute, and 20 never finished.
"""

from __future__ import annotations

import os
import threading

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RUN_SPARK_TESTS") != "1", reason="needs a real Spark session")

COLUMNS = 40


def test_a_wide_table_finishes_and_counts_every_failure(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from lakelogic import DataProcessor

    spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    # Row 1 is clean, row 2 has one value that is not a number, row 3 has none that are, row 4 is empty.
    names = [f"c{i}" for i in range(COLUMNS)]
    rows = [
        [f"'{i}'" for i in range(COLUMNS)],
        ["'x'"] + [f"'{i}'" for i in range(1, COLUMNS)],
        ["'x'"] * COLUMNS,
        ["CAST(NULL AS string)"] * COLUMNS,
    ]
    spark.sql(
        " UNION ALL ".join("SELECT " + ", ".join(f"{v} AS {n}" for v, n in zip(row, names)) for row in rows)
    ).write.parquet(str(tmp_path / "wide"))  # read back, so Spark cannot work the answers out while planning
    frame = spark.read.parquet(str(tmp_path / "wide"))
    contract = {
        "version": "1.0.0",
        "info": {"title": "wide", "table_name": "wide"},
        "model": {"fields": [{"name": n, "type": "integer"} for n in names]},
    }
    out: dict = {}

    def run() -> None:
        try:
            processor = DataProcessor(contract, engine="spark")
            result = processor.run(frame)
            out["good"] = sorted(r["c1"] is None for r in result.good.select("c1").collect())
            out["errors"] = {tuple(sorted(r[0])) for r in result.bad.select("_lakelogic_errors").collect()}
            out["counted"] = processor._extract_row_rule_failures(result.bad)
        except BaseException as exc:  # handed to the test thread
            out["raised"] = exc

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(240)
    if worker.is_alive():
        spark.sparkContext.cancelAllJobs()
        pytest.fail(f"checking {COLUMNS} columns did not finish")
    if "raised" in out:
        raise out["raised"]
    assert out["good"] == [False, True]  # the clean row and the empty one
    message = "Type Mismatch: {} cannot be cast to integer".format
    assert out["errors"] == {(message("c0"),), tuple(sorted(message(n) for n in names))}
    counted = {f["message"]: (f["count"], f["category"]) for f in out["counted"]}
    assert counted == {message(n): (2 if n == "c0" else 1, "schema") for n in names}
