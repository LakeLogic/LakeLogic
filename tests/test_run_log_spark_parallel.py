"""Tables that finish together each keep their run log row (AWS Glue, 2026-12-12).

53 of ~137 rows were dropped: every contract merges one row into ONE table, the merges collided
and the losers only logged a warning."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("pyspark")

from types import SimpleNamespace  # noqa: E402

from lakelogic.core import run_log  # noqa: E402

ICEBERG = (
    "org.apache.iceberg.exceptions.ValidationException: Found conflicting files that can contain records matching true"
)


class FakeSpark:
    """Tracks merges into one table; ``conflicts`` of them fail the way Iceberg does."""

    def __init__(self, conflicts=0, error=ICEBERG, exists=True):
        self.conflicts, self.error, self.exists = conflicts, error, exists
        self.merged, self.active, self.overlapped, self.modes = 0, 0, False, []
        self._guard = threading.Lock()
        self.catalog = SimpleNamespace(
            tableExists=lambda t: self.exists, dropTempView=lambda v: None, refreshTable=lambda t: None
        )

    def table(self, name):
        return SimpleNamespace(columns=[])

    def createDataFrame(self, rows, schema=None):
        spark = self

        class Writer:
            def mode(self, m):
                spark.modes.append(m)
                return self

            def format(self, f):
                return self

            def saveAsTable(self, t):
                spark.exists = True
                raise RuntimeError("[TABLE_OR_VIEW_ALREADY_EXISTS] another job created it")

        return SimpleNamespace(createOrReplaceTempView=lambda v: None, write=Writer())

    def sql(self, text):
        if "MERGE INTO" not in text:
            return
        with self._guard:
            self.active += 1
            self.overlapped |= self.active > 1
        time.sleep(0.01)
        with self._guard:
            self.active -= 1
            if self.conflicts:
                self.conflicts -= 1
                raise RuntimeError(self.error)
            self.merged += 1


def _write(monkeypatch, spark):
    from pyspark.sql import SparkSession

    monkeypatch.setattr(SparkSession, "builder", SimpleNamespace(getOrCreate=lambda: spark))
    monkeypatch.setattr(run_log, "_wait_after_conflict", lambda attempt: None)
    contract = SimpleNamespace(
        metadata={"run_log_table": "cat.db.log", "run_log_backend": "spark", "run_log_table_format": "iceberg"}
    )
    return run_log._write_run_log_table({"run_id": "r"}, contract, "spark")


def test_parallel_writes_take_turns_and_all_land(monkeypatch):
    spark = FakeSpark()
    with ThreadPoolExecutor(8) as pool:
        assert all(pool.map(lambda _: _write(monkeypatch, spark), range(8)))
    assert spark.merged == 8 and not spark.overlapped


def test_a_lost_race_with_another_job_is_retried(monkeypatch):
    spark = FakeSpark(conflicts=3)
    assert _write(monkeypatch, spark) == "cat.db.log"
    assert spark.merged == 1


def test_a_real_failure_is_not_retried(monkeypatch):
    spark = FakeSpark(conflicts=3, error="Access denied")
    assert _write(monkeypatch, spark) is None
    assert spark.conflicts == 2


def test_the_first_write_never_replaces_a_table_another_job_just_made(monkeypatch):
    spark = FakeSpark(exists=False)
    assert _write(monkeypatch, spark) == "cat.db.log"
    assert spark.modes == ["errorifexists"] and spark.merged == 1
