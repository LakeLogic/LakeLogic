"""What an incremental load counts as new: one rule, in the column's own type (2026-12-25).

The stories over several loads are in OLC's ``conformance/load_stories.py``; these are the parts
under them.
"""

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import polars as pl
import pytest

from lakelogic.core.incremental import Boundary, IncrementalBoundary, _parse_lookback, as_log_number, date_parts_of
from lakelogic.core.run_log import get_last_run_watermark

NOW = datetime(2026, 12, 25, 12, tzinfo=timezone.utc)


def new(values, after, dtype=None):
    df = pl.DataFrame({"w": pl.Series(values, dtype=dtype)})
    return Boundary(NOW, NOW, "max_target", after=after).new_rows_polars(df, "w")["w"].to_list()


def test_values_are_compared_in_their_own_type():
    assert new([9, 10, 11], 9) == [10, 11]  # as text "10" comes before "9"
    t = datetime(2026, 12, 1, 9, 30)
    assert new([t, t + timedelta(microseconds=1)], t) == [t + timedelta(microseconds=1)]
    assert new([date(2026, 12, 1), date(2026, 12, 2)], date(2026, 12, 1)) == [date(2026, 12, 2)]
    # The run log keeps a number: seconds since 1970, read back to the microsecond.
    aware = datetime(2026, 12, 1, 9, 30, 0, 123457, tzinfo=timezone.utc)
    assert new([aware, aware + timedelta(microseconds=1)], as_log_number(aware)) == [aware + timedelta(microseconds=1)]
    text = ["2026-12-01T09:30:00Z", "2026-12-01T09:30:01Z"]
    assert new(text, as_log_number(text[0])) == text[1:]


def test_a_row_years_ahead_waits_and_local_time_ahead_of_utc_does_not():
    soon, far = NOW + timedelta(hours=13), NOW + timedelta(days=900)
    assert new([NOW, soon, far], NOW) == [soon]


def test_the_spark_condition_says_the_same():
    b = Boundary(NOW, NOW, "max_target", after=datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert b.new_rows_sql("at", "timestamp").startswith("`at` > TIMESTAMP_MICROS(1796083200000000) AND `at` <= ")
    assert b.new_rows_sql("at", "date").startswith("`at` > DATE '2026-12-01' AND ")
    b.after = 9
    assert b.new_rows_sql("n", "bigint") == "`n` > 9"
    b.after = "it's"
    assert b.new_rows_sql("t", "string") == "`t` > 'it\\'s'"


def test_a_manifest_day_is_done_and_a_missing_manifest_reads_everything(tmp_path):
    path = tmp_path / "m.json"
    path.write_text(json.dumps({"processed_partitions": ["2026-12-01", "2026-12-02"]}), encoding="utf-8")
    df = pl.DataFrame({"at": [datetime(2026, 12, 2, 23, 59, 59), datetime(2026, 12, 3)]})
    done = IncrementalBoundary.from_manifest(str(path), to_dt=NOW)
    assert done.new_rows_polars(df, "at").height == 1
    assert (
        IncrementalBoundary.from_manifest(str(tmp_path / "none.json"), to_dt=NOW).new_rows_polars(df, "at").height == 2
    )


@pytest.mark.parametrize("quiet", [{"max_source_mtime": None}, {"max_source_mtime": 999.0, "status": "failed"}])
def test_a_quiet_or_failed_run_does_not_reset_the_json_run_log(tmp_path, quiet):
    import os

    for i, extra in enumerate(({"max_source_mtime": 123.5}, quiet)):
        p = tmp_path / f"run_{i}.json"
        p.write_text(json.dumps({"contract": "c", "stage": "default", **extra}), encoding="utf-8")
        os.utime(p, (1000 + i, 1000 + i))
    contract = SimpleNamespace(metadata={"run_log_dir": str(tmp_path)})
    assert get_last_run_watermark(contract, "c", "default") == 123.5


def test_short_units_and_named_date_parts():
    assert _parse_lookback("3d") == _parse_lookback("3 days") and _parse_lookback("6h") == timedelta(hours=6)
    named = SimpleNamespace(watermark_date_parts={"day": "d", "year": "y", "month": "m"})
    assert date_parts_of(named) == ["y", "m", "d"]
