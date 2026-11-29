"""Spark's to_timestamp returns NULL on a mismatch; the DuckDB/Polars translation must too."""

import polars as pl

from lakelogic.engines.base import _spark_lenient_parsing


def test_strptime_becomes_try_and_tz_is_dropped():
    out = _spark_lenient_parsing("COALESCE(STRPTIME(cover_start, '%-d %B %Y'), TRY_CAST(cover_start AS TIMESTAMPTZ))")
    assert out == "COALESCE(TRY_STRPTIME(cover_start, '%-d %B %Y'), TRY_CAST(cover_start AS TIMESTAMP))"


def test_already_try_is_left_alone():
    assert _spark_lenient_parsing("TRY_STRPTIME(x, '%Y')") == "TRY_STRPTIME(x, '%Y')"


def test_off_format_rows_become_null_not_an_error():
    import duckdb

    df = pl.DataFrame({"cover_start": ["3 March 2026", "2026-03-03 00:00:00", "garbage", None]})
    sql = _spark_lenient_parsing("COALESCE(STRPTIME(cover_start, '%-d %B %Y'), TRY_CAST(cover_start AS TIMESTAMPTZ))")
    rows = [r[0] for r in duckdb.sql(f"select {sql} from df").fetchall()]
    assert rows[0] is not None and rows[1] is not None
    assert rows[2] is None and rows[3] is None
