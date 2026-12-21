"""Spark's UNIX_TIMESTAMP on the local engines (DuckDB SQL, used by polars and duckdb).

sqlglot writes `UNIX_TIMESTAMP(ts)` as `EPOCH(STRPTIME(ts, '%Y-%m-%d %H:%M:%S'))`; DuckDB refuses
STRPTIME of a TIMESTAMP (binder error `strptime(TIMESTAMP, STRING_LITERAL)`), which failed LakeFreight
gold_fact_stop and gold_fact_parcel_scan in the Studio rehearsal (2026-12-10).
"""

from __future__ import annotations

from datetime import datetime

import duckdb
import polars as pl

from lakelogic.engines.duckdb_sql import spark_to_duckdb


def _con():
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(
        "CREATE TABLE s AS SELECT TIMESTAMP '2026-01-01 10:30:00' AS actual_arrival_ts, "
        "TIMESTAMP '2026-01-01 10:00:00' AS planned_arrival_ts, '20260101' AS d, "
        "'2026-01-01 00:00:01' AS txt, DATE '2026-01-02' AS dt"
    )
    return con


def test_timestamp_argument_is_its_epoch_not_strptime():
    sql = spark_to_duckdb(
        "SELECT (UNIX_TIMESTAMP(s.actual_arrival_ts) - UNIX_TIMESTAMP(s.planned_arrival_ts)) / 60.0 AS m FROM s"
    )
    assert "STRPTIME" not in sql.upper()
    assert _con().sql(sql).fetchall() == [(30.0,)]


def test_string_with_a_pattern_keeps_strptime():
    sql = spark_to_duckdb("SELECT UNIX_TIMESTAMP(d, 'yyyyMMdd') AS u FROM s")
    assert "STRPTIME(d, '%Y%m%d')" in sql
    assert _con().sql(sql).fetchall() == [(1767225600.0,)]


def test_default_layout_string_and_date_arguments():
    sql = spark_to_duckdb("SELECT UNIX_TIMESTAMP(txt) AS a, UNIX_TIMESTAMP(dt) AS b FROM s")
    assert _con().sql(sql).fetchall() == [(1767225601, 1767312000)]


def test_no_argument_is_now():
    sql = spark_to_duckdb("SELECT UNIX_TIMESTAMP() AS n")
    assert _con().sql(sql).fetchall()[0][0] > 1_700_000_000


def test_lag_of_a_timestamp_like_parcel_scan():
    sql = spark_to_duckdb(
        "SELECT UNIX_TIMESTAMP(event_ts) - UNIX_TIMESTAMP(LAG(event_ts) OVER (ORDER BY event_ts)) AS gap FROM e"
    )
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(
        "CREATE TABLE e AS SELECT * FROM (VALUES (TIMESTAMP '2026-01-01 00:00:00'), (TIMESTAMP '2026-01-01 00:01:00')) v(event_ts)"
    )
    assert con.sql(sql).fetchall() == [(None,), (60,)]


def test_polars_engine_sql_transform_with_timestamp_columns():
    from lakelogic import DataProcessor

    contract = {
        "version": "1.0",
        "info": {"title": "stop"},
        "model": {"fields": [{"name": "m", "type": "double"}]},
        "transformations": [
            {
                "phase": "post",
                "sql": "SELECT (UNIX_TIMESTAMP(s.actual_arrival_ts) - UNIX_TIMESTAMP(s.planned_arrival_ts)) / 60.0 "
                "AS m FROM source s",
            }
        ],
    }
    df = pl.DataFrame(
        {
            "actual_arrival_ts": [datetime(2026, 1, 1, 10, 30)],
            "planned_arrival_ts": [datetime(2026, 1, 1, 10, 0)],
        }
    )
    for engine in ("polars", "duckdb"):
        res = DataProcessor(contract, engine=engine).run(df)
        good = getattr(res, "good", res)
        assert good["m"].to_list() == [30.0], engine


def test_date_trunc_of_a_string_is_cast_to_timestamp_on_duckdb():
    """LakeConform silver_alpha_reading: DuckDB refused DATE_TRUNC on a VARCHAR."""
    import duckdb

    from lakelogic.engines.duckdb_sql import spark_to_duckdb

    sql = spark_to_duckdb("SELECT DATE_TRUNC('HOUR', ts) AS h FROM t")
    assert "CAST(ts AS TIMESTAMP)" in sql
    duckdb.sql("CREATE OR REPLACE TABLE t AS SELECT '2026-12-10 13:45:00' AS ts")
    assert str(duckdb.sql(sql).fetchall()[0][0]) == "2026-12-10 13:00:00"
