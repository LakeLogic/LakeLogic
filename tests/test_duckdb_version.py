"""DuckDB 1 and DuckDB 2 read results, lambdas and lists differently; Core gives one answer on both."""

import duckdb
import pytest

from lakelogic.engines.duckdb_sql import duckdb_candidates
from lakelogic.engines.duckdb_version import each, first_row, open_file, up_to


def test_the_connection_is_free_after_a_first_row_or_a_part_of_a_result():
    con = duckdb.connect()
    assert first_row(con.execute("SELECT * FROM range(3)")) == (0,)
    assert first_row(con.execute("SELECT 1 WHERE false")) is None
    assert first_row(con.sql("SELECT 7")) == (7,)
    assert up_to(con.execute("SELECT * FROM range(100000)"), 2) == [(0,), (1,)]
    con.execute("CREATE TABLE t AS SELECT 1 AS a")  # DuckDB 2 refuses this while a result is unread


def test_a_lambda_runs():
    assert duckdb.sql(f"SELECT list_transform([1, 2], {each('x', 'x + 1')})").fetchall() == [([2, 3],)]


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT CONCAT_WS(',', MAX(v)) FROM (SELECT ['a', 'b'] AS v)", "a,b"),
        ("SELECT CONCAT_WS('-', v) FROM (SELECT ['a', NULL, 'b'] AS v)", "a-b"),
        ("SELECT CONCAT_WS(',', v) FROM (SELECT [1, 2] AS v)", "1,2"),
        ("SELECT CONCAT_WS(',', v) FROM (SELECT 'plain, text' AS v)", "plain, text"),
        ("SELECT CONCAT_WS(',', v) FROM (SELECT CAST(NULL AS VARCHAR) AS v)", ""),
        ("SELECT CONCAT_WS('|', v, w) FROM (SELECT 'a' AS v, 'b' AS w)", "a|b"),
    ],
)
def test_concat_ws_joins_a_list_as_spark_does(sql, expected):
    assert duckdb.sql(duckdb_candidates(sql)[0]).fetchall() == [(expected,)]


def test_a_new_file_can_be_read_by_every_duckdb(tmp_path):
    path = tmp_path / "runs.duckdb"
    with open_file(path) as con:
        con.execute("CREATE TABLE t AS SELECT 1 AS a")
        tags = con.execute("SELECT tags FROM duckdb_databases() WHERE path IS NOT NULL").fetchall()
    assert tags[0][0]["storage_version"].startswith("v1.0.0")
    with open_file(path) as one, open_file(path) as two:  # no "different configuration" error
        assert one.execute("SELECT a FROM t").fetchall() == two.execute("SELECT a FROM t").fetchall()


def test_open_file_takes_a_database_in_memory():
    assert open_file(":memory:").execute("SELECT 1").fetchall() == [(1,)]
