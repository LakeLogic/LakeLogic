"""SCD2 written inside Snowflake (``SnowflakeAdapter.write_in_place(strategy="scd2")``).

LakeConform on Snowflake (2026-12-10): gold_dim_customer held 10 rows, not 11, after the
second load. The Snowflake runtime wrote every scd2 table with write_pandas(overwrite=True),
so the dimension was rebuilt from the latest batch and C003 never got its second version.

The semantic tests run the emitted Snowflake SQL on DuckDB (transpiled by sqlglot), so they
check what the statements DO, not only their text.
"""

from __future__ import annotations

import pytest

from lakelogic.core.models import DataContract

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

NOW = "2026-12-02 06:00:00"
CFG = {
    "surrogate_key": "customer_sk",
    "effective_from_field": "effective_from",
    "effective_to_field": "effective_to",
    "current_flag_field": "is_current",
    "version_column": "version_number",
    "track_columns": ["credit_limit", "is_active"],
    "default_effective_from": NOW,
}
COLS = [("CUSTOMER_ID", "VARCHAR"), ("CREDIT_LIMIT", "DOUBLE"), ("IS_ACTIVE", "BOOLEAN")]


class _DuckCursor:
    def __init__(self, con, log):
        self.con, self.log = con, log
        self.description = None
        self.rowcount = 0

    def execute(self, sql, *a, **kw):
        self.log.append(sql)
        duck = sqlglot.transpile(sql, read="snowflake", write="duckdb")[0]
        res = self.con.execute(duck)
        self.description = res.description
        try:
            rows = res.fetchall()
        except Exception:  # noqa: BLE001
            rows = []
        self.rowcount = rows[0][0] if rows and duck.lstrip().upper().startswith(("INSERT", "UPDATE")) else 0
        return self

    def fetchone(self):
        return None

    def close(self):
        pass


class _DuckConn:
    def __init__(self):
        self.con = duckdb.connect()
        self.sql: list[str] = []

    def cursor(self):
        return _DuckCursor(self.con, self.sql)


def _adapter():
    from lakelogic.engines.snowflake import SnowflakeAdapter

    return SnowflakeAdapter(
        DataContract(
            version="1.0.0",
            dataset="dim_customer",
            primary_key=["customer_id"],
            model={"fields": [{"name": "customer_id", "type": "string"}]},
        )
    )


def _load(conn, rows, now=NOW, **cfg):
    conn.con.execute("CREATE OR REPLACE TABLE SRC (CUSTOMER_ID VARCHAR, CREDIT_LIMIT DOUBLE, IS_ACTIVE BOOLEAN)")
    conn.con.executemany("INSERT INTO SRC VALUES (?, ?, ?)", rows)
    return _adapter().write_in_place(
        conn,
        "SELECT * FROM SRC",
        "DIM",
        "scd2",
        merge_keys=["customer_id"],
        columns=COLS,
        scd2={**CFG, "default_effective_from": now, **cfg},
    )


def _dim(conn):
    return conn.con.execute(
        "SELECT CUSTOMER_ID, CREDIT_LIMIT, IS_CURRENT, VERSION_NUMBER, CAST(EFFECTIVE_FROM AS VARCHAR), "
        "CAST(EFFECTIVE_TO AS VARCHAR), CUSTOMER_SK FROM DIM ORDER BY CUSTOMER_ID, VERSION_NUMBER"
    ).fetchall()


def test_second_load_closes_the_changed_row_and_inserts_version_two():
    conn = _DuckConn()
    assert _load(conn, [("C003", 500.0, False), ("C004", 100.0, True)], now="2026-12-01 06:00:00") == 2
    assert _load(conn, [("C003", 800.0, True), ("C004", 100.0, True), ("C011", 400.0, True)]) == 2

    rows = _dim(conn)
    assert len(rows) == 4
    c003 = [r for r in rows if r[0] == "C003"]
    assert [(r[1], r[2], r[3]) for r in c003] == [(500.0, False, 1), (800.0, True, 2)]
    assert c003[0][4].startswith("1900-01-01") and c003[0][5].startswith("2026-12-02 06:00:00")
    assert c003[1][4].startswith("2026-12-02 06:00:00") and c003[1][5].startswith("9999-12-31")
    assert c003[0][6] != c003[1][6]  # one surrogate key per version
    c004 = [r for r in rows if r[0] == "C004"]
    assert [(r[2], r[3]) for r in c004] == [(True, 1)]  # re-sent unchanged: no new version
    assert [(r[2], r[3]) for r in rows if r[0] == "C011"] == [(True, 1)]


def test_a_null_start_default_starts_a_new_key_on_its_change_date():
    conn = _DuckConn()
    _load(conn, [("C003", 500.0, False)], start_date_default=None)
    assert _dim(conn)[0][4].startswith(NOW)


def test_rerunning_the_same_batch_writes_nothing():
    conn = _DuckConn()
    _load(conn, [("C003", 500.0, False)])
    assert _load(conn, [("C003", 500.0, False)]) == 0
    assert len(_dim(conn)) == 1


def test_control_columns_arriving_as_nulls_are_owned_by_the_writer():
    """Schema alignment adds effective_from/... as NULL columns on the source frame."""
    conn = _DuckConn()
    conn.con.execute(
        "CREATE TABLE SRC2 AS SELECT 'C1' AS CUSTOMER_ID, 1.0::DOUBLE AS CREDIT_LIMIT, TRUE AS IS_ACTIVE, "
        "NULL::TIMESTAMP AS EFFECTIVE_FROM, NULL::BOOLEAN AS IS_CURRENT"
    )
    _adapter().write_in_place(
        conn,
        "SELECT * FROM SRC2",
        "DIM",
        "scd2",
        merge_keys=["customer_id"],
        columns=COLS + [("EFFECTIVE_FROM", "TIMESTAMP_NTZ"), ("IS_CURRENT", "BOOLEAN")],
        scd2=CFG,
    )
    (row,) = _dim(conn)
    assert row[2] is True and row[3] == 1 and row[4].startswith("1900-01-01")


def test_scd2_statements_close_then_insert():
    """SQL-level shape: an UPDATE that closes only changed current rows, then one INSERT."""
    conn = _DuckConn()
    _load(conn, [("C1", 1.0, True)])
    update = next(s for s in conn.sql if s.startswith("UPDATE"))
    assert 'SET "EFFECTIVE_TO" = ' in update and '"IS_CURRENT" = FALSE' in update
    assert 't."IS_CURRENT" = TRUE' in update
    assert 't."CREDIT_LIMIT" IS DISTINCT FROM s."CREDIT_LIMIT"' in update
    assert sum(1 for s in conn.sql if s.startswith("INSERT INTO DIM")) == 1


def test_materialize_native_still_refuses_scd2_without_its_config():
    """The processor's native path has no scd2 block to pass; it must keep refusing."""
    from lakelogic.engines.snowflake import SnowflakeAdapter

    assert "scd2" not in SnowflakeAdapter._NATIVE_WRITE_STRATEGIES
