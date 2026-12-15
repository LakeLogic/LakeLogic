"""PostgreSQL as a source (``lakelogic/core/database_sql.py``).

The last tests need the lab (LakeLogic_SaaS/scripts/database_lab) and skip without it."""

from __future__ import annotations

import os
import socket

import pytest

from lakelogic.core.database_sql import PostgresExecutor, connect_postgres, explain_connection_error
from lakelogic.core.profile import build_profile_sql
from lakelogic.core.profile_assess import assess_table
from lakelogic.core.rule_check import check_contract


class Cursor:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None):
        self.conn.sent.append(sql)
        names, self.found = self.conn.answer(sql, params)
        self.description = [(n,) for n in names]

    def fetchall(self):
        return self.found

    def fetchmany(self, n):
        return self.found[:n]

    def close(self):
        pass


class Connection:
    def __init__(self, columns=()):
        self.sent, self.columns = [], list(columns)

    def answer(self, sql, params):
        return (["name", "type"], self.columns) if "pg_attribute" in sql else (["n"], [(1,)])

    def cursor(self):
        return Cursor(self)


def said(sql, columns=()):
    return PostgresExecutor(Connection(columns)).translate(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE a.t",
        "SELECT 1; DELETE FROM a.t",
        "WITH x AS (DELETE FROM a.t RETURNING *) SELECT * FROM x",
        "SELECT * INTO a.copy FROM a.t",
        "UPDATE a.t SET x = 1",
        "",
    ],
)
def test_only_one_select_is_ever_sent(sql):
    conn = Connection()
    with pytest.raises(ValueError):
        PostgresExecutor(conn).query(sql)
    assert conn.sent == []


def test_a_rule_means_the_same_in_postgres():
    assert "COUNT(*) FILTER(WHERE a < b)" in said("SELECT COUNT(*) FILTER (WHERE a < b) FROM h.t")
    assert "CAST(b AS DATE) - CAST(a AS DATE)" in said("SELECT DATE_DIFF('day', a, b) FROM h.t")
    number = said("SELECT TRY_CAST(rent AS DOUBLE) FROM h.t")
    assert number.startswith("SELECT CASE WHEN CAST(rent AS TEXT) ~") and "TRY_CAST" not in number


def test_a_name_with_capitals_is_found_however_the_rule_spells_it():
    sql = said("SELECT COUNT(*) FROM h.t WHERE customerid > 0 AND plain = 1", [("CustomerId", "int"), ("plain", "int")])
    assert 'WHERE "CustomerId" > 0 AND plain = 1' in sql


def test_a_type_with_no_lowest_value_is_not_asked_for_one():
    sql = build_profile_sql(
        "h.t", [("id", "uuid"), ("place", "point"), ("flags", "bit(3)"), ("n", "integer")], "postgres"
    ).sql
    assert "MIN" in sql and 'MIN("id")' not in sql and '"place") AS c1_nd' not in sql and 'MIN("flags")' not in sql


def test_a_connection_error_is_in_words_and_holds_no_secret():
    for text, words in {
        'FATAL: password authentication failed for user "x"': "user name or password",
        'FATAL: database "hr" does not exist': "no database with that name",
        "server does not support SSL, but SSL was required": "does not offer encryption",
        "connection timed out": "firewall",
    }.items():
        assert words in explain_connection_error(Exception(text))
    assert "s3cret-pw" not in explain_connection_error(Exception("odd: s3cret-pw"), ("s3cret-pw",))


def test_types_are_named_as_a_contract_names_them():
    long = [
        "character varying(20)",
        "numeric(10,2)",
        "timestamp without time zone",
        "double precision",
        "text[]",
        "uuid",
    ]
    executor = PostgresExecutor(Connection([(f"c{i}", t) for i, t in enumerate(long)]))
    assert [t for _, t in executor.columns("h.t")] == [
        "varchar(20)",
        "decimal(10,2)",
        "timestamp",
        "double",
        "text[]",
        "uuid",
    ]


# ── the lab ──────────────────────────────────────────────────────────────────

LAB = int(os.environ.get("LAKELOGIC_POSTGRES_LAB_PORT", "59432"))


def _up() -> bool:
    try:
        socket.create_connection(("127.0.0.1", LAB), timeout=1).close()
        return True
    except OSError:
        return False


@pytest.fixture
def lab():
    if not _up():
        pytest.skip("LakeLogic_SaaS/scripts/database_lab is not running")
    conn = connect_postgres("127.0.0.1", "housing", "lakelogic_reader", "lab-only-not-a-secret", port=LAB)
    yield PostgresExecutor(conn)
    conn.close()


def _contract(**rules):
    return {
        "version": "1",
        "dataset": "t",
        "quality": {"row_rules": [{"name": n, "sql": s} for n, s in rules.items()]},
    }


def _failed(out):
    assert out["result"]["errors"] == []
    return {r["name"]: r["failed_rows"] for r in out["result"]["rule_results"]}


def test_every_planted_error_is_found_over_an_encrypted_connection(lab):
    assert lab._fetch("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()", None, 1)[1] == [(True,)]
    doc = _contract(
        uprn="uprn IS NOT NULL",
        rent="weekly_rent IS NULL OR TRY_CAST(weekly_rent AS DOUBLE) BETWEEN 0 AND 1000",
        status="status IS NULL OR status IN ('active', 'ended')",
        dates="end_date IS NULL OR DATE_DIFF('day', start_date, end_date) >= 0",
        ref="tenancy_ref ~ 'TEN-[0-9]+'",
    )
    doc["quality"]["dataset_rules"] = [{"unique": ["tenancy_ref"], "name": "unique"}]
    out = check_contract(doc, table="housing.tenancies", executor=lab)
    assert _failed(out) == {"uprn": 30, "rent": 9, "status": 5, "dates": 7, "ref": 0, "unique": 6}


def test_a_value_that_cannot_be_read_fails_its_rule_and_not_the_check(lab):
    doc = _contract(
        amount="TRY_CAST(amount AS DOUBLE) > 0", joined="TRY_CAST(JoinedOn AS DATE) IS NOT NULL", id="customerid > 0"
    )
    assert _failed(check_contract(doc, table='housing."Odd Types"', executor=lab)) == {
        "amount": 10,
        "joined": 5,  # 30 February looks like a date and is not one
        "id": 0,
    }


def test_the_login_sees_only_what_it_was_given(lab):
    assert "private.payroll" not in lab.tables() and "housing.payments_2026" not in lab.tables()
    assert lab.writable() is None
    conn = connect_postgres("127.0.0.1", "housing", "lakelogic_writer", "lab-only-not-a-secret", port=LAB)
    try:
        assert PostgresExecutor(conn).writable() == "housing.Odd Types"
        with pytest.raises(Exception, match="read-only"):  # even a login that may write cannot, here
            conn.cursor().execute("UPDATE housing.tenancies SET status = 'x'")
    finally:
        conn.close()


@pytest.mark.parametrize(
    "settings",
    [
        None,
        {"mode": "sample", "sample_rows": 1000},
        {"mode": "sample", "sample_unit": "percent", "sample_percent": 20},
        {"mode": "sample", "sample_order": "random", "sample_rows": 1000},
        {"mode": "sample", "sample_order": "random", "sample_unit": "percent", "sample_percent": 20},
    ],
)
def test_every_table_is_profiled_with_no_check_refused(lab, settings):
    for table in lab.tables():
        entry = assess_table(table, lab, settings=settings)
        assert entry["status"] == "profiled" and entry["checks"]["errors"] == [], table
        raw = next((c for c in entry["profile"]["columns"] if c["name"] == "raw"), {})
        assert "frequencies" not in raw, "raw bytes are never listed as values"


class Memory:
    """What the app keeps between two checks."""

    held = None

    def last(self, dataset):
        return self.held

    def record(self, payload, *, table):
        from lakelogic.core.rule_check import memory_from_payload

        self.held = memory_from_payload(payload, self.held)


def test_only_new_rows_are_read_when_a_column_says_what_changed(lab):
    doc, memory = _contract(ref="job_ref IS NOT NULL"), Memory()

    def check():
        out = check_contract(doc, table="housing.repairs", executor=lab, changed_column="reported_at", memory=memory)
        return out["payload"]["metadata"]["scope"], out["result"]["rows_checked"]

    assert check() == ("full", 6000)
    assert check()[0] == "unchanged"
    # As if the last check was made when the table held only its older rows.
    newest, older = lab.rows(
        "SELECT reported_at, COUNT(*) OVER (ORDER BY reported_at) FROM housing.repairs ORDER BY reported_at DESC "
        "LIMIT 1 OFFSET 200",
        1,
    )[0]
    memory.held["change_state"].update(newest=newest.isoformat(), row_count=older)
    scope, rows = check()
    assert scope == "changed" and 0 < rows < 6000


def test_a_part_inside_another_part_is_said_in_postgres_too():
    sql = said("SELECT DATE_DIFF('day', TRY_CAST(a AS DATE), TRY_CAST(b AS DATE)) FROM h.t")
    assert sql.count("CASE WHEN CAST(a AS TEXT) ~") == sql.count("CASE WHEN CAST(b AS TEXT) ~") == 1, (
        "a bad date would stop the whole check"
    )
