"""SQL Server as a source (``lakelogic/core/sqlserver.py``).

The last tests need the lab (LakeLogic_SaaS/scripts/database_lab) and skip without it."""

from __future__ import annotations

import os
import random
import re
import socket

import pytest

from lakelogic.core.database_sql import _no_values, explain_connection_error
from lakelogic.core.like_pattern import like_tests
from lakelogic.core.profile_assess import assess_table
from lakelogic.core.profile_formats import KNOWN_FORMATS
from lakelogic.core.rule_check import check_contract, memory_from_payload
from lakelogic.core.sqlserver import SqlServerExecutor, _type_name, connect_sqlserver

EXACT = "COLLATE Latin1_General_100_BIN2"


def said(sql, columns=()):
    return SqlServerExecutor(None).translate(sql, columns)


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM a.t",
        "SELECT * INTO a.copy FROM a.t",
        "SELECT * FROM OPENQUERY(other, 'DELETE FROM t')",
        "SELECT * FROM other.sales.dbo.t",
        "SELECT * FROM sales.dbo.t",
        "SELECT 1 WHERE 1 IN (SELECT a FROM OPENROWSET('x', 'y', 'z'))",
    ],
)
def test_only_a_select_on_this_databases_own_tables_is_sent(sql):
    with pytest.raises(ValueError):
        said(sql)


def test_text_is_compared_exactly_and_a_name_as_the_table_spells_it():
    sql = said(
        "SELECT COUNT(*) FROM h.t WHERE status = 'active' AND customerid > 1",
        [("Status", "string"), ("CustomerId", "int")],
    )
    assert f"[Status] {EXACT} = 'active'" in sql and "[CustomerId] > 1" in sql


def test_types_are_named_as_a_contract_names_them():
    assert _type_name("nvarchar", 100, 0, 0) == "varchar(50)" and _type_name("varchar", -1, 0, 0) == "varchar"
    assert _type_name("timestamp", 8, 0, 0) == "binary(8)", "a row's version is never a time"
    assert _type_name("numeric", 9, 10, 2) == "decimal(10,2)" and _type_name("bit", 1, 1, 0) == "boolean"


@pytest.mark.parametrize("pattern", ["^[A-Z]+-[0-9]+$", "^(ab)+$", "(?=a)b", r"^(a)\1$", "("])
def test_a_pattern_that_cannot_be_said_exactly_is_refused(pattern):
    with pytest.raises(ValueError):
        like_tests("v", pattern)


def test_a_message_holds_no_value_and_no_secret():
    for text in (
        "[22018] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]Conversion failed when converting the varchar "
        "value 'Ann Lee' to data type int. (245) (SQLFetch)",
        'invalid input syntax for type numeric: "Ann Lee"\nLINE 1',
    ):
        assert "Ann Lee" not in _no_values(text) and "ODBC" not in _no_values(text)
    assert "user name or password" in explain_connection_error(Exception("[28000] Login failed for user 'x'."))


# ── the lab ──────────────────────────────────────────────────────────────────

LAB = int(os.environ.get("LAKELOGIC_SQLSERVER_LAB_PORT", "59433"))
ODD = 'housing."Odd Types"'


def _connect(user):
    try:
        socket.create_connection(("127.0.0.1", LAB), timeout=1).close()
    except OSError:
        pytest.skip("LakeLogic_SaaS/scripts/database_lab is not running")
    pytest.importorskip("pyodbc")
    return connect_sqlserver("127.0.0.1", "housing", user, "Lab-only-not-a-secret1", port=LAB)


@pytest.fixture(scope="module")
def lab():
    conn = _connect("lakelogic_reader")
    yield SqlServerExecutor(conn)
    conn.close()


def _failed(lab, table, dataset_rules=(), **rules):
    doc = {"version": "1", "dataset": "t", "quality": {}}
    doc["quality"]["row_rules"] = [{"name": n, "sql": s} for n, s in rules.items()]
    doc["quality"]["dataset_rules"] = list(dataset_rules)
    result = check_contract(doc, table=table, executor=lab)["result"]
    return {r["name"]: r["failed_rows"] for r in result["rule_results"]}, {
        e["rule"]: e["error"] for e in result["errors"]
    }


def test_every_planted_error_is_found(lab):
    found, errors = _failed(
        lab,
        "housing.tenancies",
        [{"unique": ["tenancy_ref"], "name": "unique"}],
        uprn="uprn IS NOT NULL",
        rent="weekly_rent IS NULL OR TRY_CAST(weekly_rent AS DOUBLE) BETWEEN 0 AND 1000",
        status="status IS NULL OR status IN ('active', 'ended')",
        dates="end_date IS NULL OR DATE_DIFF('day', start_date, end_date) >= 0",
        ref="tenancy_ref ~ 'TEN-[0-9]+'",
    )
    assert errors == {} and found == {"uprn": 30, "rent": 9, "status": 5, "dates": 7, "ref": 0, "unique": 6}


def test_a_rule_that_cannot_be_checked_says_so_and_stops_no_other(lab):
    found, errors = _failed(
        lab,
        ODD,
        amount="TRY_CAST(amount AS DOUBLE) > 0",  # 5 hold n/a, 5 are empty text, which is not 0
        joined="TRY_CAST(JoinedOn AS DATE) IS NOT NULL",
        mood="mood IN ('good', 'bad')",  # 10 say Good
        pattern="ref ~ '[A-Z]+-[0-9]+'",
        secret="secret = 'hidden'",
        broken="CAST(amount AS DOUBLE) > 0",
    )
    assert found == {"amount": 10, "joined": 5, "mood": 10, "pattern": None, "secret": None, "broken": None}
    assert "no test for this pattern" in errors["pattern"] and "masked" in errors["secret"]
    assert "n/a" not in errors["broken"]


@pytest.mark.parametrize(
    "condition, rows",
    [
        ("is_open", 50),
        ("NOT is_open", 50),
        ("(is_open) AND customerid <= 10", 5),
        ("is_open = (customerid > 50)", 50),
        ("COALESCE(is_open, FALSE) OR customerid = 10", 51),
        ("city = 'Łódź'", 100),
        ("city = 'Lodz'", 0),
        ("mood ILIKE 'G%'", 60),
        ("TRY_CAST(amount AS INTEGER) = 12", 1),  # 11.50
        ("TRY_CAST(score AS DOUBLE) = 1234577.25", 1),
        ("note = 'a note' AND nnote LIKE 'a%'", 100),
        ("old_time < CURRENT_DATE - INTERVAL 1 DAY OR old_time >= CURRENT_DATE - 1", 100),
        ("LENGTH(CAST(id AS VARCHAR)) = 36", 100),
        ("key > 5", 95),
    ],
)
def test_a_condition_means_what_it_says(lab, condition, rows):
    assert lab.query(f"SELECT COUNT(*) AS n FROM {ODD} WHERE {condition}")[1] == [(rows,)]


def test_a_share_is_not_rounded_down(lab):
    assert lab.query(f"SELECT AVG(CASE WHEN is_open THEN 1 ELSE 0 END) AS n FROM {ODD}")[1] == [(0.5,)]


def test_a_pattern_matches_what_it_matches_everywhere_else(lab):
    pick = random.Random(7)
    letters = "".join(map(chr, range(32, 127))) + "Ł"
    seeds = ["TEN-1", "ABC-12345", "NW1 1AA", "a@b.c", "a@b@c.d", "ab ", "1.50", "Active", "active", "012345678901"]
    seeds += ["020 7946 0000", "QQ 12 34 56 C", "", "%_[", "x-", "a b"]
    values = list(seeds)
    for _ in range(800):
        v = list(pick.choice(seeds)) or ["a"]
        v[pick.randrange(len(v))] = pick.choice(letters)
        values.append("".join(v))
    values = list(dict.fromkeys(values))[:900]
    patterns = [f["pattern"] for f in KNOWN_FORMATS.values()]
    patterns += ["^(TEN-[0-9]+)$", "^[A-Z]{3}-[0-9]{5}$", "ab", "^a", "a$", "^x?[ab]{1,3}$", "^(active|ended)$"]
    patterns += [r"^\d+[.]\d{2}$", "^.+$", "^[a-c-]+$", "^[^-]+$", "^%_\\[$", "^$"]
    rows = ",".join("(%d,N'%s')" % (i, v.replace("'", "''")) for i, v in enumerate(values))
    for p in patterns:
        test = like_tests(f"(v {EXACT})", p)
        _, got = lab._fetch(f"SELECT i FROM (VALUES {rows}) t(i, v) WHERE {test}", None, None)
        assert {values[i] for (i,) in got} == {v for v in values if re.search(p, v)}, p


def test_the_login_sees_only_what_it_was_given(lab):
    assert lab.tables() == [f"housing.{t}" for t in ("Odd Types", "payments", "properties", "repairs", "tenancies")]
    assert lab.writable() is None and "secret" not in dict(lab.columns("housing.Odd Types"))
    assert lab.describe("housing.tenancies")["columns"] == {"uprn": "The national number of the property."}
    conn = _connect("lakelogic_writer")
    try:
        assert SqlServerExecutor(conn).writable() == "housing.Odd Types"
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
        columns = {c["name"]: c for c in entry["profile"]["columns"]}
        assert "frequencies" not in columns.get("raw", {}) and "frequencies" not in columns.get("picture", {})
        if settings is None and "Mood" in columns:
            assert {f["value"]: f["count"] for f in columns["Mood"]["frequencies"]} == {
                "good": 50,
                "bad": 40,
                "Good": 10,
            }
        if settings and settings.get("sample_order") == "random" and "percent" in settings.values():
            assert 0 < entry["profile"]["row_count"] < 2000


def test_only_new_rows_are_read_when_a_column_says_what_changed(lab):
    doc = {"version": "1", "dataset": "t", "quality": {"row_rules": [{"name": "ref", "sql": "job_ref IS NOT NULL"}]}}
    held = {}

    class Memory:  # what the app keeps between two checks
        def last(self, dataset):
            return held.get("last")

        def record(self, payload, *, table):
            held["last"] = memory_from_payload(payload, held.get("last"))

    memory = Memory()

    def check():
        out = check_contract(doc, table="housing.repairs", executor=lab, changed_column="reported_at", memory=memory)
        return out["payload"]["metadata"]["scope"], out["result"]["rows_checked"]

    assert check() == ("full", 6000) and check()[0] == "unchanged"
    newest = lab.query(
        "SELECT MIN(reported_at) AS n FROM (SELECT reported_at FROM housing.repairs "
        "ORDER BY reported_at DESC LIMIT 200) AS t"
    )[1][0][0]
    older = lab.query(f"SELECT COUNT(*) AS n FROM housing.repairs WHERE reported_at <= '{newest}'")[1][0][0]
    held["last"]["change_state"].update(newest=newest.isoformat(), row_count=older)
    scope, rows = check()
    assert scope == "changed" and 0 < rows < 6000
