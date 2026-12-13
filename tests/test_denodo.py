"""Denodo as a source (``lakelogic/core/denodo.py``), on a fake connection that records what is sent.

What this cannot prove is that Denodo accepts the SQL: LakeLogic_SaaS/scripts/denodo_lab runs that."""

from __future__ import annotations

import pytest

from lakelogic.core.denodo import DenodoExecutor, explain_connection_error, to_vql
from lakelogic.core.profile import profile_table
from lakelogic.core.rule_check import check_contract


class Cursor:
    def __init__(self, conn):
        self.conn, self.rows = conn, []

    def execute(self, sql, params=None):
        self.conn.sent.append((sql, params))
        names, self.rows = self.conn.answer(sql, params)
        self.description = [(n,) for n in names]

    def fetchall(self):
        return self.rows

    def fetchmany(self, n):
        return self.rows[:n]

    def close(self):
        pass


class Connection:
    def __init__(self, answer):
        self.answer, self.sent = answer, []

    def cursor(self):
        return Cursor(self)


def test_rules_are_rewritten_to_denodos_words():
    sql = to_vql('SELECT MAX(LENGTH("ref")) AS n FROM housing.t WHERE rent IS NULL OR TRY_CAST(rent AS DOUBLE) > 1')
    assert 'LEN("ref")' in sql and "CAST(rent AS DOUBLE PRECISION)" in sql
    assert "TRY_CAST" not in sql
    counted = to_vql("SELECT COUNT(*) FILTER (WHERE a < b), SUM(x) FILTER (WHERE a < b) FROM h.t")
    assert counted == "SELECT COUNT(CASE WHEN a < b THEN 1 END), SUM(CASE WHEN a < b THEN x END) FROM h.t"
    assert to_vql("SELECT 1 FROM h.t WHERE regexp_matches(ref, '^TEN')").endswith("WHERE ref REGEXP_LIKE '^TEN'")


@pytest.mark.parametrize(
    "sql", ["DROP VIEW housing.t", "SELECT 1; DELETE FROM t", "INSERT INTO t VALUES (1)", "ALTER VIEW t", ""]
)
def test_only_one_select_is_ever_sent(sql):
    conn = Connection(lambda *_: ([], []))
    with pytest.raises(ValueError):
        DenodoExecutor(conn).query(sql)
    assert conn.sent == []


def test_a_check_returns_counts_and_a_rule_that_cannot_run_is_not_a_pass():
    def answer(sql, _):
        if "bad_column" in sql:
            raise RuntimeError("no such column")
        if "COUNT(DISTINCT" in sql or "GROUP BY" in sql:
            return ["n"], [(6,)]
        return ["rows_checked", "f"], [(1556, 30)]

    conn = Connection(answer)
    contract = {
        "version": "1",
        "dataset": "tenancies",
        "quality": {
            "row_rules": [{"name": "uprn", "sql": "uprn IS NOT NULL"}, {"name": "broken", "sql": "bad_column > 1"}],
            "dataset_rules": [{"unique": ["tenancy_ref"], "name": "ref_unique"}],
        },
    }
    out = check_contract(contract, table="housing.tenancies", executor=DenodoExecutor(conn))
    found = {r["name"]: (r["status"], r["failed_rows"]) for r in out["result"]["rule_results"]}
    assert found == {"uprn": ("failed", 30), "broken": ("not_evaluated", None), "ref_unique": ("failed", 6)}
    assert out["payload"]["status"] == "success" and out["payload"]["metadata"]["scope"] == "full"


def test_a_profile_is_one_query_of_figures_and_keeps_personal_values_out():
    columns = [("tenancy_ref", "VARCHAR"), ("email", "VARCHAR"), ("weekly_rent", "DECIMAL")]

    def answer(sql, params):
        if "GET_VIEW_COLUMNS" in sql:
            assert params == ("housing", "tenancies")
            return ["column_name", "column_sql_type"], columns
        names = [part.rsplit(" AS ", 1)[1].split()[0] for part in sql.split(" FROM ")[0].split(", ") if " AS " in part]
        return names, [tuple(10 for _ in names)]

    conn = Connection(answer)
    doc = profile_table("housing.tenancies", DenodoExecutor(conn))
    assert doc["row_count"] == 10 and [c["name"] for c in doc["columns"]] == [c[0] for c in columns]
    (_, (query, _)) = conn.sent
    assert 'MIN("email")' not in query and 'MIN("weekly_rent")' in query


def test_views_are_listed_for_one_database():
    conn = Connection(lambda sql, params: (["name"], [("tenancies",), ("repairs",)]))
    assert DenodoExecutor(conn).databases_views("housing") == ["housing.repairs", "housing.tenancies"]
    assert conn.sent[0][1] == ("housing",)


def test_a_view_nobody_granted_is_named():
    conn = Connection(lambda *_: (["column_name", "column_sql_type"], []))
    with pytest.raises(ValueError, match="housing.secret"):
        DenodoExecutor(conn).columns("housing.secret")


def test_a_connection_error_is_readable_and_holds_no_password():
    assert "9996" in explain_connection_error(RuntimeError("Connection refused"))
    assert "hunter22" not in explain_connection_error(RuntimeError("odd: hunter22"), ("hunter22",))


def test_a_sample_is_the_first_rows_and_is_not_called_random():
    from lakelogic.core import profile_scope as ps

    rows = ps.normalize_settings({"mode": "sample", "sample_rows": 1000})
    sql, said = ps.sample_sql('"h"."t"', [("ref", "VARCHAR")], rows, lambda n: f'"{n}"', dialect="denodo")
    assert sql == 'SELECT * FROM "h"."t" LIMIT 1000'
    assert "Denodo returns" in said and "random" not in said
    percent = ps.normalize_settings({"mode": "sample", "sample_unit": "percent", "sample_percent": 5})
    with pytest.raises(ValueError, match="choose a number of rows"):
        ps.sample_sql('"h"."t"', [("d", "TIMESTAMP")], percent, lambda n: f'"{n}"', dialect="denodo")


@pytest.mark.parametrize(
    "written, sent",
    [
        ("d >= CURRENT_TIMESTAMP - INTERVAL 90 DAY", "INTERVAL '90' DAY"),
        ("d >= CURRENT_TIMESTAMP - INTERVAL '3 days'", "INTERVAL '3' DAY"),
        ("ref ~ 'TEN-[0-9]+'", "ref REGEXP_LIKE '^(TEN-[0-9]+)$'"),  # in DuckDB ~ matches the whole value
        ("DATE_DIFF('day', a, b) >= 0", "GETDAYSBETWEEN(CAST(a AS DATE), CAST(b AS DATE)) >= 0"),
        ("CONCAT_WS('|', a, b) = 'x'", "COALESCE(a, '') || '|' || COALESCE(b, '')"),
    ],
)
def test_what_denodo_has_no_word_for_is_said_another_way(written, sent):
    assert sent in to_vql(f"SELECT 1 FROM h.t WHERE {written}")


def test_the_newest_rows_are_numbered_because_denodo_ignores_an_ordered_limit():
    from lakelogic.core import profile_scope as ps

    rows = ps.normalize_settings({"mode": "sample", "sample_rows": 1000})
    sql, said = ps.sample_sql('"h"."t"', [("at", "TIMESTAMP")], rows, lambda n: f'"{n}"', dialect="denodo")
    assert "ROW_NUMBER() OVER" in sql and "<= 1000" in sql and "LIMIT" not in sql
    assert said == "newest first by at"


def _described(tags):
    def answer(sql, params):
        assert params == ("housing", "tenancies")
        if "GET_VIEWS()" in sql:
            return ["description"], [(" One row per tenancy ",)]
        if "GET_VIEW_COLUMNS" in sql:
            return ["column_name", "column_remarks"], [("uprn", "Property reference"), ("status", ""), ("ref", None)]
        return tags()

    return DenodoExecutor(Connection(answer)).describe("housing.tenancies")


def test_descriptions_and_tags_are_read_and_blank_ones_are_not_made_up():
    names = ["column_name", "tag_name", "tag_description"]
    got = _described(lambda: (names, [("uprn", "Critical", "Must be right"), (None, "Housing", None)]))
    assert got["description"] == "One row per tenancy" and got["columns"] == {"uprn": "Property reference"}
    assert got["tags"] == [
        {"name": "Critical", "description": "Must be right", "column": "uprn"},
        {"name": "Housing", "description": None, "column": None},
    ]
    assert _described(lambda: (names, []))["tags"] == []


def test_a_denodo_that_refuses_tags_still_gives_its_descriptions():
    def refuse():
        raise RuntimeError("no privilege")

    got = _described(refuse)
    assert got["tags"] is None and got["columns"] == {"uprn": "Property reference"}
