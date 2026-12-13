"""``~`` asks that the whole value matches, on every engine and whichever sqlglot is installed."""

import duckdb
import pytest

from lakelogic.core.cloud_sql import AthenaExecutor, BigQueryExecutor
from lakelogic.core.denodo import to_vql
from lakelogic.core.pattern_sql import read_rule, whole_value_matches
from lakelogic.core.rule_check import DuckDBExecutor, SnowflakeExecutor

VALUES = ["A1", "B2", "xA1x", "A1x", "it's", "", None]


@pytest.mark.parametrize(
    "rule",
    [
        "ref ~ 'A1|B2'",
        "ref !~ 'A1|B2'",
        "NOT (ref ~ 'A1|B2')",
        "ref IS NULL OR ref ~ '[A-Z][0-9]'",
        "(ref) ~ 'A1|B2' AND ref ~ '.*1'",
        "ref ~ 'it''s'",
        "\"ref\" ~ ''",
        "REGEXP_FULL_MATCH(ref, 'A1|B2')",
        "ref = 'a ~ b' OR ref ~ 'A1'",
        "REGEXP_MATCHES(ref, 'A1')",
        "ref ~ 'A1' -- a ~ 'note'\n",
    ],
)
def test_the_rewritten_rule_picks_the_rows_duckdb_itself_picks(rule):
    con = duckdb.connect()
    con.execute("CREATE TABLE t(ref VARCHAR)")
    con.executemany("INSERT INTO t VALUES (?)", [[v] for v in VALUES])
    sql = f"SELECT ref FROM t WHERE {rule}"
    assert con.execute(read_rule(sql).sql(dialect="duckdb")).fetchall() == con.execute(sql).fetchall()


@pytest.mark.parametrize(
    "say, expected",
    [
        (to_vql, "ref REGEXP_LIKE '^(A1|B2)$'"),
        (SnowflakeExecutor.translate, "REGEXP_INSTR(ref, '^(A1|B2)$') > 0"),
        (BigQueryExecutor(None).translate, "REGEXP_CONTAINS(ref, '^(A1|B2)$')"),
        (AthenaExecutor(None, None).translate, "REGEXP_LIKE(ref, '^(A1|B2)$')"),
    ],
)
def test_each_engine_is_asked_for_the_whole_value(say, expected):
    for rule in ("ref ~ 'A1|B2'", "REGEXP_FULL_MATCH(ref, 'A1|B2')"):
        assert expected in say(f"SELECT 1 FROM h.t WHERE {rule}")
    assert "^(" not in say("SELECT 1 FROM h.t WHERE ref RLIKE 'A1|B2'"), "RLIKE still means contains"


def test_a_pipeline_rule_for_another_database_keeps_the_whole_value():
    from lakelogic.engines.base import EngineAdapter

    engine = object.__new__(
        type("E", (EngineAdapter,), {})
        if not getattr(EngineAdapter, "__abstractmethods__", None)
        else type("E", (EngineAdapter,), {m: None for m in EngineAdapter.__abstractmethods__})
    )
    engine.engine_name, engine.engine_dialect = "postgres", "postgres"
    assert engine._transpile("ref ~ 'A1|B2'") == "ref ~ '^(A1|B2)$'"


def test_a_check_on_files_that_mixes_both_spellings_counts_the_same_rows():
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT * FROM (VALUES ('A1'), ('xA1x')) v(ref)")
    row = DuckDBExecutor(con).aggregate_row(
        "SELECT SUM(CASE WHEN ref ~ 'A1' THEN 1 ELSE 0 END) AS whole, SUM(CASE WHEN ref RLIKE 'A1' THEN 1 ELSE 0 END) AS part FROM t"
    )
    assert row == {"whole": 1, "part": 2}


@pytest.mark.parametrize("rule", ["ref ~ other", "ref ~ 'A' || other"])
def test_a_pattern_that_is_not_plain_text_is_refused_rather_than_loosened(rule):
    with pytest.raises(ValueError, match="one piece of text"):
        read_rule(f"SELECT 1 FROM t WHERE {rule}")


@pytest.mark.parametrize("sql", ["a = 1", "a = ~5", "a = '~'", "a ~~ 'x%'", "a ~* 'x'"])
def test_other_marks_are_left_alone(sql):
    assert whole_value_matches(sql) == sql
