"""Spark SQL in a contract that BigQuery lacks is translated by the adapter (live 2026-12-09)."""

from lakelogic.engines.bigquery import BigQueryAdapter


def rw(sql: str) -> str:
    return BigQueryAdapter._rewrite_functions(BigQueryAdapter.__new__(BigQueryAdapter), sql)


def test_sha2_keeps_a_hex_string():
    assert (
        rw("SELECT SHA2(COALESCE(LOWER(TRIM(m.email)), ''), 256) AS h")
        == "SELECT TO_HEX(SHA256(COALESCE(LOWER(TRIM(m.email)), ''))) AS h"
    )
    assert rw("SHA2(x, 512)") == "TO_HEX(SHA512(x))"
    assert rw("SHA2(x, 384)") == "SHA2(x, 384)"  # no BigQuery equivalent: left for BigQuery to report


def test_rlike_after_a_call_becomes_regexp_contains():
    sql = "COALESCE(CAST(comment AS STRING), '') RLIKE '[A-Za-z0-9._%+-]+@[a-z]+|[0-9]{3}' AS pii"
    assert (
        rw(sql) == "REGEXP_CONTAINS(COALESCE(CAST(comment AS STRING), ''), '[A-Za-z0-9._%+-]+@[a-z]+|[0-9]{3}') AS pii"
    )


def test_rlike_after_an_identifier_and_negated():
    assert (
        rw("WHERE t.code NOT RLIKE '^A' AND b REGEXP 'x'")
        == "WHERE NOT REGEXP_CONTAINS(t.code, '^A') AND REGEXP_CONTAINS(b, 'x')"
    )


def test_sql_without_them_is_unchanged():
    assert rw("SELECT a FROM t WHERE a LIKE '%x%'") == "SELECT a FROM t WHERE a LIKE '%x%'"
