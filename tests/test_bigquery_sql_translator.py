"""Contract SQL (Spark's dialect) translated for BigQuery — each case seen in delivered contracts.

An audit of 46 delivered projects (2026-12-09) found 619 statements BigQuery would refuse; every
pattern below is one of them. The output must parse as BigQuery and keep Spark's meaning.
"""

import pytest
import sqlglot

from lakelogic.engines.bigquery_sql import to_bigquery


def bq(sql: str, fragment: bool = False) -> str:
    out = to_bigquery(sql, fragment=fragment)
    assert out is not None, sql
    sqlglot.parse_one(f"SELECT {out}" if fragment else out, read="bigquery")
    return out


@pytest.mark.parametrize(
    "spark_sql, expected",
    [
        ("SELECT SHA2(x, 256) FROM t", "TO_HEX(SHA256(x))"),
        ("SELECT SHA2(x, 512) FROM t", "TO_HEX(SHA512(x))"),
        ("SELECT UNIX_TIMESTAMP(t) FROM t", "UNIX_SECONDS(CAST(t AS TIMESTAMP))"),
        ("SELECT UNIX_TIMESTAMP() FROM t", "UNIX_SECONDS(CURRENT_TIMESTAMP())"),
        ("SELECT UNIX_TIMESTAMP(s, 'yyyy-MM-dd') FROM t", "UNIX_SECONDS(PARSE_TIMESTAMP('%Y-%m-%d', s))"),
        ("SELECT REGEXP_EXTRACT(s, '(a)(b)', 2) FROM t", "REGEXP_EXTRACT(s, '(?:a)(b)')"),
        ("SELECT REGEXP_EXTRACT(s, '([0-9]+)-(x)', 1) FROM t", "REGEXP_EXTRACT(s, '([0-9]+)-(?:x)')"),
        ("SELECT TRUNC(d, 'MM') FROM t", "DATE_TRUNC(DATE(d), MONTH)"),
        ("SELECT DATE_TRUNC('week', d) FROM t", "TIMESTAMP_TRUNC(CAST(d AS TIMESTAMP), ISOWEEK)"),
        ("SELECT COLLECT_SET(x) FROM t", "ARRAY_AGG(DISTINCT x IGNORE NULLS)"),
        ("SELECT SORT_ARRAY(a) FROM t", "ARRAY(SELECT __e FROM UNNEST(a) AS __e ORDER BY __e)"),
        ("SELECT ADD_MONTHS(d, 1) FROM t", "DATE_ADD(DATE(d), INTERVAL '1' MONTH)"),
        ("SELECT YEAR(d) FROM t", "EXTRACT(YEAR FROM"),
        ("SELECT HOUR(t) FROM t", "EXTRACT(HOUR FROM t)"),
        ("SELECT TO_UTC_TIMESTAMP(t, 'Europe/London') FROM t", "'Europe/London')"),
        ("SELECT DATEDIFF(MINUTE, a, b) FROM t", "TIMESTAMP_DIFF(CAST(b AS TIMESTAMP), CAST(a AS TIMESTAMP), MINUTE)"),
        ("SELECT DATEDIFF(a, b) FROM t", "DATE_DIFF(CAST(a AS DATE), CAST(b AS DATE), DAY)"),
        ("SELECT SIZE(FROM_JSON(j, 'array<string>')) FROM t", "ARRAY_LENGTH(JSON_VALUE_ARRAY(j"),
        ("SELECT SPLIT(s, ';') FROM t", "SPLIT(s, ';')"),
        ("SELECT CONCAT_WS('|', a, b) FROM t", "ARRAY_TO_STRING([a, b], '|')"),
        ("SELECT c RLIKE '[0-9]{3}' FROM t", "REGEXP_CONTAINS(c, '[0-9]{3}')"),
    ],
)
def test_spark_function(spark_sql, expected):
    assert expected in bq(spark_sql)


def test_spark_timestamp_is_bigquerys_timestamp_not_datetime():
    """sqlglot alone writes DATETIME, which then fails beside every real TIMESTAMP column."""
    out = bq("SELECT CAST(r.d AS TIMESTAMP) >= d1.effective_from FROM r JOIN d1 ON TRUE")
    assert "AS TIMESTAMP)" in out and "DATETIME" not in out


def test_months_between_keeps_sparks_fraction():
    out = bq("SELECT MONTHS_BETWEEN(a, b) FROM t")
    assert "DATE_DIFF(DATE(a), DATE(b), MONTH)" in out and "/ 31.0" in out


def test_lateral_view_posexplode_of_json_structs():
    out = bq(
        "SELECT r.id, p.i, v.path FROM r "
        "LATERAL VIEW POSEXPLODE(FROM_JSON(r.outputs, 'array<struct<path:string,n:int>>')) p AS i, v"
    )
    assert "CROSS JOIN UNNEST(ARRAY(SELECT AS STRUCT JSON_VALUE(__e, '$.path') AS `path`" in out
    assert "SAFE_CAST(JSON_VALUE(__e, '$.n') AS INT64) AS `n`" in out
    assert "WITH OFFSET AS `i`" in out and "LATERAL" not in out


def test_lateral_view_outer_explode_keeps_rows_without_items():
    out = bq(
        "SELECT c.id, u.allowed_use FROM c LATERAL VIEW OUTER EXPLODE(SPLIT(c.allowed_uses, ';')) u AS allowed_use"
    )
    assert "LEFT JOIN UNNEST(SPLIT(c.allowed_uses, ';')) AS `allowed_use` ON TRUE" in out
    assert "u.allowed_use" not in out


def test_explode_of_a_date_sequence_in_the_select_list():
    out = bq("SELECT EXPLODE(SEQUENCE(MIN(rate_date), MAX(rate_date), INTERVAL 1 DAY)) AS rate_date FROM source")
    assert "GENERATE_DATE_ARRAY(DATE(MIN(rate_date)), DATE(MAX(rate_date)), INTERVAL '1' DAY)" in out
    assert "CROSS JOIN UNNEST(__t.__lakelogic_arr) AS `rate_date`" in out


def test_a_rule_fragment():
    assert (
        bq("comment IS NULL OR NOT comment RLIKE '(Mr|Mrs) [A-Z]'", fragment=True)
        == "comment IS NULL OR NOT REGEXP_CONTAINS(comment, '(Mr|Mrs) [A-Z]')"
    )


def test_plain_sql_is_left_alone():
    assert (
        bq("SELECT a, SUM(b) AS s FROM t WHERE a LIKE '%x%' GROUP BY a")
        == "SELECT a, SUM(b) AS s FROM t WHERE a LIKE '%x%' GROUP BY a"
    )


def test_sql_that_is_not_spark_returns_none_for_the_fallback():
    assert to_bigquery("SELECT FROM WHERE (") is None


def test_a_project_qualified_table_with_a_hyphen_is_backticked():
    """Live 2026-12-09: the engine names `lakelogic-gcp-dev.sales.silver_x`; unquoted, the `-`
    failed the Spark parse and the statement reached BigQuery untranslated."""
    out = bq("SELECT 'it''s' AS r FROM lakelogic-gcp-dev.sales.silver_x AS l")
    assert "FROM `lakelogic-gcp-dev.sales.silver_x` AS l" in out


def test_a_node_class_missing_from_this_sqlglot_disables_only_its_rule():
    """Live 2026-12-09: sqlglot 30.39 has no `exp.SortArray`; naming it directly raised on every
    statement, so the whole translator silently fell back."""
    import re
    from pathlib import Path

    from lakelogic.engines import bigquery_sql

    src = Path(bigquery_sql.__file__).read_text(encoding="utf-8")
    assert not re.search(r"isinstance\([^)]*exp\.[A-Z]", src), "use _T('Name') so a missing class is skipped"
    assert bigquery_sql._T("NoSuchNodeClass") == ()


def test_date_trunc_of_a_string_is_cast_to_timestamp_on_bigquery():
    """LakeConform silver_alpha_reading on BigQuery: TIMESTAMP_TRUNC has no STRING signature."""
    from lakelogic.engines.bigquery_sql import to_bigquery

    out = to_bigquery("SELECT DATE_TRUNC('HOUR', reading_ts) AS h FROM source")
    assert "TIMESTAMP_TRUNC(CAST(reading_ts AS TIMESTAMP), HOUR)" in out


def test_radians_and_degrees_become_arithmetic_on_bigquery():
    # BigQuery has no RADIANS / DEGREES (LakeConform gold_fact_trip haversine, live 2026-12-11).
    out = to_bigquery("SELECT COS(RADIANS(pickup_lat)) AS c, DEGREES(a) AS d FROM t")
    assert "RADIANS" not in out and "DEGREES" not in out
    assert "COS(((pickup_lat) * ACOS(-1) / 180))" in out
    assert "((a) * 180 / ACOS(-1))" in out


def test_a_sorted_collect_set_sorts_inside_the_aggregate():
    # ARRAY(SELECT .. FROM UNNEST(ARRAY_AGG(..))) fails: "Aggregate function ARRAY_AGG not allowed
    # in UNNEST" (LakeConform gold_fact_order_summary, live 2026-12-11).
    sql = "SELECT customer_id, ARRAY_SORT(COLLECT_SET(sku)) AS sku_set FROM lines GROUP BY customer_id"
    out = to_bigquery(sql)
    assert "UNNEST" not in out
    assert "ARRAY_AGG(DISTINCT sku IGNORE NULLS ORDER BY sku) AS sku_set" in out
    desc = to_bigquery("SELECT SORT_ARRAY(COLLECT_SET(sku), false) FROM t GROUP BY c")
    assert "ARRAY_AGG(DISTINCT sku IGNORE NULLS ORDER BY sku DESC)" in desc
    distinct = to_bigquery("SELECT ARRAY_SORT(ARRAY_DISTINCT(COLLECT_LIST(sku))) FROM t GROUP BY c")
    assert "ARRAY_AGG(DISTINCT sku IGNORE NULLS ORDER BY sku)" in distinct
    # Sorting a plain array column still goes through UNNEST.
    assert "UNNEST(arr)" in to_bigquery("SELECT ARRAY_SORT(arr) FROM t")


def test_sized_cast_drops_the_size_and_keeps_the_scale():
    """BigQuery refuses DECIMAL(14, 2) in a CAST (LakeWell gold, 2026-12-11)."""
    from lakelogic.engines.bigquery_sql import to_bigquery

    out = to_bigquery("SELECT CAST(a AS DECIMAL(14, 2)) AS a, CAST(b AS VARCHAR(10)) AS b")
    assert "(14" not in out and "(10)" not in out
    assert "ROUND(SAFE_CAST(a AS NUMERIC), 2)" in out and "SAFE_CAST(b AS STRING)" in out
