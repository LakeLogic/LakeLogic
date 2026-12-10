"""Contract SQL (Spark's dialect) translated for Snowflake — one test per rewrite rule.

Expected strings were reviewed by hand against Snowflake's documented functions; real Snowflake
execution is not available in CI. Each output must also parse in sqlglot's snowflake dialect.
"""

from __future__ import annotations

import glob
import re
from pathlib import Path

import pytest
import sqlglot

from lakelogic.engines.snowflake_sql import snowflake_format, spark_leftovers, to_snowflake

FL = "(SEQ, KEY, PATH, INDEX, VALUE, THIS)"  # sqlglot names FLATTEN's output columns


def sf(sql: str, fragment: bool = False) -> str:
    out = to_snowflake(sql, fragment=fragment)
    assert out is not None, sql
    sqlglot.parse_one(f"SELECT {out}" if fragment else out, read="snowflake")
    assert spark_leftovers(out) == [], out
    return out


@pytest.mark.parametrize(
    "spark_sql, expected",
    [
        # UNIX_TIMESTAMP: a TIMESTAMP (or default-layout string) argument -> its epoch seconds.
        # TO_TIMESTAMP of a TIMESTAMP is the value itself; sqlglot alone writes STR_TO_UNIX.
        ("SELECT UNIX_TIMESTAMP(t) FROM x", "SELECT DATE_PART(EPOCH_SECOND, TO_TIMESTAMP(t)) FROM x"),
        ("SELECT UNIX_TIMESTAMP() FROM x", "SELECT DATE_PART(EPOCH_SECOND, CURRENT_TIMESTAMP()) FROM x"),
        # string + Java pattern -> parsed with the Snowflake format (TRY_: Spark gives NULL on a miss).
        (
            "SELECT UNIX_TIMESTAMP(s, 'yyyyMMdd') FROM x",
            "SELECT DATE_PART(EPOCH_SECOND, TRY_TO_TIMESTAMP(s, 'YYYYMMDD')) FROM x",
        ),
        (
            "SELECT UNIX_TIMESTAMP(a) - UNIX_TIMESTAMP(b) FROM x",
            "SELECT DATE_PART(EPOCH_SECOND, TO_TIMESTAMP(a)) - DATE_PART(EPOCH_SECOND, TO_TIMESTAMP(b)) FROM x",
        ),
        ("SELECT FROM_UNIXTIME(u) FROM x", "SELECT TO_CHAR(TO_TIMESTAMP(u), 'YYYY-MM-DD HH24:MI:SS') FROM x"),
        ("SELECT FROM_UNIXTIME(u, 'yyyy-MM') FROM x", "SELECT TO_CHAR(TO_TIMESTAMP(u), 'YYYY-MM') FROM x"),
        # Spark DATEDIFF(end, start) counts days end - start; Snowflake DATEDIFF(DAY, start, end).
        ("SELECT DATEDIFF(a, b) FROM x", "SELECT DATEDIFF(DAY, TO_DATE(b), TO_DATE(a)) FROM x"),
        # A sub-day unit keeps the time of day (sqlglot alone casts both sides to DATE).
        ("SELECT DATEDIFF(MINUTE, a, b) FROM x", "SELECT DATEDIFF(MINUTE, a, b) FROM x"),
        ("SELECT COUNT(*) FILTER (WHERE x > 1) FROM t", "SELECT COUNT_IF(x > 1) FROM t"),
        ("SELECT SUM(y) FILTER (WHERE z) FROM t", "SELECT SUM(IFF(z, y, NULL)) FROM t"),
        ("SELECT COLLECT_LIST(x), COLLECT_SET(x) FROM t", "SELECT ARRAY_AGG(x), ARRAY_UNIQUE_AGG(x) FROM t"),
        ("SELECT SIZE(a) FROM t", "SELECT ARRAY_SIZE(a) FROM t"),
        ("SELECT FROM_JSON(j, 'array<string>') FROM t", "SELECT PARSE_JSON(j) FROM t"),
        (
            "SELECT DATE_FORMAT(d, 'yyyy-MM-dd HH:mm:ss.SSS') FROM t",
            "SELECT TO_CHAR(CAST(d AS TIMESTAMP), 'YYYY-MM-DD HH24:MI:SS.FF3') FROM t",
        ),
        ("SELECT TO_DATE(s, 'dd/MM/yyyy') FROM t", "SELECT TRY_TO_DATE(s, 'DD/MM/YYYY') FROM t"),
        # TO_DATE without a pattern: TO_DATE (TRY_TO_DATE refuses a TIMESTAMP argument).
        ("SELECT TO_DATE(s) FROM t", "SELECT TO_DATE(s) FROM t"),
        (
            "SELECT TO_TIMESTAMP(s, 'dd/MM/yyyy HH:mm') FROM t",
            "SELECT TRY_TO_TIMESTAMP(s, 'DD/MM/YYYY HH24:MI') FROM t",
        ),
        # Inner calls are translated before outer ones.
        (
            "SELECT TO_DATE(TO_TIMESTAMP(SUBSTR(id, -8), 'yyyyMMdd')) FROM t",
            "SELECT TO_DATE(TRY_TO_TIMESTAMP(SUBSTRING(id, -8), 'YYYYMMDD')) FROM t",
        ),
        # Snowflake REGEXP_LIKE matches the whole string; Spark RLIKE matches anywhere.
        ("SELECT * FROM t WHERE c RLIKE '[0-9]{3}'", "SELECT * FROM t WHERE REGEXP_INSTR(c, '[0-9]{3}') > 0"),
        # Spark CONCAT_WS skips NULL parts without leaving their separators.
        ("SELECT CONCAT_WS('|', a, b) FROM t", "SELECT ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(a, b), '|') FROM t"),
        ("SELECT SPLIT(s, ',') FROM t", "SELECT SPLIT(s, ',') FROM t"),
        ("SELECT SPLIT(s, '[,;]') FROM t", "SELECT SPLIT(REGEXP_REPLACE(s, '[,;]', CHR(31)), CHR(31)) FROM t"),
        ("SELECT TRY_CAST(a AS INT) FROM t", "SELECT TRY_CAST(CAST(a AS VARCHAR) AS INT) FROM t"),
        ("SELECT `order` FROM t", 'SELECT "ORDER" FROM t'),
    ],
)
def test_rewrite_rule(spark_sql, expected):
    assert sf(spark_sql) == expected


def test_lateral_view_explode_becomes_lateral_flatten():
    assert sf("SELECT a, v FROM t LATERAL VIEW EXPLODE(arr) e AS v") == (
        f"SELECT a, e.VALUE AS v FROM t, LATERAL FLATTEN(INPUT => arr) AS e{FL}"
    )


def test_lateral_view_outer_keeps_rows_without_items():
    assert sf("SELECT c.id, u.x FROM c LATERAL VIEW OUTER EXPLODE(SPLIT(c.xs, ';')) u AS x") == (
        f"SELECT c.id, u.VALUE AS x FROM c, LATERAL FLATTEN(INPUT => SPLIT(c.xs, ';'), OUTER => TRUE) AS u{FL}"
    )


def test_lateral_view_posexplode_of_json_structs():
    # v.path (a struct field of the exploded value) reads the VARIANT path p.VALUE:path.
    assert sf(
        "SELECT r.id, p.i, v.path FROM r "
        "LATERAL VIEW POSEXPLODE(FROM_JSON(r.outputs, 'array<struct<path:string>>')) p AS i, v"
    ) == (
        "SELECT r.id, p.INDEX AS i, GET_PATH(p.VALUE, 'path') AS path FROM r, "
        f"LATERAL FLATTEN(INPUT => PARSE_JSON(r.outputs)) AS p{FL}"
    )


def test_explode_in_the_select_list_is_wrapped_and_flattened():
    assert sf("SELECT id, EXPLODE(arr) AS v FROM t") == (
        "SELECT __t.id, __f.VALUE AS v FROM (SELECT id, arr AS __lakelogic_arr FROM t) AS __t, "
        f"LATERAL FLATTEN(INPUT => __t.__lakelogic_arr) AS __f{FL}"
    )


def test_explode_of_a_date_sequence_with_aggregate_bounds():
    # Every date from MIN to MAX inclusive: offsets 0..DATEDIFF, each added to the start.
    assert sf("SELECT EXPLODE(SEQUENCE(MIN(d), MAX(d), INTERVAL 7 DAYS)) AS d FROM s") == (
        "SELECT DATEADD(DAY, __f.VALUE, __t.__lakelogic_seq_start) AS d FROM (SELECT MIN(d) AS "
        "__lakelogic_seq_start, MAX(d) AS __lakelogic_seq_end FROM s) AS __t, LATERAL FLATTEN(INPUT => "
        "ARRAY_GENERATE_RANGE(0, DATEDIFF(DAY, __t.__lakelogic_seq_start, __t.__lakelogic_seq_end) + 1, 7)) "
        f"AS __f{FL}"
    )


def test_a_rule_fragment():
    assert (
        sf("comment IS NULL OR NOT comment RLIKE '(Mr|Mrs) [A-Z]'", fragment=True)
        == "comment IS NULL OR NOT REGEXP_INSTR(comment, '(Mr|Mrs) [A-Z]') > 0"
    )


def test_plain_sql_is_left_alone():
    sql = "SELECT a, SUM(b) AS s FROM t WHERE a LIKE '%x%' GROUP BY a"
    assert sf(sql) == sql


def test_sql_that_is_already_snowflake_and_not_spark_returns_none():
    assert to_snowflake("SELECT v:field::string FROM t") is None
    assert to_snowflake("SELECT FROM WHERE (") is None


def test_java_pattern_quotes_and_offsets():
    assert snowflake_format("%Y-%mstrict-%dstrict'T'%Hstrict:%Mstrict:%SstrictXXX") == 'YYYY-MM-DD"T"HH24:MI:SSTZH:TZM'
    assert snowflake_format("%b %Y %a %p") == "Mon YYYY Dy AM"


def test_untranslatable_pattern_letter_is_reported_not_guessed():
    assert to_snowflake("SELECT DATE_FORMAT(d, 'EEEE') FROM t") is None


def test_leftover_detector():
    assert "two-argument DATEDIFF" in spark_leftovers("SELECT DATEDIFF(a, b) FROM t")
    assert "LATERAL VIEW" in spark_leftovers("SELECT 1 FROM t LATERAL VIEW EXPLODE(a) e AS v")
    assert spark_leftovers("a > 1") == []


# ── The adapter translates every place contract SQL reaches Snowflake, once ──────────────


def _adapter(contract: dict):
    from lakelogic.core.models import DataContract
    from lakelogic.engines.snowflake import SnowflakeAdapter

    adapter = SnowflakeAdapter.__new__(SnowflakeAdapter)
    adapter.contract = DataContract(**contract)
    adapter.dataset_rule_results = []
    return adapter


def test_adapter_translates_filter_and_derive(monkeypatch):
    a = _adapter(
        {
            "version": "1.0",
            "info": {"title": "t"},
            "transformations": [
                {"filter": {"sql": "c RLIKE 'x'"}, "phase": "post"},
                {"derive": {"field": "d", "sql": "DATEDIFF(a, b)"}, "phase": "post"},
            ],
        }
    )
    sent = []
    monkeypatch.setattr(a, "_execute", lambda conn, sql: sent.append(sql))
    monkeypatch.setattr(a, "_create_source_alias", lambda conn, t: None)
    monkeypatch.setattr(a, "_temp_name", lambda label: "step")
    monkeypatch.setattr(a, "_get_columns", lambda conn, t: ["a", "b", "c"])
    a._apply_transformations(None, "tbl", "post")
    assert sent[0].endswith("SELECT * FROM source WHERE REGEXP_INSTR(c, 'x') > 0")
    assert '(DATEDIFF(DAY, TO_DATE(b), TO_DATE(a))) AS "D" FROM source' in sent[1]


def test_adapter_translates_transformation_sql_once(monkeypatch):
    a = _adapter(
        {
            "version": "1.0",
            "info": {"title": "t"},
            "transformations": [{"sql": "SELECT DATEDIFF(a, b) AS d FROM source", "phase": "post"}],
        }
    )
    sent = []
    monkeypatch.setattr(a, "_execute", lambda conn, sql: sent.append(sql))
    monkeypatch.setattr(a, "_create_source_alias", lambda conn, t: None)
    monkeypatch.setattr(a, "_temp_name", lambda label: "step")
    a._apply_transformations(None, "tbl", "post")
    assert sent == [
        "CREATE OR REPLACE TEMP TABLE step AS SELECT DATEDIFF(DAY, TO_DATE(b), TO_DATE(a)) AS d FROM source"
    ]


def test_adapter_translation_is_idempotent_on_its_output():
    a = _adapter({"version": "1.0", "info": {"title": "t"}})
    once = a._to_snowflake("SELECT DATEDIFF(a, b) AS d, x RLIKE 'y' AS m FROM source")
    assert a._to_snowflake(once) == once


# ── Corpus: every SQL statement in the Fabric blueprint contracts ─────────────────────────

_ROOTS = sorted(
    set(glob.glob("C:/_Personal/_SaaS/lake*-microsoft-fabric-governed-lakehouse/contracts"))
    | set(glob.glob("C:/_Personal/_SaaS/lakeride-mobility-microsoft-fabric-governed-lakehouse/contracts"))
)


def _corpus():
    import yaml

    def walk(n):
        if isinstance(n, dict):
            for k, v in n.items():
                if k == "sql" and isinstance(v, str) and v.strip():
                    yield v
                else:
                    yield from walk(v)
        elif isinstance(n, list):
            for v in n:
                yield from walk(v)

    for root in _ROOTS:
        for f in glob.glob(root + "/**/*.y*ml", recursive=True):
            try:
                doc = yaml.safe_load(Path(f).read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001 - not a contract
                continue
            for s in walk(doc):
                yield f, s


@pytest.mark.skipif(not _ROOTS, reason="blueprint contract repos are not on this machine")
def test_every_corpus_statement_translates_to_snowflake():
    from lakelogic.engines.snowflake_sql import translate

    total, failed = 0, []
    for f, s in _corpus():
        total += 1
        frag = not re.match(r"\s*(SELECT|WITH)\b", s, re.I)
        try:
            out = translate(s, fragment=frag)
            sqlglot.parse_one(f"SELECT {out}" if frag else out, read="snowflake")
            assert spark_leftovers(out) == []
        except Exception as exc:  # noqa: BLE001
            failed.append(f"{f}: {type(exc).__name__}: {exc}")
    print(f"\ncorpus: {total} statements, {total - len(failed)} translated, {len(failed)} untranslatable")
    assert total > 1000
    assert failed == [], "\n".join(failed[:20])


def test_date_trunc_of_a_string_column_is_cast_to_timestamp_like_spark():
    """LakeFreight gold_fact_vehicle_fuel_weekly: Snowflake refused DATE_TRUNC on a VARCHAR."""
    from lakelogic.engines.snowflake_sql import to_snowflake

    out = to_snowflake("SELECT DATE_TRUNC('WEEK', activity_date) AS wk FROM source")
    assert "DATE_TRUNC('WEEK', TO_TIMESTAMP(activity_date))" in out
    typed = to_snowflake("SELECT DATE_TRUNC('MONTH', TO_DATE(d)) FROM s")
    assert "TO_TIMESTAMP" not in typed


def test_posexplode_struct_field_qualified_with_the_view_name():
    """Conformance silver_alpha_order_line: ``i.col.sku`` reached Snowflake as I.COL.SKU."""
    from lakelogic.engines.snowflake_sql import to_snowflake

    out = to_snowflake(
        "SELECT o.id, i.pos + 1 AS line_no, i.col.sku AS sku, CAST(i.col.qty AS INT) AS qty FROM source o "
        "LATERAL VIEW POSEXPLODE(FROM_JSON(o.items, 'array<struct<sku:string,qty:int>>')) i AS pos, col"
    )
    assert "GET_PATH(i.VALUE, 'sku')" in out and "GET_PATH(i.VALUE, 'qty')" in out and "i.INDEX" in out
    assert "COL.SKU" not in out.upper().replace(" ", "")


def test_max_of_a_collect_set_array_is_not_sent_to_snowflakes_max():
    """Conformance gold_fact_order_summary: "Function MAX does not support ARRAY argument type"."""
    out = to_snowflake(
        "WITH skus AS (SELECT customer_id, ARRAY_SORT(COLLECT_SET(sku)) AS sku_set FROM lines GROUP BY customer_id) "
        "SELECT o.customer_id, SIZE(MAX(s.sku_set)) AS n, CONCAT_WS(',', MAX(s.sku_set)) AS skus, "
        "MAX(o.order_id) AS latest FROM orders o JOIN skus s ON o.customer_id = s.customer_id GROUP BY o.customer_id"
    )
    pick = "CAST(GET(ARRAY_AGG(s.sku_set) WITHIN GROUP (ORDER BY s.sku_set DESC NULLS LAST), 0) AS ARRAY)"
    assert f"ARRAY_SIZE({pick})" in out
    assert f"ARRAY_TO_STRING(ARRAY_COMPACT({pick}), ',')" in out
    assert "MAX(s.sku_set)" not in out and "MAX(o.order_id)" in out
    assert "ARRAY_CONSTRUCT_COMPACT" not in out
    low = to_snowflake("SELECT k, MIN(COLLECT_LIST(v)) FROM t GROUP BY k")
    assert "ORDER BY ARRAY_AGG(v)" in low and "DESC" not in low


def test_concat_ws_of_scalars_is_unchanged():
    assert "ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(a, b), '-')" in to_snowflake("SELECT CONCAT_WS('-', a, b) FROM t")
