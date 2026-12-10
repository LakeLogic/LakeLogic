"""Spark SQL that ran wrong (or not at all) on the polars and duckdb engines, found by the LakeConform
conformance sector (tests/conformance_blueprint in the SaaS repo, expected.yaml known_core_gaps).
Spark is the reference: every expected value here is what PySpark returns."""

from datetime import datetime

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.engines.duckdb_sql import (
    duckdb_candidates,
    needs_spark_translation,
    spark_to_duckdb,
    unescape_spark_literals,
)


def _run(engine, rows, fields, *, sql=None, rules=None, transformations=None, links=None):
    contract = {
        "version": "1.0.0",
        "info": {"title": "T", "table_name": "t"},
        "model": {"fields": fields},
        "transformations": transformations or ([{"phase": "pre", "sql": sql}] if sql else []),
    }
    if rules:
        contract["quality"] = {"row_rules": rules}
    if links:
        contract["links"] = links
    out = DataProcessor(engine=engine, contract=contract).run(rows)
    return out.good, out.bad


# ── 1. duckdb: row rules were never translated from Spark SQL ─────────────────────────────────


def test_duckdb_rlike_row_rule_runs():
    """`x RLIKE '...'` went to DuckDB raw: `syntax error at or near "RLIKE"` failed the table."""
    rows = pl.DataFrame({"id": ["a", "b"], "code": ["AB12", "nope"]})
    good, bad = _run(
        "duckdb",
        rows,
        [{"name": "id", "type": "string"}, {"name": "code", "type": "string"}],
        rules=[{"name": "code_shape", "sql": "code RLIKE '^[A-Z]{2}[0-9]{2}$'"}],
    )
    assert good["id"].to_list() == ["a"]
    assert bad["id"].to_list() == ["b"]


# ── 2. REGEXP_REPLACE replaced the first match only on DuckDB ─────────────────────────────────


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_regexp_replace_replaces_every_match(engine):
    rows = pl.DataFrame({"iban": ["FR14 2004 1010 0505"]})
    good, _ = _run(
        engine,
        rows,
        [{"name": "iban", "type": "string"}],
        sql="SELECT REGEXP_REPLACE(iban, ' ', '') AS iban FROM source",
    )
    assert good["iban"].to_list() == ["FR14200410100505"]


def test_regexp_replace_is_translated_first():
    assert needs_spark_translation("SELECT REGEXP_REPLACE(a, ' ', '') FROM t")
    assert duckdb_candidates("SELECT REGEXP_REPLACE(a, ' ', '') FROM t")[0].endswith("'g') FROM t")


# ── 3. '\\d' in a Spark string literal is the regex \d ────────────────────────────────────────


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_backslash_escaped_regex_rule_matches(engine):
    rows = pl.DataFrame({"device_id": ["DEV-001", "DEV-1x"]})
    good, bad = _run(
        engine,
        rows,
        [{"name": "device_id", "type": "string"}],
        rules=[{"name": "device_shape", "sql": r"device_id RLIKE '^DEV-\\d{3}$'"}],
    )
    assert good["device_id"].to_list() == ["DEV-001"]
    assert bad["device_id"].to_list() == ["DEV-1x"]


def test_unescape_spark_literals():
    assert unescape_spark_literals(r"x RLIKE '^\\d+\\.\\d$'") == r"x RLIKE '^\d+\.\d$'"
    assert unescape_spark_literals(r"y = 'it\'s'") == "y = 'it''s'"
    assert unescape_spark_literals(r"z LIKE 'a\_b'") == r"z LIKE 'a\_b'"  # LIKE escapes stay
    assert unescape_spark_literals("w = 'a''b' AND \"c\\d\" = 1") == "w = 'a''b' AND \"c\\d\" = 1"


# ── 4. FROM_JSON with a DDL schema, LATERAL VIEW POSEXPLODE ──────────────────────────────────

_ORDER_SQL = (
    "SELECT o.order_id, i.pos AS line_no, i.col.sku AS sku, CAST(i.col.qty AS INT) AS qty "
    "FROM source o LATERAL VIEW POSEXPLODE(FROM_JSON(o.items, "
    "'array<struct<sku:string,qty:int,unit_price:double>>')) i AS pos, col"
)


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_from_json_ddl_and_lateral_view_posexplode(engine):
    rows = pl.DataFrame(
        {
            "order_id": ["O1", "O2", "O3"],
            "items": ['[{"sku":"A","qty":2,"unit_price":1.5},{"sku":"B","qty":1,"unit_price":3}]', "[]", "{bad"],
        }
    )
    good, _ = _run(
        engine,
        rows,
        [
            {"name": "order_id", "type": "string"},
            {"name": "line_no", "type": "integer"},
            {"name": "sku", "type": "string"},
            {"name": "qty", "type": "integer"},
        ],
        sql=_ORDER_SQL,
    )
    got = sorted(good.select("order_id", "line_no", "sku", "qty").rows())
    # Spark: an empty array and malformed JSON (NULL) produce no rows; pos is 0-based.
    assert got == [("O1", 0, "A", 2), ("O1", 1, "B", 1)]


def test_from_json_structure_and_outer_explode_translation():
    t = spark_to_duckdb("SELECT FROM_JSON(j, 'array<struct<a:string,b:int>>') AS x FROM t")
    assert "json_valid" in t.lower() and "[{\"a\": " in t
    t = spark_to_duckdb("SELECT e.c FROM t LATERAL VIEW OUTER EXPLODE(t.arr) e AS c")
    assert "LEFT JOIN" in t and 'AS "e" ON TRUE' in t


# ── 5. the polars -> DuckDB fallback skipped table links ────────────────────────────────────


def test_duckdb_fallback_registers_table_links(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", tmp_path.as_posix())
    pl.DataFrame({"zone_id": [1, 2], "zone": ["north", "south"]}).write_delta(
        (tmp_path / "cat" / "silver" / "dim_zone").as_posix()
    )
    rows = pl.DataFrame({"trip_id": ["T1", "T2"], "zone_id": [1, 2], "code": ["Z-11", "Z-22"]})
    # REGEXP_EXTRACT is not polars SQL, so this runs in the DuckDB fallback.
    good, _ = _run(
        "polars",
        rows,
        [{"name": "trip_id", "type": "string"}, {"name": "zone", "type": "string"}, {"name": "n", "type": "string"}],
        sql=(
            "SELECT s.trip_id, z.zone, REGEXP_EXTRACT(s.code, 'Z-([0-9]+)', 1) AS n "
            "FROM source s JOIN dim_zone z ON s.zone_id = z.zone_id"
        ),
        links=[{"name": "dim_zone", "path": "table:cat.silver.dim_zone", "type": "table"}],
    )
    assert sorted(good.select("trip_id", "zone", "n").rows()) == [("T1", "north", "11"), ("T2", "south", "22")]


# ── 6 & 7. the polars cast step: string -> boolean, string -> timestamp ───────────────────────


def test_polars_cast_step_string_to_boolean():
    rows = pl.DataFrame({"id": list("abcdefg"), "passed": ["true", "FALSE", " yes", "n", "1", "0", "maybe"]})
    good, _ = _run(
        "polars",
        rows,
        [{"name": "id", "type": "string"}, {"name": "passed", "type": "boolean"}],
        transformations=[{"phase": "pre", "cast": {"columns": {"passed": "boolean"}}}],
    )
    got = dict(good.select("id", "passed").rows())
    assert got == {"a": True, "b": False, "c": True, "d": False, "e": True, "f": False, "g": None}


def test_polars_cast_step_string_to_timestamp_with_space():
    rows = pl.DataFrame({"id": ["a", "b", "c"], "ts": ["2026-12-01 08:30:00", "2026-12-01T09:00:00.5", "junk"]})
    good, _ = _run(
        "polars",
        rows,
        [{"name": "id", "type": "string"}, {"name": "ts", "type": "timestamp"}],
        transformations=[{"phase": "pre", "cast": {"columns": {"ts": "timestamp"}}}],
    )
    got = {k: (v.replace(tzinfo=None) if v else v) for k, v in good.select("id", "ts").rows()}
    assert got == {"a": datetime(2026, 12, 1, 8, 30), "b": datetime(2026, 12, 1, 9, 0, 0, 500000), "c": None}


def test_duckdb_engine_reads_local_table_links(tmp_path, monkeypatch):
    """The duckdb engine skipped every `table:` link on a local run (LAKELOGIC_TABLE_ROOT)."""
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", tmp_path.as_posix())
    pl.DataFrame({"zone_id": [1, 2], "zone": ["north", "south"]}).write_delta(
        (tmp_path / "cat" / "silver" / "dim_zone").as_posix()
    )
    rows = pl.DataFrame({"trip_id": ["T1", "T2"], "zone_id": [1, 2]})
    good, _ = _run(
        "duckdb",
        rows,
        [{"name": "trip_id", "type": "string"}, {"name": "zone", "type": "string"}],
        sql="SELECT s.trip_id, z.zone FROM source s JOIN dim_zone z ON s.zone_id = z.zone_id",
        links=[{"name": "dim_zone", "path": "table:cat.silver.dim_zone", "type": "table"}],
    )
    assert sorted(good.select("trip_id", "zone").rows()) == [("T1", "north"), ("T2", "south")]
