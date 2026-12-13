"""Value formats: shapes, known formats, and the rule that checks them."""

import re

import duckdb
import pytest

from lakelogic.core import profile_findings as pf
from lakelogic.core import profile_formats as fmt
from lakelogic.core.rule_check import DuckDBExecutor, check_rules


def _columns(*specs):
    return [{"name": n, "type": t, "sensitive": s, "len_max": 20} for n, t, s in specs]


def _read(con, columns, rows):
    doc = {"row_count": rows, "columns": columns}
    rel = pf.Relation("t", lambda n: f'"{n}"', lambda sql, limit: con.execute(sql).fetchmany(limit))
    checks = pf.run_checks(rel, "t", doc, None)
    return doc, checks


@pytest.mark.parametrize(
    "value, shape", [("TEN-00042", "AAA-99999"), ("nw1 1aa", "aa9 9aa"), ("Zoë", "Aaa"), ("a.b@c.uk", "a.a@a.aa")]
)
def test_a_shape_says_what_a_value_looks_like_and_not_the_value(value, shape):
    assert fmt.shape_of(value) == shape


@pytest.mark.parametrize("shape", ["AAA-99999", "AA9 9AA", "(999) 999.99", "a", "AA/99+A"])
def test_a_shape_becomes_a_pattern_and_comes_back(shape):
    pattern = fmt.pattern_of_shape(shape)
    assert re.match(pattern, shape)
    assert "\\" not in pattern and "'" not in pattern
    assert fmt.format_of_pattern(pattern) == {"shape": shape}


@pytest.mark.parametrize("bad", ["", "TEN-99999", "9'9", "9\\9", "9" * 41])
def test_a_shape_it_cannot_check_is_refused(bad):
    with pytest.raises(ValueError):
        fmt.pattern_of_shape(bad)


def test_every_known_format_accepts_its_own_example():
    for key, f in fmt.KNOWN_FORMATS.items():
        assert re.match(f["pattern"], f["example"]), key
        assert "\\" not in f["pattern"] and "'" not in f["pattern"]
        assert fmt.format_of_pattern(f["pattern"]) == {"format": key}


@pytest.mark.parametrize("value", ["NW1 1AA", "SW1A 2AA", "M1 1AE", "nw11aa", "EC1A1BB"])
def test_uk_postcodes(value):
    assert re.match(fmt.KNOWN_FORMATS["uk_postcode"]["pattern"], value)


@pytest.mark.parametrize("value", ["NW1", "NW1  1AA", "1AA NW1", "N/A", "NW1 1AAA"])
def test_not_uk_postcodes(value):
    assert not re.match(fmt.KNOWN_FORMATS["uk_postcode"]["pattern"], value)


def test_names_say_the_format():
    assert fmt.format_for("home_postcode") == "uk_postcode"
    assert fmt.format_for("contactEmail") == "email"
    assert fmt.format_for("uprn") == "uprn"
    assert fmt.format_for("hotel_name") is None  # not "tel"
    assert fmt.format_for("area", ["AA9 9AA"]) == "uk_postcode"
    assert fmt.format_for("account", ["99999999"]) is None


def test_the_profile_counts_shapes_and_wrong_formats():
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE t AS SELECT 'TEN-' || lpad(i::varchar, 5, '0') AS ref, "
        "CASE WHEN i < 4 THEN 'unknown' WHEN i < 10 THEN NULL ELSE 'NW' || (i % 9) || ' ' || (i % 9) || 'AB' END AS postcode, "
        "'secret ' || i AS surname FROM range(200) r(i)"
    )
    cols = _columns(("ref", "VARCHAR", False), ("postcode", "VARCHAR", True), ("surname", "VARCHAR", True))
    doc, checks = _read(con, cols, 200)
    ref, postcode, surname = doc["columns"]
    assert ref["formats"]["shapes"] == [{"shape": "AAA-99999", "count": 200}]
    assert ref["formats"]["known"] is None
    # sensitive: the count of matching values and never a shape
    assert postcode["formats"]["shapes"] == []
    assert postcode["formats"]["values"] == 194
    assert postcode["formats"]["known"]["matching"] == 190
    assert postcode["formats"]["known"]["not_matching"] == 4
    assert "formats" not in surname
    assert not [e for e in checks["errors"] if "format" in e["check"]]
    found = pf.findings_for("t", doc, checks, None, None, sampled=False)
    wrong = [f for f in found if f["title"] == "postcode values in an unexpected format"]
    assert len(wrong) == 1 and wrong[0]["count"] == 4 and wrong[0]["kind"] == "potential"


def test_a_rare_shape_is_not_kept():
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE t AS SELECT CASE WHEN i < 3 THEN 'odd-' || i ELSE 'AB' || (1000 + i) END AS ref FROM range(100) r(i)"
    )
    doc, _ = _read(con, _columns(("ref", "VARCHAR", False)), 100)
    assert doc["columns"][0]["formats"]["shapes"] == [{"shape": "AA9999", "count": 97}]


def test_codes_dates_and_prose_have_no_format():
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE t AS SELECT CASE WHEN i % 2 = 0 THEN 'open' ELSE 'shut' END AS status, "
        "'2026-01-01 00:00:' || i AS created_at, 'words ' || i AS notes FROM range(50) r(i)"
    )
    doc, _ = _read(con, _columns(*((n, "VARCHAR", False) for n in ("status", "created_at", "notes"))), 50)
    assert all("formats" not in c for c in doc["columns"])


def test_a_name_that_is_wrong_about_its_values_claims_no_format():
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT 'ref ' || i AS phone FROM range(50) r(i)")
    doc, _ = _read(con, _columns(("phone", "VARCHAR", False)), 50)
    assert doc["columns"][0]["formats"]["known"] is None


def test_a_wide_table_says_what_it_did_not_read(monkeypatch):
    monkeypatch.setattr(fmt, "MAX_COLUMNS", 1)
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT 'A' || i AS a, 'B' || i AS b FROM range(50) r(i)")
    _, checks = _read(con, _columns(("a", "VARCHAR", False), ("b", "VARCHAR", False)), 50)
    assert [e["check"] for e in checks["errors"]] == ["formats of 1 more columns"]


def test_a_format_rule_is_checked_in_duckdb():
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT * FROM (VALUES ('NW1 1AA'), ('bad'), (NULL)) v(postcode)")
    p = fmt.KNOWN_FORMATS["uk_postcode"]["pattern"]
    doc = {"quality": {"row_rules": [{"name": "f", "sql": f"postcode IS NULL OR postcode RLIKE '{p}'"}]}}
    out = check_rules(DuckDBExecutor(con), "t", doc)
    assert out["errors"] == [] and out["rule_results"][0]["failed_rows"] == 1


def test_denodo_is_sent_functions_it_has():
    from lakelogic.core.denodo import to_vql

    vql = to_vql(f"SELECT {fmt.shape_sql('ref')} AS shape FROM housing.t")
    assert "TRANSLATE" not in vql and vql.count("REGEXP(") == 3
    assert "REGEXP_LIKE '^[0-9]{1,12}$'" in to_vql("SELECT COUNT(*) FROM housing.t WHERE uprn RLIKE '^[0-9]{1,12}$'")
    with pytest.raises(ValueError):
        to_vql("SELECT TRANSLATE(ref, 'AB', 'BA') FROM housing.t")
