"""Every quality rule, on data with gaps in it, gives one answer on Polars, DuckDB and Spark.

Tidy data hid three faults until 2026-12-30: an empty key in a linked table, an empty link, and
patterns or text with a backslash or an apostrophe. Each rule here says which rows it must refuse.
A new rule type belongs here too.
"""

from __future__ import annotations

from datetime import datetime as T

import polars as pl
import pytest
import yaml

from lakelogic import DataProcessor

ENGINES = ["polars", "duckdb", "spark"]
COLUMNS = {
    "id": pl.String,
    "code": pl.String,
    "qty": pl.Int64,
    "amount": pl.Float64,
    "name": pl.String,
    "order": pl.String,  # a reserved word
    "unit price": pl.Float64,  # a space
    "cust": pl.String,
    "at": pl.Datetime("us"),
    "left": pl.String,
    "right": pl.String,
}
ROWS = [
    ("01", "A", 1, 10.0, "O'Brien", "x", 1.0, "c1", T(2026, 1, 5), "k", None),
    ("02", "B", 2, 10.5, "Smith", "y", 2.0, "c2", T(2026, 2, 5), None, "k"),
    ("03", None, None, None, None, None, None, None, None, "3", "3"),
    ("04", "", 0, 0.0, "", "", 0.0, "", T(2026, 1, 1), "4", "4"),
    ("05", " ", -1, -0.01, " ", " ", -1.0, " ", T(2025, 12, 31), "5", "5"),
    ("06", "a", 3, 100.0, "OBrien", "x", 3.0, "C1", T(2026, 1, 31), "6", "6"),
    ("07", "A ", 1, 100.01, "back\\slash", "x", 1.0, "c1 ", T(2026, 2, 1), "7", "7"),
    ("08", "A\n", 1, float("nan"), "12", "x", 1.0, "nobody", T(2026, 1, 5), "8", "8"),
    ("09", "É", 2, float("inf"), "1d", "x", 1.0, "c3", T(2026, 6, 1), "9", "9"),
    ("10", "AB", 2, 1.0, "dd", "x", 1.0, "c1", None, "10", "10"),
]
EVERY = {r[0] for r in ROWS}
JAN = T(2026, 1, 1)
LINKED = {
    # A repeated key, a key with no end date, an empty key and a blank one.
    "customers": pl.DataFrame(
        {
            "cid": ["c1", "c1", "c2", None, ""],
            "start_date": [JAN] * 5,
            "end_date": [T(2026, 1, 31), T(2026, 1, 31), None, None, None],
        }
    ),
    "nobody": pl.DataFrame({"cid": []}, schema={"cid": pl.String}),
}


def refuses(*ids):
    return set(ids)


def allows(*ids):
    return EVERY - set(ids)


#: name -> (rule, the rows it must refuse)
ROW_RULES = {
    "not_null": ({"not_null": {"field": "code"}}, refuses("03")),
    "not_null_spaced_name": ({"not_null": {"field": "unit price"}}, refuses("03")),
    "accepted_text": ({"accepted_values": {"field": "code", "values": ["A", "B"]}}, allows("01", "02")),
    "accepted_number": ({"accepted_values": {"field": "qty", "values": [1, 2]}}, refuses("03", "04", "05", "06")),
    "accepted_apostrophe": ({"accepted_values": {"field": "name", "values": ["O'Brien"]}}, allows("01")),
    "accepted_backslash": ({"accepted_values": {"field": "name", "values": ["back\\slash"]}}, allows("07")),
    "accepted_reserved_name": (
        {"accepted_values": {"field": "order", "values": ["x"]}},
        refuses("02", "03", "04", "05"),
    ),
    "pattern": ({"regex_match": {"field": "code", "pattern": "^[A-Z]$"}}, allows("01", "02")),
    "pattern_backslash": ({"regex_match": {"field": "name", "pattern": r"^\d{2}$"}}, allows("08")),
    "pattern_apostrophe": ({"regex_match": {"field": "name", "pattern": "O'B"}}, allows("01")),
    "pattern_dollar_sign": ({"regex_match": {"field": "name", "pattern": r"^[$\d]+$"}}, allows("08")),
    "range": ({"range": {"field": "amount", "min": 0, "max": 100}}, refuses("03", "05", "07", "08", "09")),
    "range_exclusive": (
        {"range": {"field": "amount", "min": 0, "max": 100, "inclusive": False}},
        allows("01", "02", "10"),
    ),
    "range_dates": (
        {"range": {"field": "at", "min": "2026-01-01", "max": "2026-01-31"}},
        refuses("02", "03", "05", "07", "09", "10"),
    ),
    "link": (
        {"referential_integrity": {"field": "cust", "reference": "customers", "key": "cid"}},
        refuses("05", "06", "07", "08", "09"),
    ),
    "link_to_an_empty_table": (
        {"referential_integrity": {"field": "cust", "reference": "nobody", "key": "cid"}},
        allows("03"),
    ),
    "lifecycle": (
        {
            "lifecycle_window": {
                "event_ts": "at",
                "event_key": "cust",
                "reference": "customers",
                "reference_key": "cid",
            }
        },
        allows("01", "02", "04"),
    ),
    "sql_and": ({"sql": "amount >= 0 AND qty > 0"}, refuses("03", "04", "05")),
    "sql_not_in": ({"sql": "code NOT IN ('A', 'B')"}, refuses("01", "02", "03")),
    "sql_case": ({"sql": "CASE WHEN code = 'A' THEN qty = 2 ELSE TRUE END"}, refuses("01")),
    "sql_trim": ({"sql": "LENGTH(TRIM(code)) > 0"}, refuses("03", "04", "05")),
}

#: name -> (rule, passes on ROWS, passes on no rows at all)
DATASET_RULES = {
    "unique": ({"unique": {"field": "id"}}, True, True),
    "unique_repeated": ({"unique": {"field": "order"}}, False, True),
    "unique_pair_with_gaps": ({"unique": {"columns": ["left", "right"]}}, True, True),
    "gaps_at_the_limit": ({"null_ratio": {"field": "code", "max": 0.1}}, True, True),
    "gaps_over_the_limit": ({"null_ratio": {"field": "code", "max": 0.05}}, False, True),
    "no_gaps_allowed": ({"null_ratio": {"field": "code", "max": 0}}, False, True),
    "row_count": ({"row_count_between": {"min": 10, "max": 10}}, True, False),
    "sql_total": ({"sql": "SELECT SUM(qty) FROM {dataset}", "must_be_greater_than": 0}, True, False),
    "sql_bad_rows": ({"sql": "SELECT COUNT(*) FROM {dataset} WHERE qty < 0", "must_be_less_than": 1}, False, True),
}

#: A fault found here and not fixed yet: rule -> the engines that get it wrong. Empty is the goal.
KNOWN: dict[str, list[str]] = {}


#: Limits stated on a field itself, set by the test that needs them.
FIELD_LIMITS: dict[str, dict] = {}


def _named(name, rule):
    if "sql" in rule:
        return {"name": name, **rule}
    kind = next(iter(rule))
    return {kind: {**rule[kind], "name": name}}


def _cases(rules, suffix=""):
    for engine in ENGINES:
        for name in rules:
            wrong = engine in KNOWN.get(name + suffix, [])
            marks = [pytest.mark.xfail(strict=True, reason="known fault, see KNOWN")] if wrong else []
            yield pytest.param(engine, name, marks=marks, id=f"{engine}-{name}")


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def _run(engine, folder, request, frame, **quality):
    kinds = {pl.Int64: "integer", pl.Float64: "double", pl.String: "string"}
    links = []
    for name, linked in LINKED.items():
        path = folder / f"{name}.parquet"
        linked.write_parquet(path)
        links.append({"name": name, "path": path.as_posix(), "type": "parquet"})
    contract = {
        "version": "1.0.0",
        "dataset": "messy",
        "info": {"title": "Messy", "table_name": "messy", "target_layer": "silver"},
        "model": {
            "fields": [
                {"name": c, "type": kinds.get(t, "timestamp"), **FIELD_LIMITS.get(c, {})} for c, t in COLUMNS.items()
            ]
        },
        "links": links,
        "quality": quality,
    }
    path = folder / "messy.yaml"
    path.write_text(yaml.safe_dump(contract, allow_unicode=True), encoding="utf-8")
    source = frame
    if engine == "spark":
        frame.write_parquet(folder / "messy.parquet")
        source = request.getfixturevalue("spark").read.parquet((folder / "messy.parquet").as_posix())
    processor = DataProcessor(contract=str(path), engine=engine)
    result = processor.run(source)
    bad = result.bad
    if engine == "spark":
        refused = {r["id"] for r in bad.select("id").collect()}
    else:
        refused = set((bad.pl() if hasattr(bad, "pl") else bad)["id"].to_list())
    return refused, {r["name"]: r["passed"] for r in processor.adapter.dataset_rule_results}


@pytest.fixture
def frame():
    return pl.DataFrame(ROWS, schema=COLUMNS, orient="row")


@pytest.mark.parametrize("engine, name", _cases(ROW_RULES))
def test_a_row_rule_refuses_the_same_rows_on_every_engine(engine, name, tmp_path, request, frame):
    rule, expected = ROW_RULES[name]
    refused, _ = _run(engine, tmp_path, request, frame, row_rules=[_named(name, rule)])
    assert refused == expected


@pytest.mark.parametrize("engine, name", _cases(DATASET_RULES))
def test_a_dataset_rule_gives_the_same_verdict_on_every_engine(engine, name, tmp_path, request, frame):
    rule, passes, _ = DATASET_RULES[name]
    _, verdicts = _run(engine, tmp_path, request, frame, dataset_rules=[_named(name, rule)])
    assert verdicts == {name: passes}


@pytest.mark.parametrize("engine, name", _cases(DATASET_RULES, "-empty"))
def test_a_dataset_rule_on_a_batch_with_no_rows(engine, name, tmp_path, request, frame):
    rule, _, passes = DATASET_RULES[name]
    _, verdicts = _run(engine, tmp_path, request, frame.head(0), dataset_rules=[_named(name, rule)])
    assert verdicts == {name: passes}


@pytest.mark.parametrize("engine", ENGINES)
def test_limits_written_on_the_field_read_text_the_same_way(engine, tmp_path, request, frame, monkeypatch):
    fields = {"name": {"accepted_values": ["O'Brien", "back\\slash"]}}
    monkeypatch.setitem(globals(), "FIELD_LIMITS", fields)
    refused, _ = _run(engine, tmp_path, request, frame)
    assert refused == allows("01", "07")


def test_a_rule_people_write_is_still_read_as_spark_sql(tmp_path, request, frame):
    rule = {"name": "two_digits", "sql": r"name RLIKE '^\\d{2}$'"}
    for engine in ("polars", "duckdb"):
        assert _run(engine, tmp_path, request, frame, row_rules=[rule])[0] == allows("08")


def _sent(adapter_name, monkeypatch, quality, fields):
    """The rule SQL a cloud engine would send, one parsed expression per row rule."""
    import importlib

    import sqlglot
    from sqlglot import exp

    from lakelogic.core.models import DataContract

    module = importlib.import_module(f"lakelogic.engines.{adapter_name}")
    adapter = getattr(module, {"snowflake": "SnowflakeAdapter", "bigquery": "BigQueryAdapter"}[adapter_name])
    engine = adapter(DataContract(dataset="t", version="1.0.0", model={"fields": fields}, quality=quality))
    sent = []
    monkeypatch.setattr(engine, "_execute", lambda conn, sql, *a, **k: sent.append(sql))
    engine._apply_row_rules(None, "t", [])
    tree = sqlglot.parse_one(sent[-1], read=adapter_name)
    # Each rule is sent twice: once for its message and once for its category.
    return list({c.this.sql(adapter_name): c.this for c in tree.find_all(exp.Coalesce)}.values())


@pytest.mark.parametrize("engine", ["snowflake", "bigquery"])
def test_a_cloud_engine_checks_the_column_and_keeps_the_text(engine, monkeypatch):
    """On Snowflake every built rule compared the word "NAME", never the column: `required: true`
    always passed and `accepted_values` refused every row."""
    from sqlglot import exp

    rules = [
        {"accepted_values": {"field": "name", "values": ["O'Brien", "back\\slash"]}},
        {"range": {"field": "name", "min": "2026-01-01"}},
        {"regex_match": {"field": "name", "pattern": r"^\d{2}$"}},
        {"regex_match": {"field": "name", "pattern": "O'B"}},
        {"name": "written", "sql": r"name RLIKE '^\\d{3}$'"},
    ]
    fields = [{"name": "name", "type": "string", "required": True}]
    found = _sent(engine, monkeypatch, {"row_rules": rules}, fields)
    texts = []
    for expression in found:
        columns = {c.name.lower() for c in expression.find_all(exp.Column)}
        assert columns == {"name"}, expression.sql(engine)
        texts.append([t.this for t in expression.find_all(exp.Literal, exp.RawString) if t.is_string])
    assert len(found) == 6, "the required check and the five rules"
    for expected in (
        ["O'Brien", "back\\slash"],
        ["2026-01-01"],
        [r"^\d{2}$"],
        ["O'B"],
        [r"^\d{3}$"],
        [],
    ):
        assert expected in texts, texts
