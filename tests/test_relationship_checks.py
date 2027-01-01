"""Checks that follow from an agreed relationship: the shop data of docs/cli.md, on each engine."""

import json
from datetime import datetime, timedelta, timezone

import duckdb
import polars as pl
import pytest
import yaml
from typer.testing import CliRunner

from lakelogic.core import relationship_checks as rc
from lakelogic.core.changes import Changes
from lakelogic.core.rule_check import DuckDBExecutor, SnowflakeExecutor

REL = {
    "from": "Order",
    "verb": "includes",
    "to": "Order line",
    "cardinality": "one_to_many",
    "at_least_one": True,
    "join": {
        "from": {"dataset": "silver_orders", "column": "order_id"},
        "to": {"dataset": "silver_order_lines", "column": "order_id"},
    },
    "checks": ["to_exists", "from_has_one"],
}
TABLES = {"from": "silver_orders", "to": "silver_order_lines"}
#: 101 has two lines, 102 has none, line 9 is for an order that does not exist, line 10 for none at
#: all; order 101 is there twice and one order has no number.
ORDERS = pl.DataFrame({"order_id": [101, 101, 102, None]}, schema={"order_id": pl.Int64})
LINES = pl.DataFrame({"line_id": [1, 2, 9, 10], "order_id": [101, 101, 999, None]})
NO_LINES = LINES.clear()


def duck(orders, lines):
    con = duckdb.connect()
    con.register("silver_orders", orders.to_arrow())
    con.register("silver_order_lines", lines.to_arrow())
    return DuckDBExecutor(con)


def polars(orders, lines):
    return rc.PolarsExecutor({"silver_orders": orders, "silver_order_lines": lines})


engines = pytest.mark.parametrize("engine", [duck, polars])


def answers(got):
    return {r["check"]: (r["status"], r["checked"], r["failed"]) for r in got["results"]}


@engines
def test_finds_the_order_with_no_lines_and_the_line_with_no_order(engine):
    got = rc.check_relationship(REL, engine(ORDERS, LINES), TABLES)
    # The line with no order number is not a line of a missing order, so it is not judged.
    assert answers(got) == {"to_exists": ("failed", 3, 1), "from_has_one": ("failed", 2, 1)}
    assert got["status"] == "failed"


@engines
def test_an_empty_table_is_said_and_never_passes(engine):
    got = rc.check_relationship(REL, engine(ORDERS, NO_LINES), TABLES)
    assert answers(got) == {"to_exists": ("could_not_run", 0, None), "from_has_one": ("could_not_run", 2, None)}
    assert got["results"][0]["reason"] == "There is no Order line to check"
    assert got["results"][1]["reason"] == "There is no Order line to compare with: its dataset is empty"


@engines
def test_every_record_wrong_is_still_a_failure_when_the_other_side_has_rows(engine):
    lost = LINES.filter(pl.col("order_id") == 999)
    got = rc.check_relationship(REL, engine(ORDERS, lost), TABLES)
    assert answers(got) == {"to_exists": ("failed", 1, 1), "from_has_one": ("failed", 2, 2)}
    gone = rc.check_relationship(REL, engine(ORDERS.clear(), LINES), TABLES)
    assert answers(gone)["to_exists"] == ("could_not_run", 3, None)


@engines
def test_good_data_passes_and_one_to_one_counts_repeats(engine):
    good = LINES.filter(pl.col("order_id") == 101)
    one = {**REL, "cardinality": "one_to_one", "checks": ["to_exists", "from_has_one", "only_one"]}
    got = rc.check_relationship(one, engine(ORDERS.filter(pl.col("order_id") == 101), good), TABLES)
    assert answers(got) == {
        "to_exists": ("passed", 2, 0),
        "from_has_one": ("passed", 1, 0),
        "only_one": ("failed", 1, 1),
    }


KEY = ["policy_id", "version_no"]
VERSIONS = pl.DataFrame({"policy_id": [1, 1, 2, 3], "version_no": [1, 2, 1, 1]})
#: Policy 1 has one premium for each version. (2, 9) is for a version that does not exist, (3, 1) is
#: there twice and one premium does not say its version.
PREMIUMS = pl.DataFrame({"policy_id": [1, 1, 2, 3, 3, 2], "version_no": [1, 2, 9, 1, 1, None]})
WHOLE = {
    "from": "Policy version",
    "verb": "is priced by",
    "to": "Premium",
    "cardinality": "one_to_one",
    "at_least_one": True,
    "join": {
        "from": {"dataset": "silver_orders", "column": KEY},
        "to": {"dataset": "silver_order_lines", "column": KEY},
    },
    "checks": ["to_exists", "from_has_one", "only_one"],
}


@engines
def test_a_key_of_several_columns_is_matched_as_a_whole(engine):
    got = rc.check_relationship(WHOLE, engine(VERSIONS, PREMIUMS), TABLES)
    assert answers(got) == {
        "to_exists": ("failed", 5, 1),
        "from_has_one": ("failed", 4, 1),
        "only_one": ("failed", 4, 1),
    }
    # On part of the key, policy 1 is wrongly blamed for its two versions.
    part = {s: {**WHOLE["join"][s], "column": "policy_id"} for s in ("from", "to")}
    got = rc.check_relationship({**WHOLE, "join": part}, engine(VERSIONS, PREMIUMS), TABLES)
    assert answers(got)["only_one"] == ("failed", 3, 3)


def test_the_query_for_a_key_of_several_columns_shows_all_of_it():
    con = duck(VERSIONS, PREMIUMS).con
    found = {c: con.execute(rc.failing_keys_sql(WHOLE, c, TABLES)).fetchall() for c in rc.CHECKS}
    assert found == {"to_exists": [(2, 9)], "from_has_one": [(2, 1)], "only_one": [(3, 1)]}


def test_both_sides_need_the_same_number_of_columns():
    ends = {**WHOLE["join"], "to": {"dataset": "silver_order_lines", "column": "policy_id"}}
    assert rc.join_of({**WHOLE, "join": ends}) is None


def test_the_whole_key_is_suggested_when_the_other_side_holds_it():
    def doc(name, entity, key, *fields):
        fields = [{"name": f} for f in fields]
        return {"dataset": name, "entity": entity, "primary_key": key, "model": {"fields": fields}}

    versions = doc("silver_policy_version", "Policy version", KEY, *KEY)
    premium = doc("gold_fact_premium", "Premium", ["transaction_id"], "transaction_id", *KEY)
    old = {**WHOLE, "join": None, "x-columns": {"Policy version": "policy_id", "Premium": "policy_id"}}
    ends = rc.possible_ends(old, [versions, premium])
    assert [e["column"] for e in ends["to"]] == [KEY, "policy_id"]
    assert rc.best_join(ends) == {
        "from": {"dataset": "silver_policy_version", "column": KEY},
        "to": {"dataset": "gold_fact_premium", "column": KEY},
    }
    # The other side does not say the version: only the shared column can join.
    premium["model"]["fields"].pop()
    assert rc.best_join(rc.possible_ends(old, [versions, premium]))["to"]["column"] == "policy_id"


def test_a_rule_on_part_of_the_key_is_not_the_same_check():
    link = {"referential_integrity": {"field": "policy_id", "reference": "silver_orders", "key": "policy_id"}}
    doc = {"dataset": "silver_order_lines", "quality": {"row_rules": [link], "dataset_rules": [{"unique": KEY[::-1]}]}}
    assert set(rc.already_checked(WHOLE, [doc])["checked"]) == {"only_one"}


@engines
def test_a_history_table_is_read_as_it_is_today(engine):
    lines = pl.DataFrame({"order_id": [101, 101], "is_current": [False, True]})
    doc = {"to": {"materialization": {"strategy": "scd2"}}}
    one = {**REL, "cardinality": "one_to_one", "checks": ["only_one"]}
    ex = engine(ORDERS, lines)
    assert rc.check_relationship(one, ex, TABLES, docs=doc)["status"] == "passed"
    assert rc.check_relationship(one, ex, TABLES)["status"] == "failed"


def test_failing_keys_are_found_by_the_query_a_person_runs():
    con = duck(ORDERS, LINES).con
    assert con.execute(rc.failing_keys_sql(REL, "to_exists", TABLES)).fetchall() == [(999,)]
    assert con.execute(rc.failing_keys_sql(REL, "from_has_one", TABLES)).fetchall() == [(102,)]


def test_the_sql_can_be_read_on_other_platforms():
    import sqlglot

    from lakelogic.core.cloud_sql import _Translated  # noqa: F401 - the module exists for BigQuery and Athena

    for check in rc.CHECKS:
        sql = rc.check_sql(REL, check, TABLES)
        assert "silver_orders" in SnowflakeExecutor.translate(sql) or check == "only_one"
        for dialect in ("spark", "bigquery", "tsql", "postgres"):
            sqlglot.transpile(sql, read="spark", write=dialect)


def test_one_check_that_cannot_run_does_not_hide_the_other():
    con = duckdb.connect()
    con.register("silver_order_lines", LINES.to_arrow())
    one = {**REL, "cardinality": "one_to_one", "checks": ["to_exists", "only_one"]}
    got = rc.check_relationship(one, DuckDBExecutor(con), TABLES)
    assert [r["status"] for r in got["results"]] == ["could_not_run", "failed"]
    assert "silver_orders" in got["results"][0]["reason"]


@pytest.fixture
def spark_session():
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()  # tests/conftest.py starts it
    if session is None:
        pytest.skip("Spark did not start")
    return session


def test_the_same_answers_on_spark(spark_session):
    from lakelogic.core.rule_check import SparkExecutor

    for frame, name in ((ORDERS, "silver_orders"), (LINES, "silver_order_lines")):
        # Written as SQL: a frame made from Python rows needs a Python worker, which a busy laptop loses.
        rows = ", ".join("(" + ", ".join("NULL" if v is None else str(v) for v in r) + ")" for r in frame.rows())
        made = f"SELECT * FROM VALUES {rows} AS t({', '.join(frame.columns)})"
        spark_session.sql(made).createOrReplaceTempView(name)
    ex = SparkExecutor(spark_session)
    got = rc.check_relationship(REL, ex, TABLES)
    assert answers(got) == {"to_exists": ("failed", 3, 1), "from_has_one": ("failed", 2, 1)}
    assert [r[0] for r in spark_session.sql(rc.failing_keys_sql(REL, "to_exists", TABLES)).collect()] == [999]
    spark_session.sql("SELECT * FROM silver_order_lines WHERE 1 = 0").createOrReplaceTempView("no_lines")
    empty = rc.check_relationship(REL, ex, {**TABLES, "to": "no_lines"})
    assert answers(empty) == {"to_exists": ("could_not_run", 0, None), "from_has_one": ("could_not_run", 2, None)}


# ── What to suggest, and what is checked already ──────────────────────────────


def test_suggestions_follow_from_the_statement():
    said = {k: v for k, v in REL.items() if k != "checks"}
    assert rc.suggested(said) == ["to_exists", "from_has_one"]
    assert rc.suggested({**said, "at_least_one": None}) == ["to_exists"]
    assert rc.suggested({**said, "cardinality": "one_to_one", "at_least_one": False}) == ["to_exists", "only_one"]
    for card in ("many_to_many", "many_to_one", "unknown", None):
        assert rc.suggested({**said, "cardinality": card}) == []


def contract(name, entity="", rules=(), links=(), **more):
    return {
        "info": {"table_name": name, "target_layer": name.split("_")[0]},
        "entity": entity,
        "model": {"fields": [{"name": "order_id"}, {"name": "line_id"}]},
        "quality": {"row_rules": list(rules)},
        "links": list(links),
        **more,
    }


LINK_RULE = {"referential_integrity": {"field": "order_id", "reference": "orders", "key": "order_id"}}
LINKS = [{"name": "orders", "table": "shop.silver_orders", "type": "table"}]


def test_a_link_rule_already_there_is_not_suggested_again():
    said = {**REL, "checks": []}
    lines = contract("silver_order_lines", rules=[LINK_RULE], links=LINKS)
    got = rc.status_of(said, [contract("silver_orders"), lines])
    assert [(c["check"], c["state"]) for c in got["checks"]] == [
        ("to_exists", "in_contract"),
        ("from_has_one", "suggested"),
    ]
    assert got["status"] == "partly_checked"
    assert got["checks"][0]["rule"] == {"dataset": "silver_order_lines", "rule": "order_id_referential_integrity"}
    # The same rule on another column says nothing about this relationship.
    other = {"referential_integrity": {"field": "line_id", "reference": "orders", "key": "order_id"}}
    assert rc.status_of(said, [contract("silver_order_lines", rules=[other], links=LINKS)])["status"] == "not_checked"


def test_custom_sql_naming_both_is_shown_and_not_counted():
    rule = {"name": "has_order", "sql": "order_id IN (SELECT order_id FROM silver_orders)"}
    got = rc.status_of({**REL, "checks": []}, [contract("silver_order_lines", rules=[rule])])
    assert got["status"] == "not_checked"
    assert got["maybe"] == [{"dataset": "silver_order_lines", "rule": "has_order", "sql": rule["sql"]}]


def test_a_rule_that_says_the_opposite_is_shown():
    lines = contract("silver_order_lines")
    lines["quality"] = {"dataset_rules": [{"unique": "order_id"}]}
    assert rc.status_of({**REL, "checks": []}, [lines])["disagrees"][0]["dataset"] == "silver_order_lines"
    one = rc.status_of({**REL, "checks": [], "cardinality": "one_to_one"}, [lines])
    assert not one["disagrees"] and one["checks"][-1]["state"] == "in_contract"


def test_approved_checks_make_it_checked():
    assert rc.status_of(REL)["status"] == "checked"
    assert rc.status_of({**REL, "checks": ["to_exists"]})["status"] == "partly_checked"
    assert rc.status_of({**REL, "checks": [], "cardinality": "many_to_many"})["status"] == "nothing_to_check"


def test_datasets_offered_for_each_side_silver_first():
    docs = [
        contract("gold_dim_order", "Order"),
        contract("silver_orders", "order"),
        contract("silver_order_lines", "Order line"),
        contract("silver_customers", "Customer"),
    ]
    old = {"from": "Order", "to": "Order line", "x-columns": {"Order": "order_id", "Order line": "order_id"}}
    got = rc.possible_ends(old, docs)
    assert [e["dataset"] for e in got["from"]] == ["silver_orders", "gold_dim_order"]
    assert got["to"] == [{"dataset": "silver_order_lines", "column": "order_id", "layer": "silver"}]
    # With no column stated, one both sides have.
    assert rc.possible_ends({"from": "Order", "to": "Order line"}, docs)["to"][0]["column"] == "order_id"


def test_the_dataset_that_is_the_concept_comes_before_one_that_mentions_it():
    trips = {**contract("silver_trip_completed", "Trip"), "primary_key": ["trip_id"]}
    cancelled = {**contract("silver_trip_cancellations", "Trip"), "primary_key": ["cancellation_id"]}
    pings = {**contract("silver_driver_telemetry", "Trip"), "primary_key": ["ping_id"]}
    rel = {"from": "Customer", "to": "Trip", "x-columns": {"Customer": "customer_id", "Trip": "customer_id"}}
    for d in (trips, cancelled, pings):
        d["model"] = {"fields": [{"name": "customer_id"}]}
    got = rc.possible_ends(rel, [pings, cancelled, trips])["to"]
    assert [e["dataset"] for e in got] == [
        "silver_trip_completed",
        "silver_trip_cancellations",
        "silver_driver_telemetry",
    ]


def test_the_business_map_says_which_contracts_hold_a_concept():
    docs = [contract("silver_orders"), contract("silver_order_lines"), contract("silver_customers")]
    entities = [
        {"name": "Order", "contracts": [{"name": "silver_orders"}], "held_in": ["silver_customers"]},
        {"name": "Order line", "contracts": [], "held_in": ["silver_order_lines"]},
    ]
    got = rc.possible_ends({"from": "Order", "to": "Order line"}, docs, entities)
    assert [[e["dataset"] for e in got[s]] for s in ("from", "to")] == [["silver_orders"], ["silver_order_lines"]]


# ── After both have loaded ────────────────────────────────────────────────────


class Loaded(Changes):
    kind = "test"

    def __init__(self, version):
        self.version = version

    def state(self):
        return None if self.version is None else {"v": self.version}

    def since(self, last, now):
        return {"scope": "skip" if last["v"] == now["v"] else "changed", "reason": ""}


def test_waits_until_both_sides_have_loaded():
    ex, t = duck(ORDERS, LINES), datetime(2026, 12, 30, 9, tzinfo=timezone.utc)

    def run(orders, lines, last, at):
        ways = {"from": [Loaded(orders)], "to": [Loaded(lines)]}
        return rc.check_relationship(REL, ex, TABLES, ways=ways, last=last, now=at)

    first = json.loads(json.dumps(run(1, 1, None, t)))  # as a store keeps it
    assert first["status"] == "failed"
    waiting = run(2, 1, first, t + timedelta(hours=1))
    assert waiting["status"] == "waiting" and waiting["reason"] == "Waiting for Order line"
    assert all(r["status"] == "waiting" and r["failed"] is None for r in waiting["results"])
    assert waiting["previous"] == first["results"]
    still = run(2, 1, waiting, t + timedelta(hours=5))
    assert still["waiting_since"] == waiting["waiting_since"] and still["previous"] == first["results"]
    done = run(2, 2, still, t + timedelta(hours=6))
    assert done["status"] == "failed" and done["waiting_since"] is None and "previous" not in done
    # Nothing new: the last answer still holds, and says when it was found.
    kept = run(2, 2, done, t + timedelta(hours=9))
    assert kept["results"] == done["results"] and kept["checked_at"] == done["checked_at"]
    # A side that rarely changes does not hold the check back for ever.
    assert run(2, 1, waiting, t + timedelta(hours=26))["status"] == "failed"
    # Another question is not answered by the last result.
    fewer = {**REL, "checks": ["to_exists"]}
    ways = {"from": [Loaded(2)], "to": [Loaded(2)]}
    assert len(rc.check_relationship(fewer, ex, TABLES, ways=ways, last=done)["results"]) == 1


def test_a_platform_that_cannot_say_never_holds_a_check_back():
    ways = {"from": [Loaded(None)], "to": [Loaded(1)]}
    first = rc.check_relationship(REL, duck(ORDERS, LINES), TABLES, ways=ways)
    assert rc.check_relationship(REL, duck(ORDERS, LINES), TABLES, ways=ways, last=first)["status"] == "failed"


# ── The command ───────────────────────────────────────────────────────────────


def test_command_reports_and_fails(tmp_path):
    from lakelogic.cli.main import app

    folder = tmp_path / "contracts" / "shop"
    folder.mkdir(parents=True)
    (folder / "_domain.yaml").write_text(yaml.safe_dump({"domain": "shop", "relationships": [REL]}), encoding="utf-8")
    ORDERS.write_parquet(tmp_path / "orders.parquet")
    LINES.write_csv(tmp_path / "lines.csv")
    args = ["check-relationships", str(tmp_path / "contracts"), "-t", f"silver_orders={tmp_path / 'orders.parquet'}"]
    lines = ["-t", f"silver_order_lines={tmp_path / 'lines.csv'}"]
    got = CliRunner().invoke(app, args + lines)
    assert got.exit_code == 1, got.output
    assert "Every Order line belongs to a real Order (1 of 3 do not)" in got.output
    assert "Every Order has at least one Order line (1 of 2 do not)" in got.output
    lost = CliRunner().invoke(app, args)
    assert lost.exit_code == 1 and "Say where silver_order_lines is" in lost.output
    LINES.filter(pl.col("line_id") < 3).write_csv(tmp_path / "lines.csv")
    ORDERS.filter(pl.col("order_id") == 101).write_parquet(tmp_path / "orders.parquet")
    assert CliRunner().invoke(app, args + lines).exit_code == 0
