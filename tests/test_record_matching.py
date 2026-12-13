"""Record matching (`match`) and the golden record: LakeLogic_SaaS/docs/specs/record-matching.md.

The people here are the cases that go wrong: a misspelling, an initial, a swapped birth date, twins,
a parent and child with one name, and somebody with nothing to look them up by.
"""

from __future__ import annotations

import json

import duckdb
import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core import match_tables as mt
from lakelogic.core import record_matching as rm
from lakelogic.core.match_tables import MatchingError, record_match_decision

ENGINES = ["polars", "duckdb"]
R, E = "silver_resident", "silver_elector"

RESIDENTS = [
    ("1", "Aisha", "Khan", "1980-03-04", "100", "a@x.org"),
    ("2", "Robert", "O'Neill", "1975-11-30", "101", None),
    ("3", "Maria", "Lopez", "1990-02-05", "102", "m@x.org"),
    ("4", "Tom", "Baker", "2001-06-07", "103", ""),
    ("5", "John", "Smith", "1950-01-01", "104", "j@x.org"),
    ("6", "Grace", "Mensah", "1988-08-08", "105", "g@x.org"),
    ("7", None, "Known", None, None, None),
]
ELECTORS = [
    ("E1", "aisha", "KHANN", "1980-03-04", "100"),  # one letter more, other case
    ("E2", "R", "ONeill", "1975-11-30", "101"),  # an initial, no apostrophe
    ("E3", "Maria", "Lopez", "1990-05-02", "102"),  # day and month swapped
    ("E4", "Jack", "Baker", "2001-06-07", "103"),  # Tom's twin
    ("E5", "John", "Smith", "1982-01-01", "104"),  # John's son
    ("E9", "Wei", "Chen", "1999-09-09", "999"),  # only here
]
COMPARE = [
    {"field": "date_of_birth", "using": "date", "points": 40},
    {"field": "last_name", "using": "person_name", "points": 25},
    {"field": "first_name", "using": "person_name", "points": 20},
    {"field": "uprn", "using": "exact", "points": 15},
]
FIELDS = [
    "person_id",
    "record_source",
    "record_key",
    "match_result",
    "first_name",
    "last_name",
    "date_of_birth",
    "uprn",
    "email",
]


def residents(rows=RESIDENTS) -> pl.DataFrame:
    cols = ["resident_id", "first_name", "last_name", "date_of_birth", "uprn", "email"]
    return pl.DataFrame(rows, schema={c: pl.Utf8 for c in cols}, orient="row").with_columns(
        pl.col("date_of_birth").str.to_date()
    )


def electors(tmp_path, rows=ELECTORS) -> str:
    path = tmp_path / "electors.parquet"
    cols = ["elector_id", "given_name", "last_name", "date_of_birth", "uprn"]
    pl.DataFrame(rows, schema={c: pl.Utf8 for c in cols}, orient="row").write_parquet(path)
    return str(path)


def contract(tmp_path, backend="duckdb", **match) -> dict:
    log = {
        "duckdb": {"run_log_table": "lakelogic.lakelogic_run_log", "run_log_database": str(tmp_path / "log.duckdb")},
        "sqlite": {"run_log_table": "lakelogic_run_log", "run_log_database": str(tmp_path / "log.sqlite")},
        "delta": {"run_log_table": str(tmp_path / "log" / "lakelogic_run_log")},
    }[backend]
    return {
        "version": "1.0.0",
        "info": {"title": "Person link", "table_name": "gold_person_link"},
        "metadata": {"run_log_backend": backend, "domain": "residents", **log},
        "links": [{"name": E, "path": electors(tmp_path), "type": "parquet"}],
        "match": {
            "name": "person",
            "method": "rules",
            "source_name": R,
            "key": "resident_id",
            "with": [{"link": E, "key": "elector_id", "fields": {"first_name": "given_name"}}],
            "compare": COMPARE,
            "only_compare_when_same": ["date_of_birth", "uprn", ["first_name", "last_name"]],
            "never_accept_when": [
                {"field": "first_name", "is": "clearly_different"},
                {"field": "date_of_birth", "years_apart": 10},
            ],
            "accept_at": 85,
            "review_at": 60,
            **match,
        },
        "model": {"fields": [{"name": n, "type": "date" if n == "date_of_birth" else "string"} for n in FIELDS]},
    }


def run(doc, frame=None, engine="polars"):
    good = DataProcessor(engine=engine, contract=doc).run(residents() if frame is None else frame)
    assert good.bad is None or len(good.bad) == 0
    out = good.good
    return out if isinstance(out, pl.DataFrame) else pl.DataFrame(out)


def ids(out) -> dict:
    return {(r["record_source"], r["record_key"]): r["person_id"] for r in out.to_dicts()}


def results(out) -> dict:
    return {(r["record_source"], r["record_key"]): r["match_result"] for r in out.to_dicts()}


def evidence(doc) -> list:
    return list(mt.read_latest_evidence("person", doc["metadata"]).values())


def pair_row(doc, a, b) -> dict:
    (found,) = [e for e in evidence(doc) if e["about"] == "pair" and {e["record_key"], e["other_key"]} == {a, b}]
    return found


def decide(doc, a, b, decision, reason="other", who="reviewer@council.test"):
    return record_match_decision(
        doc["metadata"],
        match_name="person",
        record=(R, a),
        other=(E, b),
        decision=decision,
        reason=reason,
        decided_by=who,
    )


# ── Who is who ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("engine", ENGINES)
def test_the_same_person_is_found_and_relatives_are_not_joined(tmp_path, engine):
    doc = contract(tmp_path)
    out = run(doc, engine=engine)
    who, state = ids(out), results(out)
    assert len(out) == len(RESIDENTS) + len(ELECTORS)
    for a, b in (("1", "E1"), ("2", "E2"), ("3", "E3")):
        assert who[(R, a)] == who[(E, b)], (a, b)
    for a, b in (("4", "E4"), ("5", "E5")):  # twins; a father and son
        assert who[(R, a)] != who[(E, b)]
        assert state[(R, a)] == state[(E, b)] == "review"
    assert state[(R, "6")] == state[(E, "E9")] == "not_matched"
    assert state[(R, "7")] == "not_compared"
    assert out["person_id"].null_count() == 0
    # Each table's own columns come through, renamed and typed as the contract says.
    row = {r["record_key"]: r for r in out.to_dicts()}
    assert row["E2"]["first_name"] == "R" and row["E2"]["email"] is None and row["1"]["email"] == "a@x.org"
    assert str(row["E1"]["date_of_birth"]) == "1980-03-04"


def test_a_twin_scores_high_enough_and_only_the_guard_stops_it(tmp_path):
    doc = contract(tmp_path, accept_at=80)
    run(doc)
    twin = pair_row(doc, "4", "E4")
    assert twin["score"] == 80 and twin["result"] == "review" and "guard" in twin["reason"]


def test_repeats_inside_one_table_are_found(tmp_path):
    doc = contract(tmp_path)
    doc["match"].pop("with")
    doc["links"] = []
    again = [*RESIDENTS, ("8", "Aisha", "Kahn", "1980-03-04", "100", None)]
    who = ids(run(doc, residents(again)))
    assert who[(R, "1")] == who[(R, "8")] and len(set(who.values())) == len(again) - 1


def test_exact_joins_on_the_shared_id_and_leaves_out_records_without_one(tmp_path):
    doc = contract(tmp_path)
    doc["match"] = {
        "name": "person",
        "method": "exact",
        "source_name": R,
        "key": "resident_id",
        "on": ["uprn"],
        "with": [{"link": E, "key": "elector_id"}],
    }
    out = run(doc)
    who, state = ids(out), results(out)
    assert who[(R, "4")] == who[(E, "E4")] and state[(R, "7")] == "not_compared"
    assert pair_row(doc, "1", "E1")["reason"].endswith("Same: uprn.")


def test_company_words_that_say_nothing_are_ignored():
    from olc.models.matching import MatchConfig

    config = MatchConfig.model_validate(
        {
            "name": "supplier",
            "method": "rules",
            "source_name": "a",
            "key": "id",
            "accept_at": 85,
            "review_at": 70,
            "compare": [
                {"field": "name", "using": "similar_text", "points": 70, "ignore": ["Ltd", "Limited"]},
                {"field": "postcode", "points": 30},
            ],
            "only_compare_when_same": ["postcode"],
        }
    )
    records = rm.make_records(
        config,
        [
            (
                "a",
                ["1", "2", "3"],
                {
                    "name": ["Acme Cleaning Ltd", "CLEANING ACME LIMITED", "Beta Roofing Ltd"],
                    "postcode": ["RM1 2AB", "rm12ab", "RM1 2AB"],
                },
            )
        ],
    )
    result = rm.match_records(config, records)
    assert result.cluster == [0, 0, 2] and result.evidence[0]["score"] == 100


def test_the_order_rows_arrive_in_does_not_matter(tmp_path):
    doc = contract(tmp_path)
    first = ids(run(doc))
    other = tmp_path / "other"
    other.mkdir()
    doc2 = contract(other)
    electors(other, ELECTORS[::-1])
    assert ids(run(doc2, residents(RESIDENTS[::-1]))) == first


# ── Two records that must not meet through a third ──────────────────────────


def test_a_third_record_cannot_bring_a_parent_and_child_together(tmp_path):
    """A record with no birth date matches both the father and the son."""
    doc = contract(tmp_path, accept_at=55, review_at=50)
    doc["match"]["compare"] = [{**c, "points": p} for c, p in zip(COMPARE, (40, 25, 20, 15))]
    electors(tmp_path, [("E5", "John", "Smith", "1982-01-01", "104"), ("E6", "John", "Smith", None, "104")])
    who = ids(run(doc))
    assert who[(R, "5")] != who[(E, "E5")]
    assert who[(E, "E6")] in (who[(R, "5")], who[(E, "E5")])


# ── People's answers ────────────────────────────────────────────────────────


@pytest.mark.parametrize("backend", ["duckdb", "sqlite", "delta"])
def test_an_answer_beats_the_score_both_ways_and_survives_a_rebuild(tmp_path, backend):
    doc = contract(tmp_path, backend)
    before = ids(run(doc))
    decide(doc, "1", "E1", "different", "same_name_different_person")
    decide(doc, "4", "E4", "same", "spelling_or_typing_error")
    for _ in range(2):  # nothing of the output is kept between runs: this IS a rebuild
        after = ids(run(doc))
        assert after[(R, "1")] != after[(E, "E1")]
        assert after[(R, "4")] == after[(E, "E4")]
    assert after[(R, "2")] == before[(R, "2")]
    row = pair_row(doc, "1", "E1")
    assert row["result"] == "not_matched" and row["decision_id"] and "A person decided" in row["reason"]


def test_a_later_answer_replaces_the_first(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    first = decide(doc, "4", "E4", "same")
    decide(doc, "4", "E4", "different", "twins_or_siblings")
    who = ids(run(doc))
    assert who[(R, "4")] != who[(E, "E4")]
    (answer,) = mt.read_decisions("person", doc["metadata"]).values()
    assert answer["replaces"] == first and answer["score_seen"] == 80


def test_an_answer_stays_in_force_but_is_asked_again_when_the_details_change(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    decide(doc, "4", "E4", "same")
    run(doc)
    assert pair_row(doc, "4", "E4")["result"] == "matched"
    electors(tmp_path, [("E4", "Jack", "Baker", "2001-06-07", "777")])
    who = ids(run(doc))
    row = pair_row(doc, "4", "E4")
    assert row["result"] == "review" and "details have changed" in row["reason"]
    assert who[(R, "4")] == who[(E, "E4")]


def test_answers_that_contradict_each_other_join_nobody(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    decide(doc, "4", "E4", "same")
    decide(doc, "6", "E4", "same")
    record_match_decision(
        doc["metadata"],
        match_name="person",
        record=(R, "4"),
        other=(R, "6"),
        decision="different",
        reason="other",
        decided_by="b@council.test",
    )
    who = ids(run(doc))
    assert len({who[(R, "4")], who[(R, "6")], who[(E, "E4")]}) == 3
    assert "contradict" in pair_row(doc, "4", "E4")["reason"]


@pytest.mark.parametrize("change", [{"decision": "maybe"}, {"reason": "It is Tom Baker"}, {"decided_by": " "}])
def test_an_answer_takes_only_known_words_and_a_named_person(tmp_path, change):
    args = {"decision": "same", "reason": "other", "decided_by": "a@council.test", **change}
    with pytest.raises(ValueError):
        record_match_decision(
            contract(tmp_path)["metadata"], match_name="person", record=(R, "1"), other=(E, "E1"), **args
        )


# ── Permanent ids ───────────────────────────────────────────────────────────


def test_an_id_outlives_changes_around_it(tmp_path):
    doc = contract(tmp_path)
    before = ids(run(doc))
    # A new first record, and the person's oldest record gone.
    after = ids(run(doc, residents([("0", "New", "Person", "1966-06-06", "900", None), *RESIDENTS[1:]])))
    assert after[(E, "E1")] == before[(R, "1")]
    assert all(after[k] == v for k, v in before.items() if k in after)
    assert after[(R, "0")] not in before.values()


def test_a_merge_keeps_the_oldest_id_and_a_split_gives_the_new_part_a_new_one(tmp_path):
    doc = contract(tmp_path)
    run(doc, residents([r for r in RESIDENTS if r[0] != "4"]))  # E4 is known before resident 4
    before = ids(run(doc))
    decide(doc, "4", "E4", "same")
    merged = ids(run(doc))
    assert merged[(R, "4")] == merged[(E, "E4")] == before[(E, "E4")]
    decide(doc, "4", "E4", "different")
    split = ids(run(doc))
    assert split[(R, "4")] != split[(E, "E4")]
    assert before[(E, "E4")] in (split[(R, "4")], split[(E, "E4")])
    assert len(set(split.values())) == len(set(before.values()))


# ── What is written down ────────────────────────────────────────────────────


def test_evidence_says_why_and_holds_no_personal_data(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    close = pair_row(doc, "3", "E3")
    assert close["result"] == "matched"
    assert json.loads(close["field_results"]) == {
        "date_of_birth": "day_and_month_swapped",
        "last_name": "same",
        "first_name": "same",
        "uprn": "same",
    }
    assert json.loads(pair_row(doc, "1", "E1")["field_results"])["last_name"] == "close"
    assert json.loads(pair_row(doc, "2", "E2")["field_results"])["first_name"] == "initial"
    alone = next(e for e in evidence(doc) if e["record_key"] == "7")
    assert alone["result"] == "not_compared" and "empty" in alone["reason"]
    con = duckdb.connect(str(tmp_path / "log.duckdb"))
    text = ""
    for table in ("evidence", "members", "runs"):
        text += str(
            con.execute(f"SELECT * EXCLUDE (timestamp) FROM lakelogic.lakelogic_match_{table}").fetchall()
        ).lower()
    con.close()
    for _, first, last, born, *_ in [*RESIDENTS, *ELECTORS]:
        for value in (first, last, born):
            if value and len(value) > 1:
                assert f"'{value.lower()}'" not in text and f" {value.lower()}" not in text, value


def test_a_quiet_day_adds_one_run_and_no_evidence(tmp_path):
    doc = contract(tmp_path)

    def sizes():
        con = duckdb.connect(str(tmp_path / "log.duckdb"))
        try:
            return [
                con.execute(f"SELECT count(*) FROM lakelogic.lakelogic_match_{t}").fetchone()[0]
                for t in ("runs", "evidence", "members")
            ]
        finally:
            con.close()

    run(doc)
    runs, reasons, members = sizes()
    assert members == len(RESIDENTS) + len(ELECTORS)
    run(doc)
    assert sizes() == [runs + 1, reasons, members]


def test_a_pair_that_no_longer_holds_is_closed(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    electors(tmp_path, ELECTORS[1:])
    run(doc)
    assert pair_row(doc, "1", "E1")["result"] == "ended"


def test_the_run_row_adds_up(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    (row,) = mt.read_evidence_rows("match_runs", doc["metadata"], match_name="person")
    parts = ("records_matched", "records_for_review", "records_not_matched", "records_not_compared")
    assert row["status"] == "completed" and sum(row[c] for c in parts) == row["records_read"] == 13
    assert (row["pairs_matched"], row["pairs_for_review"], row["ids_found"]) == (3, 2, 10)


# ── Refusals ────────────────────────────────────────────────────────────────


def test_a_run_that_cannot_match_fails_and_says_why(tmp_path):
    for change, word in (
        (
            {
                "method": "splink",
                "model": "m1",
                "accept_at": 0.99,
                "review_at": 0.5,
                "compare": [{k: v for k, v in c.items() if k != "points"} for c in COMPARE],
            },
            "splink",
        ),
        ({"with": [{"link": E}]}, "no column"),
        ({"key": "last_name", "with": []}, None),
    ):
        doc = contract(tmp_path, **change)
        frame = residents([*RESIDENTS, ("9", "Al", "Khan", None, None, None)]) if word is None else None
        with pytest.raises(MatchingError, match=word or "not unique"):
            run(doc, frame)
    rows = mt.read_evidence_rows("match_runs", doc["metadata"], match_name="person")
    assert [r["status"] for r in rows] == ["failed"] * 3
    assert not any("Khan" in (r["detail"] or "") for r in rows)


def test_a_linked_table_that_is_missing_fails_the_run(tmp_path):
    doc = contract(tmp_path)
    doc["links"][0]["path"] = str(tmp_path / "gone.parquet")
    with pytest.raises(MatchingError, match=E):
        run(doc)


def test_nowhere_to_keep_the_reasons_is_refused(tmp_path):
    doc = contract(tmp_path)
    doc["metadata"] = {}
    with pytest.raises(MatchingError, match="run_log_table"):
        run(doc)


def test_ids_that_cannot_be_read_fail_the_run_instead_of_changing(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    (tmp_path / "log.duckdb").write_bytes(b"not a database at all" * 500)
    with pytest.raises(Exception):  # noqa: B017 - the driver's own error
        run(doc)


def test_a_loose_rule_is_stopped_before_it_fills_the_memory(tmp_path, monkeypatch):
    monkeypatch.setattr(rm, "MAX_PAIRS", 5)
    many = [(str(n), f"N{n}", "X", "1900-01-01", None, None) for n in range(10)]
    with pytest.raises(MatchingError, match="too loose"):
        run(contract(tmp_path), residents(many))


# ── The golden record ───────────────────────────────────────────────────────


def golden(**change) -> dict:
    names = ["person_id", "first_name", "last_name", "email", "uprn", "record_count", "source_count"]
    return {
        "version": "1.0.0",
        "info": {"title": "Person", "table_name": "gold_person"},
        "golden_record": {"key": "person_id", "sources": [R, E], "prefer": {"last_name": [E]}, **change},
        "model": {"fields": [{"name": n, "type": "bigint" if n.endswith("count") else "string"} for n in names]},
    }


@pytest.mark.parametrize("engine", ENGINES)
def test_each_person_is_one_row_with_the_most_trusted_values(tmp_path, engine):
    link = run(contract(tmp_path))
    out = run(golden(), link, engine)
    assert len(out) == out["person_id"].n_unique() == link["person_id"].n_unique()
    by_id, who = {r["person_id"]: r for r in out.to_dicts()}, ids(link)
    two = by_id[who[(R, "2")]]
    assert (two["first_name"], two["last_name"], two["record_count"], two["source_count"]) == ("Robert", "ONeill", 2, 2)
    assert by_id[who[(R, "4")]]["email"] is None  # an empty string is not a value
    assert by_id[who[(R, "6")]]["last_name"] == "Mensah"  # only the second choice has it


def test_a_system_with_no_place_in_the_order_is_refused(tmp_path):
    link = run(contract(tmp_path))
    with pytest.raises(MatchingError, match=E):
        run(golden(sources=[R], prefer={}), link)


@pytest.mark.parametrize("engine", ENGINES)
def test_a_contract_run_from_its_source_replaces_the_table_each_time(tmp_path, engine):
    residents().write_delta(str(tmp_path / "residents"))
    doc = contract(tmp_path)
    doc["source"] = {"type": "delta", "path": str(tmp_path / "residents")}
    doc["materialization"] = {"strategy": "overwrite", "format": "delta", "target_path": str(tmp_path / "gold_link")}
    for _ in range(2):
        processor = DataProcessor(engine=engine, contract=doc)
        out = processor.run_source()
        processor.materialize(out.good, out.bad)
    table = pl.read_delta(str(tmp_path / "gold_link"))
    assert len(table) == len(RESIDENTS) + len(ELECTORS)
    assert ids(table)[(R, "1")] == ids(table)[(E, "E1")]
