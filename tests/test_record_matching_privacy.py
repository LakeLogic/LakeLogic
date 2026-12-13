"""Erasure and retention for what record matching keeps: the link table, the golden record, and the
reasons, answers and permanent ids beside the run log."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core import match_tables as mt
from lakelogic.core.evidence_tables import EVIDENCE_COLUMNS, read_evidence_rows
from lakelogic.core.slo import SLOValidator
from lakelogic.pipeline.runner import LakehousePipeline
from tests.test_record_matching import E, R, RESIDENTS, contract, decide, evidence, golden, ids, residents, results, run

BACKENDS = ["duckdb", "sqlite", "delta"]
KINDS = ["match_evidence", "match_decisions", "match_members"]


def rows(doc, kind, match="person"):
    return read_evidence_rows(kind, doc["metadata"], match_name=match)


def naming(doc, key):
    """How many rows of each matching table name this record."""
    return {k: sum(key in (r["record_key"], r.get("other_key")) for r in rows(doc, k)) for k in KINDS}


def build(doc, source, target):
    doc["source"] = {"type": "delta", "path": str(source), "load_mode": "full"}
    doc["materialization"] = {"strategy": "overwrite", "format": "delta", "target_path": str(target)}
    processor = DataProcessor(engine="polars", contract=doc)
    out = processor.run_source()
    processor.materialize(out.good, out.bad)
    return pl.read_delta(str(target))


@pytest.fixture
def estate(tmp_path):
    """A resident table, the link table and the golden record, each a real Delta table."""
    residents().write_delta(str(tmp_path / "residents"))
    link, person = contract(tmp_path), golden()
    for doc in (link, person):
        doc["metadata"] = link["metadata"]
        for f in doc["model"]["fields"]:
            f["pii"] = f["name"] in ("first_name", "last_name", "email")
    build(link, tmp_path / "residents", tmp_path / "link")
    build(person, tmp_path / "link", tmp_path / "person")
    names = ["resident_id", "first_name", "last_name", "email"]
    source = {
        "version": "1.0.0",
        "info": {"title": "Residents", "table_name": "silver_resident"},
        "metadata": link["metadata"],
        "materialization": {"strategy": "overwrite", "format": "delta", "target_path": str(tmp_path / "residents")},
        "model": {"fields": [{"name": n, "type": "string", "pii": n != "resident_id"} for n in names]},
    }
    docs = {"residents": source, "link": link, "person": person}
    contracts = [SimpleNamespace(entity=n, layer="gold", contract_dict=d) for n, d in docs.items()]
    p = LakehousePipeline.__new__(LakehousePipeline)
    p.run_id, p.engine, p.spark = "run-1", "polars", None
    p.registry = SimpleNamespace(domain="residents", system="housing", get_active_contracts=lambda: contracts)
    p._resolve_erasure_strategy = lambda doc, default: default
    read = lambda name: pl.read_delta(str(tmp_path / name))  # noqa: E731
    return SimpleNamespace(pipeline=p, contracts=contracts, read=read, path=tmp_path, **docs)


def erase(estate, column="resident_id", values=("1",), only=None, **kw):
    active = [c for c in estate.contracts if only is None or c.entity in only]
    args = {"strategy": "nullify", "salt": "", "dry_run": False, **kw}
    return estate.pipeline._execute_gdpr_pass(active, column, list(values), **args)


def named(table, key):
    return table.filter(pl.col("record_key") == key).to_dicts()[0]


def test_one_request_reaches_everything_matching_built(estate):
    who = ids(estate.read("link"))
    decide(estate.link, "1", "E1", "same")
    assert all(naming(estate.link, "1").values())
    assert erase(estate)["failed"] == 0
    assert named(estate.read("link"), "1")["first_name"] is None
    golden_row = estate.read("person").filter(pl.col("person_id") == who[(R, "1")]).to_dicts()[0]
    assert golden_row["first_name"] is None and golden_row["email"] is None
    assert not any(naming(estate.link, "1").values())
    # Nobody else is touched: not the record matched to them, and not another resident.
    assert named(estate.read("link"), "E1")["first_name"] == "aisha"
    assert named(estate.read("link"), "2")["first_name"] == "Robert"
    assert all(naming(estate.link, "2")[k] for k in ("match_evidence", "match_members"))


def test_the_same_key_in_another_table_is_another_person(estate):
    pl.DataFrame(
        [{"elector_id": "2", "given_name": "Ola", "last_name": "Ray", "date_of_birth": "1970-01-01", "uprn": "7"}]
    ).write_parquet(estate.path / "electors.parquet")
    build(estate.link, estate.path / "residents", estate.path / "link")
    assert erase(estate, values=["2"])["failed"] == 0
    left = {
        r["record_source"]: r["first_name"] for r in estate.read("link").filter(pl.col("record_key") == "2").to_dicts()
    }
    assert left == {R: None, E: "Ola"}


def test_a_request_by_permanent_id_covers_every_record_of_that_person(estate):
    person = ids(estate.read("link"))[(R, "1")]
    assert erase(estate, "person_id", [person])["failed"] == 0
    assert [named(estate.read("link"), k)["first_name"] for k in ("1", "E1")] == [None, None]
    assert not any(naming(estate.link, "1").values()) and not any(naming(estate.link, "E1").values())


def test_a_request_handled_by_another_system_still_clears_the_reasons(estate):
    erase(estate, only=["residents"])
    assert not any(naming(estate.link, "1").values())


def test_a_dry_run_changes_nothing(estate):
    before = naming(estate.link, "1")
    erase(estate, dry_run=True)
    assert naming(estate.link, "1") == before
    assert named(estate.read("link"), "1")["first_name"] == "Aisha"


def test_a_request_limited_to_a_partition_is_failed_not_widened(estate):
    out = erase(estate, partition_filter={"column": "city", "value": "x"}, only=["link"])
    assert out["failed"] == 1 and naming(estate.link, "1")["match_members"]


def test_a_delete_that_fails_is_reported_as_failed(estate, monkeypatch):
    def broken(*a, **k):
        raise OSError("no")

    monkeypatch.setattr(mt, "delete_evidence_rows", broken)
    assert erase(estate)["failed"] == 1


def test_the_log_never_holds_the_key_of_the_person(estate):
    from loguru import logger

    residents([("secret-key-77", *RESIDENTS[0][1:])]).write_delta(str(estate.path / "residents"), mode="overwrite")
    build(estate.link, estate.path / "residents", estate.path / "link")
    lines = []
    sink = logger.add(lambda m: lines.append(str(m)), level="DEBUG")
    try:
        erase(estate, values=["secret-key-77"])
    finally:
        logger.remove(sink)
    assert lines and not any("secret-key-77" in line for line in lines)


def test_erasure_leaves_evidence_without_naming_anyone(estate):
    from lakelogic.core.evidence_tables import resolve_evidence_target

    erase(estate, case_ref="REQ-1")
    import duckdb

    _, target, database = resolve_evidence_target("erasure_evidence", estate.link["metadata"], "polars")
    con = duckdb.connect(str(database))
    found = con.execute(f"SELECT table_name, rows_affected, status, reason FROM {target}").fetchall()
    con.close()
    tables = {r[0]: r[1:] for r in found}
    assert tables["lakelogic_match_members"] == (1, "completed", "REQ-1")
    assert "subject_id" not in EVIDENCE_COLUMNS["erasure_evidence"]


@pytest.mark.parametrize("strategy", ["redact", "hash", "nullify"])
def test_two_erased_people_are_not_joined_by_what_erasure_left(estate, strategy):
    assert erase(estate, values=["1", "6"], strategy=strategy, only=["residents"])["failed"] == 0
    table = build(estate.link, estate.path / "residents", estate.path / "link")
    who = ids(table)
    assert who[(R, "1")] != who[(R, "6")]
    assert results(table)[(R, "1")] != "matched"


@pytest.mark.parametrize("mark", ["***REDACTED***", "***REDACTED_PHI***", "ab" * 32])
def test_an_erased_name_is_a_missing_name(tmp_path, mark):
    same = [(k, mark, mark, "1980-03-04", None, None) for k in ("1", "2")]
    assert len(set(ids(run(contract(tmp_path), residents(same))).values())) >= 2


# ── Records that leave and return ───────────────────────────────────────────


def test_a_record_that_leaves_and_returns_keeps_its_id(tmp_path):
    doc = contract(tmp_path)
    first = ids(run(doc))[(R, "6")]
    run(doc, residents([r for r in RESIDENTS if r[0] != "6"]))
    latest = lambda: mt.read_members("person", doc["metadata"])[0][(R, "6")]["status"]  # noqa: E731
    assert latest() == "gone"
    assert ids(run(doc))[(R, "6")] == first
    assert latest() == "present"


# ── Retention ───────────────────────────────────────────────────────────────


def later(days):
    return datetime.now(timezone.utc) + timedelta(days=days)


@pytest.mark.parametrize("backend", BACKENDS)
def test_retention_removes_history_and_keeps_what_is_in_force(tmp_path, backend):
    doc = contract(tmp_path, backend)
    before = ids(run(doc))
    decide(doc, "1", "E1", "different")
    run(doc)
    decide(doc, "1", "E1", "same")
    run(doc, residents([r for r in RESIDENTS if r[0] != "6"]))
    overdue = mt.overdue_rows(doc["metadata"], "person", later(1))
    assert set(overdue) == set(KINDS)
    assert mt.apply_retention(doc["metadata"], "person", later(1)) == sum(map(len, overdue.values()))
    assert mt.overdue_rows(doc["metadata"], "person", later(1)) == {}
    assert [r["decision"] for r in rows(doc, "match_decisions")] == ["same"]
    assert not naming(doc, "6")["match_members"]
    after = ids(run(doc, residents([r for r in RESIDENTS if r[0] != "6"])))
    assert after[(R, "2")] == before[(R, "2")] and after[(R, "1")] == after[(E, "E1")]


def test_nothing_is_removed_before_its_time_or_without_a_period(tmp_path):
    doc = contract(tmp_path)
    run(doc)
    assert mt.overdue_rows(doc["metadata"], "person", later(-1)) == {}
    assert mt.retention_cutoff(doc) is None
    doc["compliance"] = {"retention": {"period": "P2Y"}}
    period, cutoff = mt.retention_cutoff(doc)
    assert period == "P2Y" and 729 <= (datetime.now(timezone.utc) - cutoff).days <= 732


def test_each_run_applies_the_period_and_the_check_agrees(tmp_path, monkeypatch):
    doc = contract(tmp_path)
    run(doc)
    run(doc, residents([r for r in RESIDENTS if r[0] != "6"]))
    doc["compliance"] = {"retention": {"period": "P2Y"}}
    validator = SLOValidator.__new__(SLOValidator)
    validator.spark = None
    item = SimpleNamespace(layer="gold", entity="link", contract_dict=doc)
    validator.registry = SimpleNamespace(get_active_contracts=lambda: [item])
    (now,) = validator._check_match_history(datetime.now(timezone.utc))
    (then,) = validator._check_match_history(later(3 * 365))
    assert now.passed and not then.passed and "older than P2Y" in then.message
    monkeypatch.setattr(mt, "retention_cutoff", lambda *a, **k: ("P2Y", later(1)))
    run(doc, residents([r for r in RESIDENTS if r[0] != "6"]))
    assert not naming(doc, "6")["match_members"] and evidence(doc)


@pytest.mark.parametrize("backend", BACKENDS)
def test_forgetting_a_record_works_on_every_run_log(tmp_path, backend):
    doc = contract(tmp_path, backend)
    run(doc)
    decide(doc, "1", "E1", "same")
    found = mt.find_records(doc["metadata"], "resident_id", ["1"])
    assert list(found["person"]) == [(R, "1")]
    mt.forget_records(doc["metadata"], "person", list(found["person"]))
    assert not any(naming(doc, "1").values())
    assert naming(doc, "2")["match_members"]
