"""A domain's quality standard (``slo.quality``), judged the same by a check and by a pipeline run."""

from __future__ import annotations

import json
from types import SimpleNamespace

import duckdb
import polars as pl
import pytest
import yaml

from lakelogic import DataProcessor
from lakelogic.core import quality_standard as qs
from lakelogic.core.registry import SLOQualityConfig
from lakelogic.core.rule_check import check_contract, memory_from_payload
from lakelogic.core.run_log import report_json_payload
from lakelogic.core.slo import SLOValidator

RULES = [
    {"name": "has_id", "sql": "id IS NOT NULL", "severity": "critical"},
    {"name": "small", "sql": "a < 90"},
    {"name": "tiny", "sql": "a < 95", "severity": "error"},
    {"name": "even_tens", "sql": "a <> 50", "severity": "warning"},
]
CONTRACT = {
    "version": "1.0.0",
    "info": {"title": "t", "table_name": "t"},
    "model": {"fields": [{"name": "id", "type": "integer"}, {"name": "a", "type": "integer"}]},
    "quality": {"row_rules": RULES},
}
# 100 rows, a = 0..99: 10 break `small`, 5 of those also break `tiny`, one breaks `even_tens`.
BAD = {"critical": 0, "high": 10, "medium": 1, "low": 0}


def _domain(overall=0.85, **levels):
    quality = {"min_good_ratio": overall, "max_quarantine_ratio": 0.05}
    if levels:
        quality["by_severity"] = {k: {"min_good_ratio": v} for k, v in levels.items()}
    return {"domain": "housing", "slo": {"quality": quality}}


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("CREATE TABLE t AS SELECT i::INT AS id, i::INT AS a FROM range(100) r(i)")
    return c


def _parts(out):
    return {p["level"]: p for p in out["result"]["standard"]["parts"]}


def test_written_severities_fall_under_the_four_levels():
    assert [qs.band_of(s) for s in ("critical", "error", None, "warning", "warn", "info", "odd")] == [
        "critical", "high", "high", "medium", "medium", "low", "high",
    ]  # fmt: skip


@pytest.mark.parametrize("domain", [None, {}, {"slo": {}}, {"slo": {"quality": {"min_good_ratio": "lots"}}}])
def test_no_standard_is_not_a_pass(con, domain):
    out = check_contract(CONTRACT, table="t", duckdb_con=con, domain=domain)
    assert out["result"]["standard"] is None and out["payload"]["metadata"]["standard"] is None


def test_rows_are_counted_once_however_many_rules_they_break(con):
    out = check_contract(CONTRACT, table="t", duckdb_con=con, domain=_domain(critical=0.999, high=0.95, medium=0.95))
    parts = _parts(out)
    assert parts[None]["failed_rows"] == 11 and parts[None]["status"] == "passed"
    assert parts["critical"]["status"] == "passed" and parts["critical"]["good_ratio"] == 1
    assert parts["high"]["failed_rows"] == 10 and parts["high"]["status"] == "failed"
    assert parts["medium"]["failed_rows"] == 1
    assert out["result"]["standard"]["status"] == "failed"  # one level below is below


def test_a_level_with_no_rule_is_left_out(con):
    out = check_contract(CONTRACT, table="t", duckdb_con=con, domain=_domain(low=0.9))
    assert set(_parts(out)) == {None}


def test_a_rule_that_did_not_run_cannot_give_a_pass_but_a_failure_stands(con):
    doc = {**CONTRACT, "quality": {"row_rules": [*RULES, {"name": "broken", "sql": "nope > 1"}]}}
    assert check_contract(doc, table="t", duckdb_con=con, domain=_domain(0.85))["result"]["standard"]["status"] == (
        "not_evaluated"
    )
    assert check_contract(doc, table="t", duckdb_con=con, domain=_domain(0.95))["result"]["standard"]["status"] == (
        "failed"
    )


def test_an_empty_table_is_not_a_pass(con):
    con.execute("DELETE FROM t")
    out = check_contract(CONTRACT, table="t", duckdb_con=con, domain=_domain())
    assert out["result"]["standard"]["status"] == "not_evaluated"


class _Memory:
    def __init__(self, last=None):
        self.kept = last

    def last(self, _dataset):
        return self.kept

    def record(self, payload, *, table):
        self.kept = memory_from_payload(payload, self.kept)


def test_unchanged_data_is_judged_by_the_standard_as_it_is_today(con, monkeypatch):
    from lakelogic.core import changes

    way = SimpleNamespace(kind="same", relation=lambda step: None, remember=lambda step, now: now)
    monkeypatch.setattr(changes, "current", lambda ways: (way, {"to_version": 1}, None))
    monkeypatch.setattr(
        changes,
        "plan",
        lambda **k: {"scope": "skip", "reason": "same"} if k["last"] else {"scope": "full", "reason": "first"},
    )
    memory = _Memory()

    def check(domain):
        return check_contract(CONTRACT, table="t", duckdb_con=con, memory=memory, domain=domain)

    assert check(None)["result"]["standard"] is None
    # A standard set since the last check: nothing was counted for it, so every row is read once.
    first = check(_domain(0.85))
    assert first["scope"]["scope"] == "full" and first["result"]["standard"]["status"] == "passed"
    again = check(_domain(0.95))
    assert again["scope"]["scope"] == "unchanged" and again["result"]["standard"]["status"] == "failed"


def test_the_results_table_keeps_the_verdict(con):
    check_contract(CONTRACT, table="t", duckdb_con=con, domain=_domain(), results_table="checks")
    kept = con.execute("SELECT DISTINCT standard FROM checks").fetchall()
    assert len(kept) == 1 and json.loads(kept[0][0])["status"] == "passed"


# ── the pipeline ─────────────────────────────────────────────────────────────


def _run(tmp_path, engine):
    path = tmp_path / "t.yaml"
    path.write_text(yaml.safe_dump(CONTRACT), encoding="utf-8")
    p = DataProcessor(engine=engine, contract=str(path))
    p.run(pl.DataFrame({"id": list(range(100)), "a": list(range(100))}))
    return p.last_report


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_a_run_counts_its_bad_rows_by_level_and_its_log_keeps_them(tmp_path, engine):
    report = _run(tmp_path, engine)
    assert report["rule_failures_by_severity"] == BAD
    assert report_json_payload(report)["rule_failures_by_severity"] == BAD


def _validator(quality, **kw):
    registry = SimpleNamespace(
        slo=SimpleNamespace(quality=SLOQualityConfig.model_validate(quality)),
        storage=SimpleNamespace(run_log_table="logs"),
        get_active_contracts=lambda: [SimpleNamespace(layer="silver", entity="t", contract_dict={})],
    )
    v = SLOValidator(registry, **kw)
    v._run_log_table = lambda: "logs"
    v._dataset_predicate = lambda *a: "dataset = 't'"
    return v


QUALITY = {"min_good_ratio": 0.85, "max_quarantine_ratio": 0.2, "by_severity": {"high": {"min_good_ratio": 0.95}}}


def test_a_real_run_report_breaches_its_level(tmp_path):
    results = _validator(QUALITY).check_quality(report=_run(tmp_path, "polars"))
    assert [(r.passed, r.quality_severity) for r in results] == [(True, None), (False, "high")]


def _log(con, report_json):
    con.execute(
        "CREATE TABLE logs (data_layer VARCHAR, dataset VARCHAR, stage VARCHAR, timestamp VARCHAR, counts_source INT, "
        "counts_total INT, counts_good INT, counts_quarantined INT, pipeline_run_id VARCHAR, run_id VARCHAR, report_json VARCHAR)"
    )
    con.execute("INSERT INTO logs VALUES ('silver','t','default','2026',100,100,89,11,'p','r',?)", [report_json])


@pytest.mark.parametrize("platform", ["duckdb_con", "snowflake_con"])
def test_the_scheduled_slo_check_reads_the_levels_from_the_run_log(con, platform):
    _log(con, json.dumps({"rule_failures_by_severity": BAD}))
    results = _validator(QUALITY, **{platform: con})._check_quality_from_run_log(
        SLOQualityConfig.model_validate(QUALITY)
    )
    assert [(r.entity, r.passed, r.quality_severity) for r in results] == [("t", True, None), ("t", False, "high")]


def test_a_run_that_did_not_count_levels_is_not_a_breach(con):
    _log(con, "{}")
    results = _validator(QUALITY, duckdb_con=con)._check_quality_from_run_log(SLOQualityConfig.model_validate(QUALITY))
    assert len(results) == 1
