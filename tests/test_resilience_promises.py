"""What docs/resilience.md promises, on a real little estate (Polars, Delta), not on stand-ins.

Until 2026-12-31 a table past its time limit was never reported and the job ended as a success, a
retry beside it loaded the rows again, and a resume loaded every finished table a second time."""

from __future__ import annotations

import inspect
import re
import textwrap
import time
from pathlib import Path

import polars as pl
import pytest

import lakelogic.core.run_log as run_log
import lakelogic.pipeline.runner as runner
from lakelogic.core.registry import DomainRegistry

LIMIT = 0.05  # minutes: 3 seconds, enough for a cold first table
TABLES = ("a", "b", "c")


class Estate:
    def __init__(self, root: Path, reports: list):
        self.root, self.reports = root, reports
        (root / "c").mkdir()
        logs = (root / "logs").as_posix()
        for t in TABLES:
            (root / "land" / t).mkdir(parents=True)
            self.land(t)
            (root / "c" / f"{t}.yaml").write_text(
                textwrap.dedent(f"""
                version: "1.0.0"
                info: {{title: "{t}", table_name: bronze_{t}, target_layer: bronze}}
                dataset: bronze_{t}
                source: {{type: landing, path: "{(root / "land" / t).as_posix()}/*.csv", format: csv, load_mode: full}}
                model: {{fields: [{{name: id, type: integer}}, {{name: v, type: string}}]}}
                materialization: {{strategy: append, format: delta, target_path: "{(root / "out" / t).as_posix()}"}}
                metadata: {{run_log_table: "{logs}", run_log_table_format: delta}}
                """)
            )
        self.listed = [("bronze", t) for t in TABLES]
        self.write_system()

    def write_system(self):
        logs = (self.root / "logs").as_posix()
        listed = "".join(f"  - {{layer: {layer}, entity: {t}, path: c/{t}.yaml}}\n" for layer, t in self.listed)
        (self.root / "_system.yaml").write_text(
            f'domain: d\nsystem: s\nstorage_mode: path\nstorage: {{run_log_table: "{logs}"}}\n'
            f"environments: {{dev: {{catalog: x}}}}\ncontracts:\n{listed}"
        )

    def later(self, layer, t, reads):
        """A silver or gold table that reads another table where it is stored."""
        (self.root / "c" / f"{t}.yaml").write_text(
            textwrap.dedent(f"""
            version: "1.0.0"
            info: {{title: "{t}", table_name: {layer}_{t}, target_layer: {layer}}}
            dataset: {layer}_{t}
            source: {{type: table, path: "{(self.root / "out" / reads).as_posix()}", format: delta, load_mode: full}}
            model: {{fields: [{{name: id, type: integer}}, {{name: v, type: string}}]}}
            materialization: {{strategy: overwrite, format: delta, target_path: "{(self.root / "out" / t).as_posix()}"}}
            metadata: {{run_log_table: "{(self.root / "logs").as_posix()}", run_log_table_format: delta}}
            """)
        )
        self.listed.append((layer, t))
        self.write_system()

    def land(self, t):
        (self.root / "land" / t / "a.csv").write_text("id,v\n1,a\n2,b\n")

    def lose(self, t):
        (self.root / "land" / t / "a.csv").unlink()

    def run(self, layers="bronze,silver,gold", **kw):
        registry = DomainRegistry.from_yaml(str(self.root / "_system.yaml"), environment="dev")
        self.pipeline = runner.LakehousePipeline(registry, engine="polars")
        return self.pipeline.run(target_layers=layers, environment="dev", retry_base_wait_seconds=0, **kw)

    def rows(self, t):
        path = self.root / "out" / t
        return pl.read_delta(str(path)).height if path.exists() else 0

    def reported(self, t):
        return [r["status"] for r in self.reports if r.get("dataset") == f"bronze_{t}"]


@pytest.fixture()
def estate(tmp_path, monkeypatch):
    reports, real = [], run_log.write_run_log
    monkeypatch.setattr(run_log, "write_run_log", lambda r, *a, **k: (reports.append(r), real(r, *a, **k))[1])
    return Estate(tmp_path, reports)


def _slow_read(monkeypatch, seconds, times=99):
    """Table b takes ``seconds`` to read, the first ``times`` times."""
    real, calls = runner.DataProcessor.run_source, []

    def read(self, *a, **k):
        if self.contract.dataset == "bronze_b" and len(calls) < times:
            calls.append(1)
            time.sleep(seconds)
        return real(self, *a, **k)

    monkeypatch.setattr(runner.DataProcessor, "run_source", read)


def _status(summary):
    return {r["contract"]: r["status"] for r in summary.results}


def test_a_table_past_its_limit_is_reported_and_fails_the_job(estate, monkeypatch):
    _slow_read(monkeypatch, 6)
    summary = estate.run(entity_timeout_minutes=LIMIT)
    assert _status(summary) == {"a": "success", "b": "failed", "c": "success"}
    assert summary.has_failures() and "exceeded timeout" in summary.failure_details()
    assert estate.reported("b") == ["failed"]
    time.sleep(4)  # the abandoned attempt finishes reading: it writes nothing and reports nothing more
    assert estate.rows("b") == 0 and estate.reported("b") == ["failed"]


def test_a_retry_after_the_limit_loads_the_rows_once(estate, monkeypatch):
    _slow_read(monkeypatch, 6, times=1)
    summary = estate.run(entity_timeout_minutes=LIMIT, retry_attempts=2)
    assert _status(summary)["b"] == "success" and estate.reported("b") == ["failed", "succeeded"]
    time.sleep(4)
    assert estate.rows("b") == 2


def test_a_table_already_writing_at_its_limit_is_left_to_finish_and_not_retried(estate, monkeypatch):
    real = runner.DataProcessor.materialize

    def slow_write(self, *a, **k):
        if self.contract.dataset == "bronze_b":
            time.sleep(6)
        return real(self, *a, **k)

    monkeypatch.setattr(runner.DataProcessor, "materialize", slow_write)
    summary = estate.run(entity_timeout_minutes=LIMIT, retry_attempts=3)
    assert summary.has_failures() and "while it was writing" in summary.failure_details()
    time.sleep(5)
    assert estate.rows("b") == 2 and estate.reported("b") == ["failed", "succeeded"]
    late = [r for r in estate.reports if r.get("dataset") == "bronze_b"][-1]
    assert late["finished_after_time_limit"] is True


def test_a_limit_nobody_passes_changes_nothing(estate):
    summary = estate.run(entity_timeout_minutes=1, parallel=True)
    assert not summary.has_failures() and [estate.rows(t) for t in TABLES] == [2, 2, 2]
    assert not any("finished_after_time_limit" in r for r in estate.reports)


def test_a_parallel_run_reports_a_table_past_its_limit(estate, monkeypatch):
    _slow_read(monkeypatch, 6)
    summary = estate.run(entity_timeout_minutes=LIMIT, parallel=True)
    assert _status(summary) == {"a": "success", "b": "failed", "c": "success"} and summary.has_failures()
    assert estate.reported("b") == ["failed"]


@pytest.mark.parametrize("parallel", [False, True])
def test_a_resume_leaves_finished_tables_alone(estate, parallel):
    estate.lose("b")
    assert estate.run().has_failures()
    first = estate.pipeline.run_id
    estate.land("b")
    summary = estate.run(resume_from_run=first, parallel=parallel)
    assert _status(summary) == {"a": "skipped_checkpoint", "b": "success", "c": "skipped_checkpoint"}
    assert [estate.rows(t) for t in TABLES] == [2, 2, 2]


def test_the_circuit_breaker_works_when_tables_run_together(estate):
    estate.lose("a")
    summary = estate.run(parallel=True, max_workers=1, max_consecutive_failures=1)
    assert summary.has_failures()
    assert estate.reported("a") == ["failed"] and estate.rows("b") == estate.rows("c") == 0


@pytest.mark.parametrize("parallel", [False, True])
def test_one_failed_table_stops_only_the_tables_that_read_it(estate, parallel):
    estate.later("silver", "sa", "a")
    estate.later("silver", "sb", "b")
    estate.later("gold", "ga", "sa")
    estate.later("gold", "gb", "sb")
    estate.lose("b")
    summary = estate.run(parallel=parallel)
    assert _status(summary) == {
        **{"a": "success", "b": "failed", "c": "success"},
        **{"sa": "success", "sb": "skipped_upstream_failed", "ga": "success", "gb": "skipped_upstream_failed"},
    }
    assert summary.has_failures() and estate.rows("ga") == 2 and estate.rows("gb") == 0
    assert "it reads b" in next(r["error"] for r in summary.results if r["contract"] == "sb")
    # Put right, a resume loads what was left and nothing twice.
    first = estate.pipeline.run_id
    estate.land("b")
    again = _status(estate.run(parallel=parallel, resume_from_run=first))
    assert [again[t] for t in ("b", "sb", "gb")] == ["success"] * 3 and again["ga"] == "skipped_checkpoint"
    assert [estate.rows(t) for t in ("a", "b", "gb")] == [2, 2, 2]


def test_a_resume_goes_on_to_the_next_layer_when_the_first_was_finished(estate):
    estate.later("silver", "sa", "a")
    estate.run(layers="bronze")
    first = estate.pipeline.run_id
    assert _status(estate.run(resume_from_run=first))["sa"] == "success"


def test_a_listed_contract_with_no_file_fails_by_name(estate):
    estate.later("silver", "sb", "b")
    estate.later("silver", "sc", "c")
    (estate.root / "c" / "b.yaml").unlink()
    summary = estate.run(parallel=True)
    got = _status(summary)
    assert (got["b"], got["a"], got["sc"]) == ("failed", "success", "success")
    assert summary.has_failures() and "b.yaml" in summary.failure_details()
    assert [r["status"] for r in estate.reports if r.get("contract") == "b"] == ["failed"]


def test_a_missing_file_is_ignored_when_this_run_does_not_want_it(estate):
    (estate.root / "c" / "b.yaml").unlink()
    assert not estate.run(entity_filter="a").has_failures()
    text = (estate.root / "_system.yaml").read_text().replace("entity: b,", "entity: b, enabled: false,")
    (estate.root / "_system.yaml").write_text(text)
    assert not estate.run().has_failures()


def test_who_reads_a_failed_table():
    from types import SimpleNamespace as N

    from lakelogic.pipeline.impact import FailedTables

    failed = FailedTables()
    failed.add(N(entity="claim", layer="silver", contract_dict={"info": {"table_name": "cat.core.silver_claim"}}))

    def reads(doc, depends_on=()):
        return failed.read_by(N(entity="x", layer="gold", contract_dict=doc, depends_on=list(depends_on)))

    assert reads({"source": {"path": "table:`cat`.core.silver_claim"}}) == "claim"
    assert reads({"source": [{"path": "table:o"}, {"table": "silver_claim"}]}) == "claim"
    assert reads({"links": [{"name": "c", "path": "table:cat.core.silver_claim"}]}) == "claim"
    assert reads({"transformations": [{"sql": "select 1 from source s left join cat.core.silver_claim c on 1=1"}]})
    assert reads({}, ["claim"]) == "claim"
    assert reads({"model": {"fields": [{"name": "claim"}]}, "source": {"path": "table:silver_claimant"}}) is None


def test_the_guides_examples_use_real_parameters():
    page = (Path(__file__).parent.parent / "docs" / "resilience.md").read_text(encoding="utf-8")
    known = set(inspect.signature(runner.LakehousePipeline.run).parameters)
    calls = re.findall(r"pipeline\.run\((.*?)\n?\)", page, re.S)
    assert calls
    for call in calls:
        assert set(re.findall(r"(?:^|[\s,(])(\w+)=", call)) <= known, call


def test_the_write_guard_never_lets_two_attempts_write():
    from lakelogic.core.attempts import Attempt, AttemptAbandoned

    early, late = Attempt(), Attempt()
    assert early.give_up() is True
    with pytest.raises(AttemptAbandoned):
        early.begin_write()
    late.begin_write()
    assert late.give_up() is False
    late.begin_write()  # it may finish what it started
