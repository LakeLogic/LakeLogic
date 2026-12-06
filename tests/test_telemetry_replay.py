"""Telemetry replay from the run-log table (lakelogic/core/telemetry_replay.py).

The platform side (``/run-logs/missing``, ``/run-logs/ingest/batch``) is faked here; its own
tests live in the platform repo. Pinned: rows become the same payload a live send builds, only
missing runs are sent, the live send's filters apply, budgets hold, and nothing ever raises.
"""

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from lakelogic.core import telemetry_replay as tr
from lakelogic.core.run_log import build_observatory_payload

ENDPOINT = "https://platform.test/api/v1/operations/run-logs/ingest"
CFG = {"enabled": True, "endpoint": ENDPOINT, "api_key": "k"}


def _iso(days_ago: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).strftime("%Y-%m-%dT%H:%M:%S")


def _row(n: int, days_ago: float = 1, **kw):
    row = {
        "run_id": f"r{n}",
        "pipeline_run_id": "p1",
        "start_time": _iso(days_ago + 0.01),
        "end_time": _iso(days_ago),
        "engine": "spark",
        "contract": "Silver — Stripe Charges",
        "dataset": "silver_stripe_charges",
        "domain": "payments",
        "system": "stripe",
        "environment": "dev",
        "data_layer": "silver",
        "status": "partial",
        "counts_source": 98,
        "counts_good": 50,
        "counts_quarantined": 48,
        "counts_total": 50,
        "report_json": json.dumps(
            {
                "row_rule_failures": [
                    {"name": "amount_range_max", "sql": "amount <= 1000000", "count": 11, "category": "validity"}
                ],
                "dataset_rules": [{"name": "charge_id_unique", "passed": True}],
            }
        ),
    }
    row.update(kw)
    return row


class FakePlatform:
    def __init__(self, held=(), fail=None):
        self.held = set(held)
        self.fail = fail
        self.batches = []

    def __call__(self, url, body, headers, timeout):
        if self.fail and url.endswith(self.fail):
            return None
        if url.endswith("/missing"):
            return {"missing": [i for i in body["run_ids"] if i not in self.held]}
        self.batches.append(body["runs"])
        self.history_only = body.get("history_only")
        for p in body["runs"]:
            self.held.add(p["source_run_id"])
        return {"imported": len(body["runs"]) - 1, "current": 1, "duplicates": 0}


def test_a_row_becomes_the_payload_a_live_send_builds():
    report = tr.report_from_row(_row(1))
    payload = build_observatory_payload(report, None, "partial", CFG)
    assert payload["source_run_id"] == "r1"
    assert payload["contract_name"] == "Silver — Stripe Charges"
    assert (payload["rows_input"], payload["rows_valid"], payload["rows_quarantined"]) == (98, 50, 48)
    assert payload["metadata"]["row_rule_failures"][0]["name"] == "amount_range_max"
    assert payload["metadata"]["environment"] == "dev"
    # Not known without the contract: omitted (not reported), never zeroed.
    assert "rules_evaluated" not in payload


def test_only_missing_runs_are_sent_oldest_first():
    fake = FakePlatform(held={"r2"})
    rows = [_row(3, days_ago=1), _row(1, days_ago=3), _row(2, days_ago=2)]
    r = tr.replay_rows(rows, CFG, ENDPOINT, {}, "dev", post=fake)
    assert (r["listed"], r["missing"]) == (3, 2)
    assert [p["source_run_id"] for p in fake.batches[0]] == ["r1", "r3"]


def test_the_live_send_filters_apply():
    cfg = dict(CFG, emit_on=["failed"], layers=["silver"])
    rows = [_row(1, status="failed"), _row(2, status="success"), _row(3, status="failed", data_layer="gold")]
    fake = FakePlatform()
    tr.replay_rows(rows, cfg, ENDPOINT, {}, "dev", post=fake)
    assert [p["source_run_id"] for p in fake.batches[0]] == ["r1"]


def test_the_row_budget_leaves_the_rest_for_next_time():
    fake = FakePlatform()
    r = tr.replay_rows([_row(n, days_ago=10 - n) for n in range(5)], CFG, ENDPOINT, {}, "dev", max_rows=2, post=fake)
    assert r["left"] == 3 and len(fake.batches[0]) == 2


def test_an_unreachable_platform_sends_nothing_and_does_not_raise():
    r = tr.replay_rows([_row(1)], CFG, ENDPOINT, {}, "dev", post=FakePlatform(fail="/missing"))
    assert r["sent"] == 0


def test_a_non_platform_endpoint_is_left_alone():
    fake = FakePlatform()
    r = tr.replay_rows([_row(1)], dict(CFG, endpoint="https://other/x"), "https://other/x", {}, "dev", post=fake)
    assert r["listed"] == 0 and not fake.batches


@pytest.fixture()
def sqlite_contract(tmp_path):
    db = tmp_path / "runs.sqlite"
    con = sqlite3.connect(db)
    cols = list(_row(0).keys())
    con.execute(f"CREATE TABLE run_log ({', '.join(c + ' TEXT' for c in cols)})")
    for n, days in ((1, 1), (2, 1.5), (3, 40)):  # r3 is outside every window
        r = _row(n, days_ago=days)
        con.execute(f"INSERT INTO run_log VALUES ({', '.join('?' * len(cols))})", [r[c] for c in cols])
    con.commit()
    con.close()
    meta = {"run_log_table": "run_log", "run_log_backend": "sqlite", "run_log_database": str(db)}
    return SimpleNamespace(metadata=meta)


def test_catch_up_reads_the_table_within_the_window_once_per_process(sqlite_contract, monkeypatch):
    fake = FakePlatform()
    monkeypatch.setattr(tr, "_post", fake)
    monkeypatch.setattr(tr, "_done", set())
    tr.catch_up_once(sqlite_contract, "polars", CFG, ENDPOINT, {}, "dev")
    assert sorted(p["source_run_id"] for p in fake.batches[0]) == ["r1", "r2"]
    assert fake.history_only is True  # this run reports the current state itself
    tr.catch_up_once(sqlite_contract, "polars", CFG, ENDPOINT, {}, "dev")  # same process: no second pass
    assert len(fake.batches) == 1


def test_catch_up_can_be_switched_off(sqlite_contract, monkeypatch):
    fake = FakePlatform()
    monkeypatch.setattr(tr, "_post", fake)
    monkeypatch.setattr(tr, "_done", set())
    tr.catch_up_once(sqlite_contract, "polars", dict(CFG, replay={"enabled": False}), ENDPOINT, {}, "dev")
    assert not fake.batches


def test_catch_up_never_raises(monkeypatch):
    monkeypatch.setattr(tr, "_done", set())
    broken = SimpleNamespace(metadata={"run_log_table": "t", "run_log_backend": "sqlite", "run_log_database": 5})
    tr.catch_up_once(broken, "polars", CFG, ENDPOINT, {}, "dev")  # must not raise


def test_backfill_imports_the_window(sqlite_contract, monkeypatch):
    fake = FakePlatform(held={"r1"})
    monkeypatch.setattr(tr, "_post", fake)
    r = tr.backfill(
        backend="sqlite",
        table="run_log",
        environment="dev",
        endpoint=ENDPOINT,
        api_key="k",
        database=sqlite_contract.metadata["run_log_database"],
    )
    assert (r["listed"], r["missing"]) == (2, 1)
    assert [p["source_run_id"] for p in fake.batches[0]] == ["r2"]


def test_backfill_needs_a_key(monkeypatch):
    monkeypatch.delenv("LAKELOGIC_CLOUD_API_KEY", raising=False)
    monkeypatch.delenv("LAKELOGIC_API_KEY", raising=False)
    with pytest.raises(ValueError, match="API key"):
        tr.backfill(backend="sqlite", table="t", environment="dev", endpoint=ENDPOINT)


def test_catch_up_reads_two_days_not_thirty(sqlite_contract, monkeypatch):
    seen = {}
    monkeypatch.setattr(tr, "_done", set())
    monkeypatch.setattr(tr, "read_rows", lambda *a, **k: seen.update(k) or [])
    tr.catch_up_once(sqlite_contract, "polars", CFG, ENDPOINT, {}, "dev")
    assert seen["since_days"] == tr.CATCH_UP_WINDOW_DAYS == 2


def test_backfill_is_not_history_only(sqlite_contract, monkeypatch):
    fake = FakePlatform()
    monkeypatch.setattr(tr, "_post", fake)
    tr.backfill(
        backend="sqlite",
        table="run_log",
        environment="dev",
        endpoint=ENDPOINT,
        api_key="k",
        database=sqlite_contract.metadata["run_log_database"],
    )
    assert fake.history_only is False
