"""An alert for an event no run sends used to stay silent without a word (2027-01-01)."""

import inspect
import re

import polars as pl
import pytest
import yaml
from typer.testing import CliRunner

from lakelogic import DataProcessor
from lakelogic.cli.main import app
from lakelogic.core.contract_mistakes import SENT_EVENTS, alerts_never_sent


def _contract(*events):
    return {
        "version": "1.0.0",
        "info": {"title": "Orders", "table_name": "orders", "owner": "sales", "version": "1.0.0"},
        "model": {"fields": [{"name": "id", "type": "integer"}]},
        "quarantine": {
            "enabled": True,
            "notifications_enabled": False,
            "notifications": [{"type": "slack", "target": "#data", "on_events": list(events)}],
        },
    }


@pytest.mark.parametrize("event", [*SENT_EVENTS, "dataset_quality_check"])
def test_an_event_a_run_sends_is_not_reported(event):
    assert alerts_never_sent(_contract(event)) == []


@pytest.mark.parametrize(
    "event, hint",
    [
        ("schema_change", "The events are"),
        ("failed", "Did you mean `failure`?"),
        ("drift", "Did you mean `schema_drift`?"),
        ("quarantin", "Did you mean `quarantine`?"),
        ("success", "The events are"),
        ("*", "Name each event"),
    ],
)
def test_an_event_no_run_sends_is_reported_with_what_to_write(event, hint):
    (found,) = alerts_never_sent(_contract("quarantine", event))
    assert f"`{event}`" in found and hint in found and "notifications[0].on_events" in found


@pytest.mark.parametrize("doc", [None, {}, {"quarantine": None}, {"quarantine": {"notifications": ["x", {}]}}])
def test_a_contract_without_alerts_is_fine(doc):
    assert alerts_never_sent(doc) == []


def test_the_list_is_what_the_processor_really_sends():
    sent = set(re.findall(r'self\.notify\(event="(\w+)"', inspect.getsource(DataProcessor)))
    assert sent - {"dataset_quality_check"} <= set(SENT_EVENTS)
    assert set(SENT_EVENTS) - {"failure"} <= sent


def test_a_run_says_so_and_still_runs():
    processor = DataProcessor(_contract("schema_change"), engine="polars")
    result = processor.run(pl.DataFrame({"id": [1, 2]}))
    assert len(result.good) == 2
    assert any("schema_change" in w for w in processor._contract_warnings)


def test_validate_says_so_and_still_passes(tmp_path):
    path = tmp_path / "orders.yaml"
    path.write_text(yaml.safe_dump(_contract("failed")), encoding="utf-8")
    result = CliRunner().invoke(app, ["validate", "--contract", str(path)])
    assert result.exit_code == 0, result.output
    assert "`failed`" in result.output
