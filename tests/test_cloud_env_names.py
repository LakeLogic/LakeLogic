"""One pair of telemetry variables: LAKELOGIC_CLOUD_ENDPOINT / LAKELOGIC_CLOUD_API_KEY."""

from lakelogic.core import observatory_spool as sp
from lakelogic.core.registry import _validate_observatory_config

_ALL = ("LAKELOGIC_CLOUD_ENDPOINT", "LAKELOGIC_CLOUD_API_KEY", "LAKELOGIC_OBSERVATORY_ENDPOINT", "LAKELOGIC_API_KEY")


def _clear(mp):
    for v in _ALL:
        mp.delenv(v, raising=False)


def test_registry_check_uses_the_cloud_pair_when_yaml_names_old_vars(monkeypatch):
    """The 2026-12-05 bug: YAML named the old vars, the job set the cloud pair, and the check disabled telemetry."""
    _clear(monkeypatch)
    monkeypatch.setenv("LAKELOGIC_CLOUD_ENDPOINT", "https://x.test/ingest")
    monkeypatch.setenv("LAKELOGIC_CLOUD_API_KEY", "k")
    cfg = _validate_observatory_config(
        {"enabled": True, "endpoint": "${LAKELOGIC_OBSERVATORY_ENDPOINT}", "api_key": "${LAKELOGIC_API_KEY}"}
    )
    assert cfg["enabled"] is True and cfg["endpoint"] == "https://x.test/ingest" and cfg["api_key"] == "k"


def test_old_names_still_work(monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("LAKELOGIC_OBSERVATORY_ENDPOINT", "https://old.test/ingest")
    monkeypatch.setenv("LAKELOGIC_API_KEY", "old")
    cfg = sp.resolve_observatory_config({"enabled": True})
    assert cfg["endpoint"] == "https://old.test/ingest" and cfg["api_key"] == "old"


def test_cloud_pair_wins_over_old(monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("LAKELOGIC_CLOUD_API_KEY", "new")
    monkeypatch.setenv("LAKELOGIC_API_KEY", "old")
    assert sp.cloud_env(sp.ENV_API_KEY) == "new"
