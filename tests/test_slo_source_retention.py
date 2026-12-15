"""The source system's retention: does it hold records longer than its own period?

Measured on what the source sent in its last full load, as landed in bronze. Anything that
cannot measure it says why, and never reads as within the period."""

import datetime
from types import SimpleNamespace

import polars as pl
import pytest

from lakelogic.core import slo
from lakelogic.core.slo import SLOValidator

# Real time, not a frozen clock: polars reads a patched datetime class as a date.
_TODAY = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, hour=0, minute=0, second=0, microsecond=0)
LOAD_OLD = _TODAY - datetime.timedelta(days=14)
LOAD_NEW = _TODAY - datetime.timedelta(days=1)


def _years(n):
    return _TODAY - datetime.timedelta(days=366 * n)


@pytest.fixture(autouse=True)
def _frozen(monkeypatch):
    monkeypatch.setattr(slo, "resolve_materialization_path", lambda **k: f"/warehouse/{k['entity']}")
    monkeypatch.setattr(slo, "to_sql_table_ref", lambda path, engine: path)
    monkeypatch.setattr(SLOValidator, "_resolve_storage_opts", lambda self, path: {})


def _contract(entity, layer="bronze", load_mode=None, retention=None):
    doc = {}
    if load_mode:
        doc["source"] = {"load_mode": load_mode}
    if retention:
        doc["compliance"] = {"retention": retention}
    return SimpleNamespace(layer=layer, entity=entity, contract_dict=doc)


def _registry(contracts, retention):
    return SimpleNamespace(
        domain="d",
        system="s",
        retention=retention,
        slo=SimpleNamespace(freshness={}),
        storage=SimpleNamespace(bronze_root=None, silver_root=None, gold_root=None),
        get_active_contracts=lambda: contracts,
    )


def _source(monkeypatch, tables):
    monkeypatch.setattr(slo, "_read_delta_local", lambda path, storage_options=None: tables[path.rsplit("/", 1)[1]])


def _source_rows(results):
    return {r.entity: r for r in results if r.layer == "source"}


def test_a_source_holding_records_older_than_its_period_is_a_breach(monkeypatch):
    # The 9-year-old record arrived in an OLDER load only; the last load holds a 7-year-old one.
    _source(
        monkeypatch,
        {
            "people": pl.DataFrame(
                {
                    "created_at": [_years(9), _years(7), _years(1)],
                    "_lakelogic_loaded_at": [LOAD_OLD, LOAD_NEW, LOAD_NEW],
                }
            )
        },
    )
    reg = _registry([_contract("people")], {"source": "P6Y"})
    row = _source_rows(SLOValidator(reg, polars=True).check_retention())["people"]
    assert row.passed is False and row.status == "BREACHED"
    assert _years(7).date().isoformat() in row.message and "older than P6Y" in row.message
    assert "rows the source sent" in row.message
    assert row.retention_source == "domain" and row.retention_period == "P6Y"


def test_the_lineage_stamp_marks_the_last_load_too(monkeypatch):
    _source(
        monkeypatch,
        {
            "people": pl.DataFrame(
                {"created_at": [_years(9), _years(1)], "_lakelogic_processed_at": [LOAD_OLD, LOAD_NEW]}
            )
        },
    )
    row = _source_rows(SLOValidator(_registry([_contract("people")], {"source": "P6Y"}), polars=True).check_retention())
    assert row["people"].passed is True


def test_a_source_inside_its_period_passes(monkeypatch):
    _source(monkeypatch, {"people": pl.DataFrame({"created_at": [_years(2)], "_lakelogic_loaded_at": [LOAD_NEW]})})
    reg = _registry([_contract("people")], {"source": "P6Y"})
    row = _source_rows(SLOValidator(reg, polars=True).check_retention())["people"]
    assert row.passed is True and row.status == "OK"


@pytest.mark.parametrize(
    "contract, reason",
    [
        (_contract("people", load_mode="incremental"), "incremental load"),
        (_contract("people", retention={"period": "P6Y", "starts": "relationship_ended"}), "relationship ends"),
    ],
)
def test_what_cannot_be_measured_says_why(monkeypatch, contract, reason):
    _source(monkeypatch, {"people": pl.DataFrame({"created_at": [_years(9)], "_lakelogic_loaded_at": [LOAD_NEW]})})
    row = _source_rows(SLOValidator(_registry([contract], {"source": "P6Y"}), polars=True).check_retention())["people"]
    assert row.passed is None and row.status == "SKIPPED"
    assert reason in row.message


def test_a_load_stamp_alone_never_passes(monkeypatch):
    _source(monkeypatch, {"people": pl.DataFrame({"name": ["a"], "_lakelogic_loaded_at": [LOAD_NEW]})})
    reg = _registry([_contract("people")], {"source": "P6Y"})
    row = _source_rows(SLOValidator(reg, polars=True).check_retention())["people"]
    assert row.passed is None and "no record date" in row.message


def test_no_load_stamp_means_the_last_load_cannot_be_found(monkeypatch):
    _source(monkeypatch, {"people": pl.DataFrame({"created_at": [_years(1)]})})
    reg = _registry([_contract("people")], {"source": "P6Y"})
    row = _source_rows(SLOValidator(reg, polars=True).check_retention())["people"]
    assert row.passed is None and "no load time" in row.message


def test_only_bronze_is_measured_and_nothing_without_a_source_period(monkeypatch):
    _source(monkeypatch, {"people": pl.DataFrame({"created_at": [_years(1)], "_lakelogic_loaded_at": [LOAD_NEW]})})
    contracts = [_contract("people"), _contract("people_silver", layer="silver")]
    assert set(_source_rows(SLOValidator(_registry(contracts, {"source": "P6Y"}), polars=True).check_retention())) == {
        "people"
    }
    assert _source_rows(SLOValidator(_registry(contracts, {"bronze": "P10Y"}), polars=True).check_retention()) == {}


def _emit(monkeypatch, results):
    import types

    import lakelogic.core.observatory_spool as spool
    from lakelogic.core import run_log

    cfg = {"enabled": True, "endpoint": "https://obs.invalid/ingest", "api_key": "k"}
    monkeypatch.setattr(spool, "resolve_observatory_config", lambda _x: cfg)
    monkeypatch.setattr(spool, "spool_payload", lambda *a, **k: None)
    monkeypatch.setattr(spool, "flush_spool", lambda *a, **k: None)
    monkeypatch.setattr(run_log, "_lakelogic_version", lambda: "test")
    sent = []
    monkeypatch.setattr(
        "requests.post", lambda url, json=None, **kw: sent.append(json) or types.SimpleNamespace(status_code=200)
    )
    run_log.emit_slo_report(types.SimpleNamespace(observatory={}, domain="d", system="s"), results, environment="dev")
    return sent


def test_the_source_reading_reaches_the_platform_as_its_own_row(monkeypatch):
    from lakelogic.core.slo import SLOCheckResult

    bronze = SLOCheckResult(
        layer="bronze",
        entity="people",
        check_type="retention",
        status="OK",
        passed=True,
        retention_period="P10Y",
        retention_age_minutes=10.0,
        retention_limit_minutes=99.0,
    )
    source = SLOCheckResult(
        layer="source",
        entity="people",
        check_type="retention",
        status="BREACHED",
        passed=False,
        retention_period="P6Y",
        retention_age_minutes=100.0,
        retention_limit_minutes=50.0,
        latest_ts="2019-12-01T00:00:00+00:00",
        retention_source="domain",
    )
    sent = {p["tier"]: p for p in _emit(monkeypatch, [bronze, source])}
    assert sent["bronze"]["metadata"]["slo_json"]["retention"]["pass"] is True
    src = sent["source"]["metadata"]["slo_json"]["retention"]
    assert src["pass"] is False and src["oldest"].startswith("2019-12-01")


def test_an_unmeasurable_source_says_why_and_claims_no_verdict(monkeypatch):
    from lakelogic.core.slo import SLOCheckResult

    source = SLOCheckResult(
        layer="source",
        entity="people",
        check_type="retention",
        status="SKIPPED",
        passed=None,
        message="not measurable: incremental load",
        retention_period="P6Y",
        retention_limit_minutes=50.0,
    )
    (payload,) = _emit(monkeypatch, [source])
    section = payload["metadata"]["slo_json"]["retention"]
    assert section["not_measurable"] == "incremental load" and "pass" not in section
