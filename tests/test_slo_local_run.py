"""A local run (LAKELOGIC_TABLE_ROOT + LAKELOGIC_RUN_LOG_DIR, LakeLogic's own demo refresh) has no
catalog and no endpoint: service level checks read the tables where the pipeline wrote them, and
the results are written as ingest files instead of being dropped."""

import json
from types import SimpleNamespace

from lakelogic.core import run_log
from lakelogic.core.slo import _local_or


def test_catalog_style_path_reads_the_local_delta_folder(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", str(tmp_path))
    assert _local_or("`acme_housing`.bronze/bronze_jobs") == f"{tmp_path}/acme_housing/bronze/bronze_jobs"


def test_without_a_local_root_paths_are_untouched(monkeypatch):
    monkeypatch.delenv("LAKELOGIC_TABLE_ROOT", raising=False)
    assert _local_or("`acme_housing`.bronze/bronze_jobs") == "`acme_housing`.bronze/bronze_jobs"
    assert _local_or("abfss://x@y/z") == "abfss://x@y/z"


def test_local_run_writes_each_entity_as_an_ingest_file(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKELOGIC_RUN_LOG_DIR", str(tmp_path))
    registry = SimpleNamespace(observatory=None, domain="housing", system="repairs")
    results = [
        SimpleNamespace(
            entity="gold_jobs",
            layer="gold",
            check_type="freshness",
            passed=True,
            delay_minutes=2.0,
            slo_max_minutes=60,
            message="",
        ),
        SimpleNamespace(
            entity="silver_jobs",
            layer="silver",
            check_type="freshness",
            passed=False,
            delay_minutes=90.0,
            slo_max_minutes=60,
            message="",
        ),
    ]
    assert run_log.emit_slo_report(registry, results, environment="dev") == 2
    rows = {json.loads(f.read_text())["dataset"]: json.loads(f.read_text()) for f in tmp_path.glob("ingest_*.json")}
    assert rows["gold_jobs"]["status"] == "success"
    assert rows["silver_jobs"]["status"] == "failed"
    assert rows["silver_jobs"]["metadata"]["slo_json"]["freshness"]["seconds"] == 5400.0
    assert rows["gold_jobs"]["metadata"]["record_type"] == "slo_check"


def test_without_a_local_dir_and_no_observatory_nothing_is_written(monkeypatch, tmp_path):
    monkeypatch.delenv("LAKELOGIC_RUN_LOG_DIR", raising=False)
    registry = SimpleNamespace(observatory=None, domain="housing", system="repairs")
    assert run_log.emit_slo_report(registry, [], environment="dev") == 0


def test_a_path_already_resolved_to_a_folder_is_untouched(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", str(tmp_path))
    resolved = str(tmp_path / "acme_housing" / "gold" / "gold_jobs")
    assert _local_or(resolved) == resolved


def test_a_table_reference_reads_the_local_delta_folder(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", str(tmp_path))
    assert _local_or("table:`acme_housing`.bronze.bronze_jobs") == f"{tmp_path}/acme_housing/bronze/bronze_jobs"
