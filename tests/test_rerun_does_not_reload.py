"""A rerun must not load what an earlier run already loaded (LakeConform conformance, 2026-12-10).

1. ``run_log_watermark_unresolved``: a local delta run log named catalog-style was WRITTEN to
   its folder under LAKELOGIC_TABLE_ROOT but READ by the bare name, so no watermark was ever
   found and every rerun re-read every landing file (append bronzes doubled).
2. An incremental table source with a catalog (``table:``) target looked for the target's
   ``_delta_log`` at the literal ``table:...`` string off Spark, never found it, and every
   silver re-read all of bronze.
3. ``stream_file_source_rereads``: a ``kind: files`` stream had no checkpoint off Spark.
"""

import os
import time
from datetime import datetime
import types
from pathlib import Path

import polars as pl
import pytest
import yaml

from lakelogic import DataProcessor
from lakelogic.core.processor import commit_file_checkpoint, read_file_checkpoint
from lakelogic.core.run_log import _write_run_log_table, get_last_run_watermark


def _report(mtime: float) -> dict:
    return {
        "run_id": "r1",
        "timestamp": "2026-12-10T00:00:00+00:00",
        "engine": "polars",
        "contract": "bronze_x",
        "stage": "bronze",
        "dataset": "bronze_x",
        "data_layer": "bronze",
        "status": "success",
        "counts": {"source": 1, "total": 1, "good": 1, "quarantined": 0},
        "max_source_mtime": mtime,
    }


def test_delta_run_log_catalog_name_reads_back_where_it_was_written(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", str(tmp_path / "tables"))
    contract = types.SimpleNamespace(metadata={"run_log_table": "`acme_dev`.lakelogic.lakelogic_run_log"})

    written = _write_run_log_table(_report(1765324800.0), contract, engine_name="polars")

    assert written and Path(written, "_delta_log").is_dir()
    assert Path(written) == tmp_path / "tables" / "acme_dev" / "lakelogic" / "lakelogic_run_log"
    assert (
        get_last_run_watermark(
            contract, "bronze_x", "bronze", engine_name="polars", dataset="bronze_x", data_layer="bronze"
        )
        == 1765324800.0
    )


def test_delta_run_log_path_name_unchanged(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("LAKELOGIC_TABLE_ROOT", raising=False)
    target = (tmp_path / "logs" / "run_log").as_posix()
    contract = types.SimpleNamespace(metadata={"run_log_table": target})
    assert _write_run_log_table(_report(5.0), contract, engine_name="polars") == target
    assert get_last_run_watermark(contract, "bronze_x", "bronze", dataset="bronze_x") == 5.0


def test_incremental_table_source_with_catalog_target_reads_only_new_rows(tmp_path: Path, monkeypatch):
    from deltalake import write_deltalake

    root = tmp_path / "tables"
    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", str(root))
    monkeypatch.chdir(tmp_path)
    bronze = root / "cat" / "bronze" / "bronze_x"
    write_deltalake(
        str(bronze),
        pl.DataFrame(
            {"id": ["1", "2"], "_lakelogic_processed_at": ["2026-12-01T00:00:00", "2026-12-01T00:00:00"]}
        ).to_arrow(),
    )
    contract = {
        "version": "1.0.0",
        "info": {"title": "silver_x"},
        "dataset": "silver_x",
        "model": {"fields": [{"name": "id", "type": "string"}]},
        "source": {
            "type": "table",
            "path": "table:cat.bronze.bronze_x",
            "load_mode": "incremental",
            "watermark_field": "_lakelogic_processed_at",
        },
        "materialization": {"strategy": "append", "format": "delta", "target_path": "table:cat.silver.silver_x"},
        "metadata": {"run_log_dir": (tmp_path / "runs").as_posix()},
    }
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(contract))

    p = DataProcessor(contract=str(path), engine="polars")
    r = p.run_source()
    assert len(r.good) == 2
    p.materialize(r.good, r.bad)
    assert (root / "cat" / "silver" / "silver_x" / "_delta_log").is_dir()

    # A later bronze batch: only its row is new.
    write_deltalake(
        str(bronze),
        pl.DataFrame({"id": ["3"], "_lakelogic_processed_at": ["2999-01-01T00:00:00"]}).to_arrow(),
        mode="append",
    )
    r2 = DataProcessor(contract=str(path), engine="polars").run_source()
    assert sorted(r2.good["id"].to_list()) == ["3"]


def _stream_contract(tmp_path: Path) -> Path:
    contract = {
        "version": "1.0.0",
        "info": {"title": "t"},
        "dataset": "t",
        "model": {"fields": [{"name": "a", "type": "string"}]},
        "source": {
            "type": "stream",
            "path": (tmp_path / "land").as_posix(),
            "format": "ndjson",
            "options": {"kind": "files", "checkpoint": (tmp_path / "ck").as_posix(), "trigger": "available_now"},
        },
        "materialization": {"strategy": "append", "format": "delta", "target_path": (tmp_path / "out").as_posix()},
        "metadata": {"run_log_dir": (tmp_path / "runs").as_posix()},
    }
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(contract))
    return path


def _land(path: Path, rows: list, mtime: float = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f'{{"a":"{r}"}}\n' for r in rows))
    if mtime is not None:
        os.utime(path, (mtime, mtime))


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_file_stream_reads_each_file_once_off_spark(tmp_path: Path, monkeypatch, engine):
    monkeypatch.chdir(tmp_path)
    contract = _stream_contract(tmp_path)
    _land(tmp_path / "land" / "d=2026-12-02" / "f1.ndjson", ["1", "2"])

    p = DataProcessor(contract=str(contract), engine=engine)
    r = p.run_source()
    assert len(r.good) == 2
    p.materialize(r.good, r.bad)
    assert len(read_file_checkpoint((tmp_path / "ck").as_posix())) == 1

    # Rerun with nothing new: nothing read.
    p2 = DataProcessor(contract=str(contract), engine=engine)
    assert len(p2.run_source().good) == 0

    # A file landed LATER into an OLDER folder with an old mtime is still read (Spark semantics).
    _land(tmp_path / "land" / "d=2026-11-01" / "late.ndjson", ["9"], mtime=time.time() - 86400 * 30)
    p3 = DataProcessor(contract=str(contract), engine=engine)
    r3 = p3.run_source()
    assert len(r3.good) == 1
    p3.materialize(r3.good, r3.bad)
    assert len(read_file_checkpoint((tmp_path / "ck").as_posix())) == 2


def test_file_stream_not_committed_until_written(tmp_path: Path, monkeypatch):
    """Read but never materialized (a failed write): the files are read again next run."""
    monkeypatch.chdir(tmp_path)
    contract = _stream_contract(tmp_path)
    _land(tmp_path / "land" / "f1.ndjson", ["1"])
    assert len(DataProcessor(contract=str(contract), engine="polars").run_source().good) == 1
    assert read_file_checkpoint((tmp_path / "ck").as_posix()) == {}
    assert len(DataProcessor(contract=str(contract), engine="polars").run_source().good) == 1


def test_file_checkpoint_commit_accumulates(tmp_path: Path):
    ck = (tmp_path / "ck").as_posix()
    assert read_file_checkpoint(ck) == {}
    commit_file_checkpoint(ck, [{"path": "a", "mtime": 1}])
    commit_file_checkpoint(ck, [{"path": "b", "mtime": 2}])
    assert read_file_checkpoint(ck) == {"a": 1.0, "b": 2.0}


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    _active = SparkSession.getActiveSession()
    if _active is not None and "DeltaSparkSessionExtension" in (_active.conf.get("spark.sql.extensions", "") or ""):
        yield _active
        return
    builder = (
        SparkSession.builder.appName("lakelogic-rerun-tests")
        .master("local[1]")
        .config("spark.sql.warehouse.dir", tmp_path_factory.mktemp("warehouse").as_posix())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
    )
    try:
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception as exc:
        pytest.skip(f"Spark with Delta is unavailable here: {exc}")
    session.sparkContext.setLogLevel("ERROR")
    yield session


def test_spark_silver_in_another_schema_reads_only_new_bronze_rows(spark, tmp_path: Path, monkeypatch):
    """Bronze and silver in different schemas: the max_target watermark must read the silver
    table the contract writes, not `<bronze schema>.<silver table>` (which never exists)."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("LAKELOGIC_TABLE_ROOT", raising=False)
    for schema in ("rr_bronze", "rr_silver"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.sql("DROP TABLE IF EXISTS rr_bronze.bronze_x")
    spark.sql("DROP TABLE IF EXISTS rr_silver.silver_x")
    spark.createDataFrame(
        [("1", datetime(2026, 12, 1)), ("2", datetime(2026, 12, 1))], "id string, _lakelogic_processed_at timestamp"
    ).write.format("delta").saveAsTable("rr_bronze.bronze_x")
    contract = {
        "version": "1.0.0",
        "info": {"title": "silver_x", "table_name": "silver_x"},
        "dataset": "silver_x",
        "model": {"fields": [{"name": "id", "type": "string"}]},
        "source": {
            "type": "table",
            "path": "table:rr_bronze.bronze_x",
            "load_mode": "incremental",
            "watermark_field": "_lakelogic_processed_at",
        },
        "materialization": {"strategy": "append", "format": "delta", "target_path": "table:rr_silver.silver_x"},
        "lineage": {"enabled": True},
        "metadata": {"run_log_dir": (tmp_path / "runs").as_posix()},
    }
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(contract))

    p = DataProcessor(contract=str(path), engine="spark")
    r = p.run_source()
    assert r.good.count() == 2
    p.materialize(r.good, r.bad)

    time.sleep(2)
    spark.createDataFrame([("3", datetime.now())], "id string, _lakelogic_processed_at timestamp").write.format(
        "delta"
    ).mode("append").saveAsTable("rr_bronze.bronze_x")
    r2 = DataProcessor(contract=str(path), engine="spark").run_source()
    assert sorted(row["id"] for row in r2.good.collect()) == ["3"]
