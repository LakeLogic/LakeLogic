"""`format: jsonl` is NDJSON by its other name, on every engine.

Found 2026-12-10 by the Studio rehearsal: a landing folder declared `format: jsonl` was read with
the CSV reader ("could not parse `"n":"b"}` as dtype `str`"), while `format: ndjson` worked. The
polars/duckdb loader keyed every reader on "ndjson" and a folder path has no extension to fall
back on.
"""

from __future__ import annotations

import pytest

from lakelogic import DataProcessor


def _landing(tmp_path, ext: str = "jsonl"):
    land = tmp_path / "land"
    land.mkdir()
    (land / f"a.{ext}").write_text('{"id":1,"n":"a"}\n{"id":2,"n":"b"}\n', encoding="utf-8")
    return land


def _contract(land, fmt: str) -> dict:
    return {
        "version": "1.0",
        "info": {"title": "jsonl landing"},
        "source": {"type": "landing", "path": land.as_posix(), "format": fmt},
        "model": {"fields": [{"name": "id", "type": "integer"}, {"name": "n", "type": "string"}]},
    }


def _good(result):
    return getattr(result, "good", result)


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
@pytest.mark.parametrize("fmt", ["jsonl", "ndjson"])
def test_a_jsonl_folder_reads_like_ndjson(tmp_path, engine, fmt):
    land = _landing(tmp_path)
    good = _good(DataProcessor(_contract(land, fmt), engine=engine).run_source(land.as_posix()))
    assert len(good) == 2
    assert sorted(good["n"].to_list()) == ["a", "b"]


def test_a_jsonl_folder_reads_like_ndjson_on_spark(tmp_path):
    from pyspark.sql import SparkSession

    SparkSession.builder.getOrCreate()
    land = _landing(tmp_path)
    good = _good(DataProcessor(_contract(land, "jsonl"), engine="spark").run_source(land.as_posix()))
    assert good.count() == 2
