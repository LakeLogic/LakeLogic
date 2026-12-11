"""A local ``kind: files`` stream checkpoint needs no fsspec.

fsspec ships only in the ``azure`` extra. A BigQuery image installed as
``lakelogic[polars,cloud,synthetic,documents]`` failed bronze_alpha_telemetry (an NDJSON file
stream on local disk) with "No module named 'fsspec'": the checkpoint read imported it
unconditionally (LakeConform, live 2026-12-11).
"""

from __future__ import annotations

import sys

from lakelogic.core.processor import commit_file_checkpoint, read_file_checkpoint


def test_a_local_checkpoint_reads_and_commits_without_fsspec(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "fsspec", None)  # `import fsspec` now raises ImportError
    ckpt = str(tmp_path / "_checkpoints" / "telemetry")

    assert read_file_checkpoint(ckpt) == {}
    commit_file_checkpoint(ckpt, [{"path": "/landing/a.ndjson", "mtime": 1.5}])
    commit_file_checkpoint(ckpt, [{"path": "/landing/b.ndjson", "mtime": 2}])

    assert read_file_checkpoint(ckpt) == {"/landing/a.ndjson": 1.5, "/landing/b.ndjson": 2.0}
