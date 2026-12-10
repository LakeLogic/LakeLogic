"""Incremental partitioned scans list storage ONCE per run, not once per slot.

LakeWell on Dataproc, 2026-12-10: an hourly incremental run listed GCS one hourly folder at a
time from the watermark to now (plus one fs.info per file) and ran past the batch limit, while
the first full load (one recursive listing) took minutes.
"""

import types
from datetime import datetime, timedelta, timezone

import lakelogic.core.processor as proc_mod


def _processor(fmt="json"):
    p = object.__new__(proc_mod.DataProcessor)
    p.contract = types.SimpleNamespace(source=types.SimpleNamespace(type="file", format=fmt))
    return p


def _count_listings(p):
    calls = []
    real = p._expand_source_files

    def spy(path):
        calls.append(path)
        return real(path)

    p._expand_source_files = spy
    return calls


def _cfg(fmt, start=None, end=None, lookback=None, pattern=None):
    return types.SimpleNamespace(
        start_date=start, end_date=end, lookback_days=lookback, file_pattern=pattern, format=fmt
    )


def _touch(root, rel):
    f = root / rel
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text("{}", encoding="utf-8")
    return f


def _names(files):
    return sorted(str(f["path"]).replace("\\", "/").split("/landing/", 1)[1] for f in files)


def test_hourly_incremental_lists_once(tmp_path):
    _touch(tmp_path, "landing/ev/2026/12/01/03/a.json")
    _touch(tmp_path, "landing/ev/2026/12/09/23/b.json")
    p = _processor()
    calls = _count_listings(p)
    files = p._expand_partitioned_paths(str(tmp_path / "landing/ev"), _cfg("%Y/%m/%d/%H", "2026-12-01", "2026-12-09"))
    assert _names(files) == ["ev/2026/12/01/03/a.json", "ev/2026/12/09/23/b.json"]
    assert len(calls) == 1  # 216 hourly slots, one listing


def test_minute_partitions_list_once(tmp_path):
    _touch(tmp_path, "landing/ev/2026/12/01/03/07/a.json")
    p = _processor()
    calls = _count_listings(p)
    files = p._expand_partitioned_paths(
        str(tmp_path / "landing/ev"), _cfg("%Y/%m/%d/%H/%M", "2026-12-01", "2026-12-02")
    )
    assert _names(files) == ["ev/2026/12/01/03/07/a.json"]
    assert len(calls) == 1  # 2,880 minute slots, one listing


def test_window_across_years_roots_at_the_base(tmp_path):
    # An old watermark: no shared folder below the base, so the listing roots at the base.
    _touch(tmp_path, "landing/ev/2025/12/31/a.json")
    _touch(tmp_path, "landing/ev/2026/01/01/b.json")
    _touch(tmp_path, "landing/ev/2024/06/01/old.json")  # before the window
    p = _processor()
    calls = _count_listings(p)
    files = p._expand_partitioned_paths(str(tmp_path / "landing/ev"), _cfg("%Y/%m/%d", "2025-12-31", "2026-01-01"))
    assert _names(files) == ["ev/2025/12/31/a.json", "ev/2026/01/01/b.json"]
    assert calls == [str(tmp_path / "landing/ev").replace("\\", "/") + "/**/*"]


def test_no_watermark_uses_the_lookback_window_in_utc(tmp_path):
    today = datetime.now(timezone.utc)
    _touch(tmp_path, f"landing/ev/{today:%Y/%m/%d}/new.json")
    _touch(tmp_path, f"landing/ev/{today - timedelta(days=40):%Y/%m/%d}/stale.json")
    p = _processor()
    files = p._expand_partitioned_paths(str(tmp_path / "landing/ev"), _cfg("%Y/%m/%d", lookback=30))
    assert _names(files) == [f"ev/{today:%Y/%m/%d}/new.json"]


def test_several_patterns_match_within_one_listing(tmp_path):
    _touch(tmp_path, "landing/ev/2026/12/01/a.json")
    _touch(tmp_path, "landing/ev/2026/12/01/b.jsonl")
    _touch(tmp_path, "landing/ev/2026/12/01/c.csv")
    p = _processor("ndjson")  # derives *.ndjson, *.jsonl, *.json
    calls = _count_listings(p)
    files = p._expand_partitioned_paths(str(tmp_path / "landing/ev"), _cfg("%Y/%m/%d", "2026-12-01", "2026-12-01"))
    assert _names(files) == ["ev/2026/12/01/a.json", "ev/2026/12/01/b.jsonl"]
    assert len(calls) == 1


def test_sibling_folder_sharing_the_prefix_does_not_match(tmp_path):
    _touch(tmp_path, "landing/claims/claim/2026/12/01/a.json")
    _touch(tmp_path, "landing/claims/claim_photo/2026/12/01/p.json")
    p = _processor()
    files = p._expand_partitioned_paths(
        str(tmp_path / "landing/claims/claim"), _cfg("%Y/%m/%d", "2026-12-01", "2026-12-01")
    )
    assert _names(files) == ["claims/claim/2026/12/01/a.json"]


def test_files_in_a_subfolder_of_a_slot_are_not_matched_by_a_name_pattern(tmp_path):
    # Same as the per-slot glob "<slot>/*.json": a nested folder is not part of the slot.
    _touch(tmp_path, "landing/ev/2026/12/01/a.json")
    _touch(tmp_path, "landing/ev/2026/12/01/tmp/b.json")
    p = _processor()
    files = p._expand_partitioned_paths(str(tmp_path / "landing/ev"), _cfg("%Y/%m/%d", "2026-12-01", "2026-12-01"))
    assert _names(files) == ["ev/2026/12/01/a.json"]


def test_cloud_listing_takes_mtimes_from_the_listing_not_one_info_per_file(monkeypatch):
    import sys

    info_calls = []

    class FakeFs:
        def glob(self, path, detail=False):
            assert detail is True
            return {
                "bucket/ev/2026/12/01/a.json": {"type": "file", "updated": "2026-12-01T03:00:00Z"},
                "bucket/ev/2026/12/01": {"type": "directory"},
            }

        def info(self, path):
            info_calls.append(path)
            return {}

    monkeypatch.setitem(
        sys.modules, "fsspec", types.SimpleNamespace(core=types.SimpleNamespace(url_to_fs=lambda u, **k: (FakeFs(), u)))
    )
    p = _processor()
    p._get_cloud_storage_options = lambda path: {}
    files = p._expand_source_files("gs://bucket/ev/**/*")
    assert [f["path"] for f in files] == ["gs://bucket/ev/2026/12/01/a.json"]
    assert info_calls == []
    assert files[0]["mtime"] == datetime(2026, 12, 1, 3, tzinfo=timezone.utc).timestamp()
