"""Which files a document source reads: every file of that kind, whatever its extension or case."""

import pytest

from lakelogic import DataProcessor

FILES = ["a.jpg", "b.JPG", "c.png", "sub/d.jpeg", "notes.txt", "e.pdf", "SCAN.PDF", "INV-1.pdf"]


def _names(tmp_path, pattern, fmt, **source):
    for name in FILES:
        f = tmp_path / "landing" / name
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"x")
    processor = DataProcessor(
        {
            "version": "1.0",
            "dataset": "docs",
            "info": {"title": "docs", "table_name": "docs"},
            "source": {
                "type": "landing",
                "path": f"{(tmp_path / 'landing').as_posix()}/{pattern}",
                "format": fmt,
                **source,
            },
            "model": {"fields": [{"name": "file_path", "type": "string"}]},
        },
        engine="polars",
    )
    found = processor._matching_source_files(processor.contract.source.path) or []
    return sorted(f["path"].replace("\\", "/").rsplit("/", 1)[-1] for f in found)


@pytest.mark.parametrize(
    "pattern, fmt, expected",
    [
        ("**/*", "image", ["a.jpg", "b.JPG", "c.png", "d.jpeg"]),
        ("**/*.jpg", "image", ["a.jpg", "b.JPG"]),
        ("**/*.pdf", "pdf", ["INV-1.pdf", "SCAN.PDF", "e.pdf"]),
        ("INV-*.pdf", "pdf", ["INV-1.pdf"]),
        ("**/*", "docx", []),
    ],
)
def test_documents_match_by_kind(tmp_path, pattern, fmt, expected):
    assert _names(tmp_path, pattern, fmt) == expected


def test_other_formats_keep_their_pattern_as_written(tmp_path):
    assert _names(tmp_path, "*.txt", "csv") == ["notes.txt"]


def test_partitioned_photos_are_found_when_the_path_names_no_extension(tmp_path):
    from lakelogic.core.models import SourcePartition

    day = tmp_path / "landing" / "2026" / "12" / "12"
    day.mkdir(parents=True)
    for name in ("p.JPG", "q.png", "notes.txt"):
        (day / name).write_bytes(b"x")
    processor = DataProcessor(
        {
            "version": "1.0",
            "dataset": "docs",
            "info": {"title": "docs", "table_name": "docs"},
            "source": {"type": "landing", "path": f"{(tmp_path / 'landing').as_posix()}/**/*", "format": "image"},
            "model": {"fields": [{"name": "file_path", "type": "string"}]},
        },
        engine="polars",
    )
    found = processor._expand_partitioned_paths(
        processor.contract.source.path,
        SourcePartition(format="%Y/%m/%d"),
        override_start="2026-12-12",
        override_end="2026-12-12",
    )
    assert sorted(f["path"].replace("\\", "/").rsplit("/", 1)[-1] for f in found) == ["p.JPG", "q.png"]
