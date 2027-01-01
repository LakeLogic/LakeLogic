import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lakelogic.core import processor


@pytest.fixture
def documents(monkeypatch, tmp_path):
    spark = Mock()
    monkeypatch.setattr(processor, "_active_spark", lambda: spark)
    monkeypatch.setattr("glob.glob", lambda *args, **kwargs: [])
    monkeypatch.setattr(Path, "is_dir", lambda self: False)
    contract = processor.DataContract(
        version="1.0",
        extraction={"provider": "pdfplumber"},
        metadata={"run_log_dir": str(tmp_path)},
        source=dict(type="landing", format="pdf", path="/Volumes/c/s/v/**/*.pdf", load_mode="incremental"),
    )
    dp = processor.DataProcessor(contract, engine="spark")
    reader = spark.read.format.return_value
    reader.option.return_value = reader
    return dp, reader, reader.load.return_value.select.return_value.collect


def entry(path, seconds=1):
    return SimpleNamespace(path=path, modificationTime=datetime.fromtimestamp(seconds, timezone.utc))


@pytest.mark.parametrize(
    "root,base",
    [
        ("/Volumes/c/s/v", "/Volumes/c/s/v"),
        ("dbfs:/mnt/docs", "dbfs:/mnt/docs"),
        ("/dbfs/mnt/docs", "dbfs:/mnt/docs"),
    ],
)
def test_nested_documents_without_fuse(documents, root, base):
    dp, reader, collect = documents
    uri = "dbfs:" + base.removeprefix("dbfs:")
    collect.return_value = [entry(uri + "/y/m/b x.PDF", 2.5), entry(uri + "/a.pdf"), entry(uri + "/skip.csv")]
    assert dp._matching_source_files(root + "/**/*.pdf") == [
        {"path": root + "/a.pdf", "mtime": 1.0},
        {"path": root + "/y/m/b x.PDF", "mtime": 2.5},
    ]
    assert [c.args for c in reader.option.call_args_list] == [
        ("recursiveFileLookup", "true"),
        ("pathGlobFilter", "*.{[pP][dD][fF]}"),
    ]
    reader.load.assert_called_once_with(base)
    reader.load.return_value.select.assert_called_once_with("path", "modificationTime")


def test_empty_and_failed_listing_are_distinct(documents, monkeypatch):
    dp, _, collect = documents
    warning = Mock()
    monkeypatch.setattr(processor.logger, "warning", warning)
    pattern = dp.contract.source.path
    collect.return_value = []
    assert dp._matching_source_files(pattern) is None
    assert "/Volumes/c/s/v" in str(warning.call_args)
    collect.return_value = [entry("/Volumes/c/s/v/other.txt")]
    assert dp._matching_source_files(pattern) is None
    assert "none end in" in str(warning.call_args)
    collect.side_effect = PermissionError("denied")
    with pytest.raises(PermissionError, match="denied"):
        dp._matching_source_files(pattern)


def test_partition_and_nonrecursive_globs(documents):
    dp, _, collect = documents
    root = "/Volumes/c/s/v"
    collect.return_value = [
        entry(root + "/year=2026/month=07/inv-1.pdf"),
        entry(root + "/inv-2.pdf"),
        entry(root + "/year=2026/month=07/other.pdf"),
    ]
    assert dp._matching_source_files(root + "/**/year=*/**/inv-?.pdf") == [
        {"path": root + "/year=2026/month=07/inv-1.pdf", "mtime": 1}
    ]
    assert dp._matching_source_files(root + "/inv-?.pdf") == [{"path": root + "/inv-2.pdf", "mtime": 1}]


def test_mounted_documents_stay_local(documents, monkeypatch, tmp_path):
    dp, reader, _ = documents
    local = tmp_path / "local.pdf"
    local.write_bytes(b"synthetic")
    monkeypatch.setattr("glob.glob", lambda *args, **kwargs: [str(local)])
    files = dp._matching_source_files(dp.contract.source.path)
    assert Path(files[0]["path"]) == local
    reader.load.assert_not_called()

    path = "/Volumes/c/s/v/local.pdf"
    monkeypatch.setattr("os.path.isfile", lambda name: name == path)
    spark = Mock()
    rows = dp._extract_file_via_spark(spark, path, None, lambda name, cfg: [{"path": name}])
    assert rows == [{"path": path}]
    spark.read.format.assert_not_called()


@pytest.mark.parametrize(
    "path,expected",
    [
        ("/Volumes/c/s/v/a.pdf", "/Volumes/c/s/v/a.pdf"),
        ("dbfs:/mnt/a.pdf", "dbfs:/mnt/a.pdf"),
        ("/dbfs/mnt/a.pdf", "dbfs:/mnt/a.pdf"),
    ],
)
def test_document_bytes_without_fuse(path, expected, monkeypatch):
    monkeypatch.setattr("os.path.isfile", lambda path: False)
    spark = Mock()
    reader = spark.read.format.return_value
    reader.load.return_value.select.return_value.head.return_value = (b"synthetic",)

    def extract(local, config):
        return [{"path": local, "bytes": Path(local).read_bytes()}]

    rows = processor.DataProcessor._extract_file_via_spark(spark, path, None, extract)
    reader.load.assert_called_once_with(expected)
    assert rows == [{"path": path, "bytes": b"synthetic"}]


def test_table_and_non_spark_sources_skip_spark_listing(documents):
    dp, reader, _ = documents
    pattern = dp.contract.source.path
    dp.contract.source.type = "table"
    assert dp._matching_source_files(pattern) is None
    dp.contract.source.type = "landing"
    dp.engine_name = "polars"
    assert dp._matching_source_files(pattern) is None
    reader.load.assert_not_called()


def test_incremental_watermark(documents, monkeypatch):
    dp, _, collect = documents
    root = "/Volumes/c/s/v"
    collect.return_value = [entry(root + "/old.pdf"), entry(root + "/new.pdf", 2.5)]
    dp._hold_reprocess_request = True
    monkeypatch.setattr(dp, "_resolve_source_path", lambda p: p)
    monkeypatch.setattr(dp, "_get_last_source_watermark", lambda: 1.0)

    spark = processor._active_spark()
    session = Mock()
    session.builder.getOrCreate.return_value = spark
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(SparkSession=session))
    read = Mock(return_value=[])
    monkeypatch.setattr(dp, "_read_document_files", read)
    monkeypatch.setattr(dp, "_run_documents", lambda df, path: None)
    dp.run_source()
    read.assert_called_once_with(spark, [root + "/new.pdf"], dp.contract.extraction)


@pytest.mark.parametrize("name", ["a b.pdf", "100%.pdf", "a%20b.pdf", "a+b é.pdf"])
def test_a_file_name_is_used_as_spark_gives_it(documents, name):
    dp, _, collect = documents
    collect.return_value = [entry("dbfs:/Volumes/c/s/v/" + name)]
    assert [f["path"] for f in dp._matching_source_files("/Volumes/c/s/v/*.pdf")] == ["/Volumes/c/s/v/" + name]


def test_a_named_pattern_is_not_narrowed_by_the_format(documents):
    dp, reader, collect = documents
    collect.return_value = [entry("/Volumes/c/s/v/INV-1.scan")]
    assert dp._matching_source_files("/Volumes/c/s/v/INV-*.scan")
    reader.option.assert_called_once_with("recursiveFileLookup", "true")


def test_a_folder_that_is_not_there_yet_has_no_files(documents, monkeypatch):
    dp, _, collect = documents
    warning = Mock()
    monkeypatch.setattr(processor.logger, "warning", warning)
    collect.side_effect = Exception("[PATH_NOT_FOUND] Path does not exist: dbfs:/Volumes/c/s/v. SQLSTATE: 42K03")
    assert dp._matching_source_files("/Volumes/c/s/v/**/*.pdf") is None
    assert "does not exist" in str(warning.call_args)


@pytest.mark.parametrize("load_mode", ["full", "incremental"])
def test_a_folder_named_without_a_wildcard_is_listed(documents, monkeypatch, load_mode):
    dp, _, collect = documents
    root = "/Volumes/c/s/v"
    dp.contract.source.path, dp.contract.source.load_mode = root, load_mode
    collect.return_value = [entry(root + "/a.pdf")]
    dp._hold_reprocess_request = True
    monkeypatch.setattr(dp, "_resolve_source_path", lambda p: p)
    monkeypatch.setattr(dp, "_get_last_source_watermark", lambda: None)
    spark, session = processor._active_spark(), Mock()
    session.builder.getOrCreate.return_value = spark
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(SparkSession=session))
    read = Mock(return_value=[])
    monkeypatch.setattr(dp, "_read_document_files", read)
    monkeypatch.setattr(dp, "_run_documents", lambda df, path: None)
    dp.run_source()
    read.assert_called_once_with(spark, [root + "/a.pdf"], dp.contract.extraction)
