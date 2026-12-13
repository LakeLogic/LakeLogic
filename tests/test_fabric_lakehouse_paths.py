"""``Files/...`` is a Spark path on Fabric; Python opens it under ``/lakehouse/default``."""

from lakelogic.core.processor import DataProcessor
from lakelogic.pipeline import landing_lifecycle as ll


def _fabric(tmp_path, monkeypatch):
    mount = tmp_path / "default"
    (mount / "Files/landing/t").mkdir(parents=True)
    doc = mount / "Files/landing/t/a.docx"
    doc.write_text("x")
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    monkeypatch.setattr(ll, "LAKEHOUSE_MOUNT", mount.as_posix())
    return mount, doc


def test_a_document_is_opened_at_the_mount_and_keeps_its_own_path(tmp_path, monkeypatch):
    _fabric(tmp_path, monkeypatch)
    opened = []

    def extract(path, _config):
        opened.append(open(path).read())
        return [{"file_path": path, "total": "1"}]

    rows = DataProcessor._extract_file_via_spark(None, "Files/landing/t/a.docx", None, extract)
    assert opened == ["x"] and rows == [{"file_path": "Files/landing/t/a.docx", "total": "1"}]


def test_a_loaded_document_is_archived_inside_the_lakehouse(tmp_path, monkeypatch):
    mount, doc = _fabric(tmp_path, monkeypatch)
    done, failed = ll.apply(
        ["Files/landing/t/a.docx"],
        action="move",
        landing_path="Files/landing/t/**/*",
        entity="t",
        outcome="success",
        archive_root="Files/archive",
    )
    assert (done, failed) == (1, []) and not doc.exists()
    assert (mount / "Files/archive/t/success/a.docx").is_file()


def test_paths_off_fabric_are_unchanged(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert ll.mounted("Files/a.pdf") == "Files/a.pdf" and ll.mounted("/x/a.pdf") == "/x/a.pdf"
    _fabric(tmp_path, monkeypatch)
    assert ll.mounted("abfss://c@a/Files/a.pdf") == "abfss://c@a/Files/a.pdf"
    (tmp_path / "work" / "Files").mkdir()  # a project with its own Files folder keeps it
    assert ll.mounted("Files/a.pdf") == "Files/a.pdf"
