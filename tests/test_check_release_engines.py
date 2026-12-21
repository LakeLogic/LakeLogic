"""The release stops when .venv holds another Polars or DuckDB than uv.lock names."""

import importlib.util
from importlib.metadata import version
from pathlib import Path

_PATH = Path(__file__).resolve().parents[1] / "scripts" / "check_release_engines.py"
_SPEC = importlib.util.spec_from_file_location("check_release_engines", _PATH)
check = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(check)


def _lock(tmp_path, **versions):
    path = tmp_path / "uv.lock"
    path.write_text("".join(f'[[package]]\nname = "{n}"\nversion = "{v}"\n' for n, v in versions.items()))
    return path


def test_the_locked_versions_pass(tmp_path):
    assert check.main([str(_lock(tmp_path, polars=version("polars"), duckdb=version("duckdb")))]) == 0


def test_another_version_stops_the_release_and_says_what_to_install(tmp_path, capsys):
    assert check.main([str(_lock(tmp_path, polars="0.0.1", duckdb=version("duckdb")))]) == 1
    said = capsys.readouterr().out
    assert f"installed {version('polars')}, uv.lock 0.0.1" in said
    assert "polars==0.0.1" in said and "duckdb==" not in said
