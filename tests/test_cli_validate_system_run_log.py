"""`lakelogic validate -c` reads the run log from the contract's `_system.yaml`, as the pipeline
does: an incremental contract in a mesh validated on its own must not fail as having no run log."""

from typer.testing import CliRunner

from lakelogic.cli.main import app

CONTRACT = """version: 1.0.0
info:
  title: orders
  target_layer: bronze
source:
  type: landing
  path: /landing/orders
  format: csv
  load_mode: incremental
model:
  fields:
    - name: id
      type: string
"""


def _mesh(tmp_path, system_metadata: str):
    system_dir = tmp_path / "contracts" / "sales" / "pos"
    contract_dir = system_dir / "contracts" / "bronze"
    contract_dir.mkdir(parents=True)
    (system_dir / "_system.yaml").write_text(f"domain: sales\nsystem: pos\n{system_metadata}", encoding="utf-8")
    c = contract_dir / "bronze_orders.yaml"
    c.write_text(CONTRACT, encoding="utf-8")
    return c


def test_run_log_from_system_yaml_passes(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKELOGIC_SKIP_INCREMENTAL_CHECK", raising=False)
    c = _mesh(tmp_path, "metadata:\n  run_log_table: '{domain_catalog}.lakelogic_run_log'\n")
    result = CliRunner().invoke(app, ["validate", "-c", str(c)])
    assert result.exit_code == 0, result.output


def test_no_run_log_anywhere_still_fails(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKELOGIC_SKIP_INCREMENTAL_CHECK", raising=False)
    c = _mesh(tmp_path, "metadata:\n  run_log_backend: spark\n")
    result = CliRunner().invoke(app, ["validate", "-c", str(c)])
    assert result.exit_code != 0
    assert "run-log backend" in result.output
