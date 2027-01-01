"""
Tests for the contract gates module.

Covers:
- lakelogic.gates.base (ContractGate, GateResult, GateStatus)
- lakelogic.gates.breaking_change (BreakingChangeGate)
- lakelogic.gates.pii_classification (PIIClassificationGate)
- lakelogic.gates.lineage_break (LineageBreakGate)
- lakelogic.gates.__init__ (re-exports)
"""

import subprocess
from types import SimpleNamespace

import pytest
import yaml

from lakelogic.core.models import DataContract
from lakelogic.gates import GATE_REGISTRY, ContractGate, GateResult
from lakelogic.gates.base import GateStatus
from lakelogic.gates.breaking_change import BreakingChangeGate
from lakelogic.gates.lineage_break import LineageBreakGate
from lakelogic.gates.pii_classification import PIIClassificationGate


# ── Helpers ──────────────────────────────────────────────────────────────────


def _field(name, type_="string", **kwargs):
    """Build a simple field-like object with arbitrary attributes."""
    return SimpleNamespace(name=name, type=type_, **kwargs)


def _contract(fields=None, version="1.0.0"):
    """Build a contract-like object matching what gates expect via getattr."""
    model = SimpleNamespace(fields=fields or [])
    info = SimpleNamespace(version=version, name="test_contract", owner="data-team")
    return SimpleNamespace(model=model, info=info)


# ── Base classes ─────────────────────────────────────────────────────────────


def test_gate_result_passes_is_truthy():
    result = GateResult(gate_name="g", status=GateStatus.PASSED, message="ok")
    assert bool(result) is True


def test_gate_result_warning_is_truthy():
    result = GateResult(gate_name="g", status=GateStatus.WARNING, message="warn")
    assert bool(result) is True


def test_gate_result_failed_is_falsy():
    result = GateResult(gate_name="g", status=GateStatus.FAILED, message="bad")
    assert bool(result) is False


def test_gate_result_skipped_is_falsy():
    result = GateResult(gate_name="g", status=GateStatus.SKIPPED, message="skip")
    assert bool(result) is False


def test_gate_result_default_collections():
    result = GateResult(gate_name="g", status=GateStatus.PASSED, message="ok")
    assert result.details == {}
    assert result.violations == []


def test_contract_gate_is_abstract():
    with pytest.raises(TypeError):
        ContractGate(name="x")  # cannot instantiate ABC directly


def test_contract_gate_base_run_is_noop_when_called_by_subclass():
    class NoopGate(ContractGate):
        def run(self, contract, context=None):
            return super().run(contract, context)

    assert NoopGate("noop").run(object()) is None


def test_gate_status_enum_values():
    assert GateStatus.PASSED.value == "passed"
    assert GateStatus.FAILED.value == "failed"
    assert GateStatus.WARNING.value == "warning"
    assert GateStatus.SKIPPED.value == "skipped"


# ── BreakingChangeGate ───────────────────────────────────────────────────────


def test_breaking_change_skipped_when_no_context():
    gate = BreakingChangeGate()
    contract = _contract(fields=[_field("id", "int")])
    result = gate.run(contract, context=None)

    assert result.status == GateStatus.SKIPPED
    assert "no_baseline" in result.details.get("reason", "")


def test_breaking_change_skipped_when_context_missing_previous_key():
    gate = BreakingChangeGate()
    contract = _contract(fields=[_field("id", "int")])
    result = gate.run(contract, context={"unrelated": "value"})

    assert result.status == GateStatus.SKIPPED


def test_breaking_change_passes_when_previous_is_none():
    gate = BreakingChangeGate()
    contract = _contract(fields=[_field("id", "int")])
    result = gate.run(contract, context={"previous_contract": None})

    assert result.status == GateStatus.PASSED
    assert result.details["version_count"] == 1


def test_breaking_change_passes_when_no_diff():
    gate = BreakingChangeGate()
    fields = [_field("id", "int"), _field("name", "string")]
    contract = _contract(fields=fields, version="1.1.0")
    previous = _contract(fields=list(fields), version="1.0.0")

    result = gate.run(contract, context={"previous_contract": previous})

    assert result.status == GateStatus.PASSED
    assert result.details["fields_checked"] == 2


def test_breaking_change_detects_field_removal():
    gate = BreakingChangeGate()
    current = _contract(fields=[_field("id", "int")], version="2.0.0")
    previous = _contract(
        fields=[_field("id", "int"), _field("removed_col", "string")],
        version="1.0.0",
    )

    result = gate.run(current, context={"previous_contract": previous})

    assert result.status == GateStatus.FAILED
    assert any("removed_col" in v for v in result.violations)


def test_breaking_change_detects_type_change():
    gate = BreakingChangeGate()
    current = _contract(fields=[_field("amount", "string")], version="2.0.0")
    previous = _contract(fields=[_field("amount", "int")], version="1.0.0")

    result = gate.run(current, context={"previous_contract": previous})

    assert result.status == GateStatus.FAILED
    assert any("amount" in v and "int" in v and "string" in v for v in result.violations)


def test_breaking_change_strict_mode_still_fails():
    gate = BreakingChangeGate(strict=True)
    current = _contract(fields=[_field("id", "int")], version="2.0.0")
    previous = _contract(
        fields=[_field("id", "int"), _field("dropped", "string")],
        version="1.0.0",
    )

    result = gate.run(current, context={"previous_contract": previous})

    assert result.status == GateStatus.FAILED


# ── PIIClassificationGate ────────────────────────────────────────────────────


def test_pii_passes_when_no_fields():
    gate = PIIClassificationGate()
    contract = _contract(fields=[])
    result = gate.run(contract)

    assert result.status == GateStatus.PASSED
    assert result.details["fields_checked"] == 0


def test_pii_passes_when_no_pii_fields():
    gate = PIIClassificationGate()
    contract = _contract(fields=[_field("id", "int"), _field("status", "string")])
    result = gate.run(contract)

    assert result.status == GateStatus.PASSED
    assert result.details["pii_fields_checked"] == 0


def test_pii_fails_when_pii_field_missing_masking():
    gate = PIIClassificationGate()
    contract = _contract(fields=[_field("email", "string", pii=True, classification="restricted")])
    result = gate.run(contract)

    assert result.status == GateStatus.FAILED
    assert any("masking" in v for v in result.violations)


def test_pii_fails_when_pii_field_missing_classification():
    gate = PIIClassificationGate()
    contract = _contract(fields=[_field("email", "string", pii=True, masking="hash")])
    result = gate.run(contract)

    assert result.status == GateStatus.FAILED
    assert any("classification" in v for v in result.violations)


def test_pii_fails_with_invalid_classification():
    gate = PIIClassificationGate()
    contract = _contract(fields=[_field("email", "string", pii=True, masking="hash", classification="bogus")])
    result = gate.run(contract)

    assert result.status == GateStatus.FAILED
    assert any("bogus" in v for v in result.violations)


def test_pii_fails_with_invalid_dict_masking_type():
    gate = PIIClassificationGate()
    contract = _contract(
        fields=[
            _field(
                "ssn",
                "string",
                pii=True,
                masking={"type": "not_a_real_strategy"},
                classification="restricted",
            )
        ]
    )
    result = gate.run(contract)

    assert result.status == GateStatus.FAILED
    assert any("not_a_real_strategy" in v for v in result.violations)


def test_pii_passes_with_valid_dict_masking_type():
    gate = PIIClassificationGate()
    contract = _contract(
        fields=[
            _field(
                "ssn",
                "string",
                pii=True,
                masking={"type": "hash"},
                classification="restricted",
            )
        ]
    )
    result = gate.run(contract)

    assert result.status == GateStatus.PASSED
    assert result.details["pii_fields"] == 1


def test_pii_passes_with_compliant_phi_field():
    gate = PIIClassificationGate()
    contract = _contract(
        fields=[_field("diagnosis", "string", phi=True, masking="encrypt", classification="confidential")]
    )
    result = gate.run(contract)

    assert result.status == GateStatus.PASSED
    assert result.details["pii_fields"] == 1
    assert result.details["compliant"] == 1


# ── Real contracts ───────────────────────────────────────────────────────────
# The made-up objects above once had an attribute no real contract has, so the lineage check passed
# its tests and crashed on every contract. Each check is run on a loaded contract here.


def _real(**extra):
    fields = extra.pop("fields", [{"name": "id", "type": "integer"}])
    return DataContract(
        **{"version": "1.0", "dataset": "gold_orders", "info": {"title": "Orders", "version": "1.0.0"}},
        model={"fields": fields},
        **extra,
    )


@pytest.mark.parametrize("name", sorted(GATE_REGISTRY))
@pytest.mark.parametrize("extra", [{}, {"lineage": {"enabled": True}}, {"upstream": ["silver_orders"]}])
def test_every_gate_runs_on_a_real_contract(name, extra, tmp_path):
    contract = _real(**extra)
    result = GATE_REGISTRY[name]().run(contract, context={"contract_root": tmp_path, "previous_contract": contract})
    assert isinstance(result, GateResult)


def test_breaking_change_sees_a_removed_and_a_retyped_field_on_real_contracts():
    before = _real(fields=[{"name": "id", "type": "integer"}, {"name": "total", "type": "double"}])
    after = _real(fields=[{"name": "id", "type": "string"}])
    result = BreakingChangeGate().run(after, context={"previous_contract": before})
    assert result.status == GateStatus.FAILED
    assert len(result.violations) == 2


def test_breaking_change_when_a_required_field_may_now_be_empty():
    before = _real(fields=[{"name": "id", "type": "integer", "required": True}])
    after = _real(fields=[{"name": "id", "type": "integer"}])
    result = BreakingChangeGate().run(after, context={"previous_contract": before})
    assert result.violations == ["No longer required: 'id' may now be empty"]
    assert BreakingChangeGate().run(before, context={"previous_contract": after}).status == GateStatus.PASSED


def test_breaking_change_ignores_another_spelling_of_the_same_type():
    before = _real(fields=[{"name": "id", "type": "int"}, {"name": "n", "type": "decimal(10, 2)"}])
    after = _real(fields=[{"name": "id", "type": "integer"}, {"name": "n", "type": "decimal(10,2)"}])
    assert BreakingChangeGate().run(after, context={"previous_contract": before}).status == GateStatus.PASSED


@pytest.fixture
def committed(tmp_path):
    """A repository whose ``main`` holds orders.yaml in a sub folder; returns (folder, write)."""
    folder = tmp_path / "contracts" / "gold"
    folder.mkdir(parents=True)

    def git(*args):
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", *who, *args], cwd=tmp_path, check=True, capture_output=True)

    def write(name, *fields):
        doc = {"version": "1.0", "dataset": "orders", "info": {"title": "Commandes é", "version": "1.0.0"}}
        doc["model"] = {"fields": [{"name": f, "type": "string"} for f in fields]}
        (folder / name).write_text(yaml.safe_dump(doc, allow_unicode=True), encoding="utf-8")

    write("orders.yaml", "id", "total")
    git("init", "-b", "main")
    git("add", ".")
    git("commit", "-m", "first")
    return folder, write


def _validate(path, *args):
    from typer.testing import CliRunner

    from lakelogic.cli.main import app

    return CliRunner().invoke(app, ["validate", "--contract", str(path), "--gates", "breaking_change", *args])


def test_against_a_branch_from_the_command_line(committed):
    folder, write = committed
    path = folder / "orders.yaml"
    assert "SKIPPED" in _validate(path).output and "--against" in _validate(path).output

    same = _validate(path, "--against", "main")
    assert same.exit_code == 0 and "PASSED" in same.output

    write("orders.yaml", "id", "total", "added")
    assert _validate(path, "--against", "main").exit_code == 0

    write("orders.yaml", "id")
    removed = _validate(path, "--against", "main")
    assert removed.exit_code == 1 and "Field removed: 'total'" in removed.output

    write("new.yaml", "id")
    assert _validate(folder / "new.yaml", "--against", "main").exit_code == 0


@pytest.mark.parametrize("ref", ["no-such-branch", "--output=x", ""])
def test_against_something_git_does_not_have_fails(committed, ref):
    folder, _ = committed
    result = _validate(folder / "orders.yaml", f"--against={ref}")
    assert result.exit_code == 1 and "Cannot compare" in result.output
    assert not (folder / "x").exists()


def test_against_outside_a_repository_fails(tmp_path, committed, monkeypatch):
    folder, _ = committed
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "nowhere"))
    assert _validate(folder / "orders.yaml", "--against", "main").exit_code == 1


def test_pii_reads_masking_and_classification_from_a_real_contract():
    email = {"name": "email", "type": "string", "pii": True}
    assert PIIClassificationGate().run(_real(fields=[email])).status == GateStatus.FAILED
    good = {**email, "masking": "hash", "classification": "confidential"}
    assert PIIClassificationGate().run(_real(fields=[good])).status == GateStatus.PASSED
    misspelled = PIIClassificationGate().run(_real(fields=[{**good, "masking": "hsh"}]))
    assert misspelled.status == GateStatus.FAILED
    assert "hsh" in misspelled.violations[0]


# ── LineageBreakGate ─────────────────────────────────────────────────────────


@pytest.fixture
def project(tmp_path):
    """Two domains: sales (bronze -> silver -> gold) and shared (a date table)."""
    root = tmp_path / "contracts"

    def add(path, name, upstream=(), **extra):
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        doc = {"version": "1.0", "dataset": name, "upstream": list(upstream), **extra}
        target.write_text(yaml.safe_dump(doc), encoding="utf-8")
        return target.parent

    for domain in ("sales", "shared"):
        (root / domain).mkdir(parents=True)
        (root / domain / "_domain.yaml").write_text(f"domain: {domain}\n", encoding="utf-8")
    add("sales/shop/contracts/bronze/bronze_orders.yaml", "bronze_orders")
    add("sales/shop/contracts/silver/orders_v1.yaml", "silver_orders", ["bronze_orders"])
    add("shared/shared/contracts/gold/gold_dim_date.yaml", "gold_dim_date")
    gold = add("sales/shop/contracts/gold/gold_orders.yaml", "gold_orders")
    return SimpleNamespace(root=root, gold=gold, add=add)


def _lineage(project, **extra):
    return LineageBreakGate().run(_real(**extra), context={"contract_root": project.gold})


def test_lineage_passes_when_no_upstream():
    result = LineageBreakGate().run(_real())
    assert result.status == GateStatus.PASSED
    assert result.details["upstream_count"] == 0


@pytest.mark.parametrize(
    "reference",
    [
        "silver_orders",  # the name inside the file, in another layer
        "orders_v1",  # the file's own name
        "gold_dim_date",  # another domain
        "main.sales.Silver_Orders",  # fully qualified
        "../silver/orders_v1.yaml",  # a file, from the contract's folder
        "sales/shop/contracts/silver/orders_v1.yaml",  # a file, from the project folder
    ],
)
def test_lineage_finds_an_upstream_however_it_is_named(project, reference):
    result = _lineage(project, upstream=[reference])
    assert result.status == GateStatus.PASSED, result.violations
    assert result.details["all_resolved"] is True


def test_lineage_reads_upstream_contracts_too(project):
    found = [{"contract": "silver_orders", "layer": "silver"}]
    assert _lineage(project, upstream_contracts=found).status == GateStatus.PASSED
    result = _lineage(project, upstream_contracts=[{"contract": "silver_refunds"}])
    assert result.status == GateStatus.WARNING
    assert "silver_refunds" in result.violations[0]


def test_lineage_warns_about_a_table_the_project_does_not_define(project):
    result = _lineage(project, upstream=["silver_orders", "silver_refunds"])
    assert result.status == GateStatus.WARNING
    assert len(result.violations) == 1 and "silver_refunds" in result.violations[0]


def test_lineage_fails_on_a_named_file_that_does_not_exist(project):
    result = _lineage(project, upstream=["../silver/refunds.yaml"])
    assert result.status == GateStatus.FAILED
    assert "refunds.yaml" in result.violations[0]


def test_lineage_fails_on_a_loop_and_names_it(project):
    project.add("sales/shop/contracts/bronze/bronze_orders.yaml", "bronze_orders", ["gold_orders"])
    result = _lineage(project, upstream=["silver_orders"])
    assert result.status == GateStatus.FAILED
    assert "gold_orders reads silver_orders reads bronze_orders reads gold_orders" in result.violations[0]


def test_lineage_a_loop_further_up_does_not_hang_or_blame_this_table(project):
    project.add("sales/shop/contracts/bronze/bronze_orders.yaml", "bronze_orders", ["silver_orders"])
    assert _lineage(project, upstream=["silver_orders"]).status == GateStatus.PASSED


def test_lineage_a_table_reading_its_own_earlier_rows_is_not_a_loop(project):
    assert _lineage(project, upstream=["gold_orders", "silver_orders"]).status == GateStatus.PASSED


def test_lineage_does_not_follow_a_name_two_contracts_share(project):
    project.add("shared/shared/contracts/silver/orders.yaml", "silver_orders", ["gold_orders"])
    assert _lineage(project, upstream=["silver_orders"]).status == GateStatus.PASSED


def test_lineage_accepts_a_name_in_the_registry():
    result = LineageBreakGate().run(_real(upstream=["silver_orders"]), context={"registry": {"silver_orders": "x"}})
    assert result.status == GateStatus.PASSED


def test_lineage_says_it_did_not_look_when_given_no_folder():
    assert LineageBreakGate().run(_real(upstream=["silver_orders"])).status == GateStatus.SKIPPED


def test_lineage_works_without_a_domain_file(tmp_path):
    (tmp_path / "silver_orders.yaml").write_text("dataset: silver_orders\n", encoding="utf-8")
    contract = _real(upstream=["silver_orders"])
    assert LineageBreakGate().run(contract, context={"contract_root": tmp_path}).status == GateStatus.PASSED


@pytest.mark.parametrize(
    "upstream, strict, code", [("silver_orders", True, 0), ("other", False, 0), ("other", True, 1)]
)
def test_lineage_from_the_command_line(project, upstream, strict, code):
    from typer.testing import CliRunner

    from lakelogic.cli.main import app

    extra = {"info": {"title": "Orders", "version": "1.0.0"}, "model": {"fields": [{"name": "id", "type": "integer"}]}}
    project.add("sales/shop/contracts/gold/gold_orders.yaml", "gold_orders", [upstream], **extra)
    args = ["validate", "--contract", str(project.gold / "gold_orders.yaml"), "--gates", "lineage_break"]
    result = CliRunner().invoke(app, args + (["--strict"] if strict else []))
    assert "lineage_break" in result.output
    assert result.exit_code == code, result.output


# ── __init__ re-exports ──────────────────────────────────────────────────────


def test_module_reexports():
    from lakelogic.gates import ContractGate as ReexportedGate
    from lakelogic.gates import GateResult as ReexportedResult

    assert ReexportedGate is ContractGate
    assert ReexportedResult is GateResult


# ── CLI validate skip behaviour for data mesh config files ───────────────────


@pytest.mark.parametrize(
    "filename",
    [
        "_domain.yaml",
        "_system.yaml",
        "marketing_domain.yaml",
        "salesforce_system.yaml",
        "CRM_DOMAIN.YAML",
        "analytics_system.yml",
    ],
)
def test_validate_cli_skips_domain_and_system_files(tmp_path, filename):
    """The CLI validate command should skip *domain.yaml/*system.yaml files."""
    from typer.testing import CliRunner

    from lakelogic.cli.main import app

    target = tmp_path / filename
    target.write_text("invalid: { not a real contract\n")  # malformed on purpose

    runner = CliRunner()
    result = runner.invoke(app, ["validate", "--contract", str(target)])

    assert result.exit_code == 0, f"Expected skip exit 0, got {result.exit_code}\n{result.output}"
    assert "Skipping" in result.output
    assert filename in result.output
