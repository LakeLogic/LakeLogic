"""
Breaking Change Detection gate.

Detects schema changes that break downstream consumers:
- Field removals
- Type changes
- A required field that may now be empty
"""

import subprocess
from pathlib import Path
from typing import Any, Dict, List, Optional

from lakelogic.core import types
from lakelogic.gates.base import ContractGate, GateResult, GateStatus


def _type(value: Any) -> str:
    """One name per type: changing ``int`` to ``integer`` breaks nobody."""
    name = "".join(str(value or "").lower().split())
    return types.spec_for(name).logical if types.is_known(name) else name


def contract_at(ref: str, path: Path) -> Optional[str]:
    """The contract file's text at a Git branch, tag or commit, or None if it did not exist there.

    Raises ValueError when the comparison cannot be made: a check that cannot run must not pass.
    """

    def git(*args: str) -> "subprocess.CompletedProcess[str]":
        return subprocess.run(
            ["git", *args], cwd=path.parent, capture_output=True, text=True, encoding="utf-8", timeout=30
        )

    path = path.resolve()
    if not ref.strip() or ref.startswith("-"):
        raise ValueError(f"'{ref}' is not a Git branch, tag or commit.")
    try:
        if git("rev-parse", "--is-inside-work-tree").returncode != 0:
            raise ValueError(f"{path.name} is not in a Git repository, so there is no earlier version to compare with.")
        if git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}").returncode != 0:
            raise ValueError(
                f"Git has no '{ref}' here. In a pull request workflow, fetch it first "
                "(GitHub: fetch-depth: 0) and use its remote name, such as origin/main."
            )
        listed = git("ls-tree", "--name-only", ref, "--", f"./{path.name}")
        if listed.returncode != 0:
            raise ValueError(f"Git could not look up {path.name} at '{ref}': {listed.stderr.strip()}")
        if not listed.stdout.strip():
            return None
        shown = git("show", f"{ref}:./{path.name}")
    except (FileNotFoundError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"Git could not be run: {exc}") from exc
    if shown.returncode != 0:
        raise ValueError(f"Git could not read {path.name} at '{ref}': {shown.stderr.strip()}")
    return shown.stdout


class BreakingChangeGate(ContractGate):
    """
    Detects breaking changes in contract schema.

    A breaking change is:
    - Removal of a field
    - Type change of an existing field
    - A required field that is no longer required, so readers may now meet empty values
    """

    def __init__(self, strict: bool = False):
        super().__init__("breaking_change", strict)

    def run(self, contract: Any, context: Optional[Dict[str, Any]] = None) -> GateResult:
        """
        Check for breaking changes between current and previous contract versions.

        Args:
            contract: Current DataContract instance.
            context: Optional dict with 'previous_contract' key containing prior version.

        Returns:
            GateResult with violation list if changes detected.
        """
        if not context or "previous_contract" not in context:
            return GateResult(
                gate_name=self.name,
                status=GateStatus.SKIPPED,
                message="No previous contract version provided. Name one with --against, such as origin/main.",
                details={"reason": "no_baseline"},
            )

        previous = context.get("previous_contract")
        if not previous:
            return GateResult(
                gate_name=self.name,
                status=GateStatus.PASSED,
                message="First version of contract (no breaking changes to check).",
                details={"version_count": 1},
            )

        violations: List[str] = []

        # Compare field schemas
        current_fields = {f.name: f for f in (contract.model.fields or [])}
        previous_fields = {f.name: f for f in (previous.model.fields or [])}

        # Check for removed fields
        removed = set(previous_fields.keys()) - set(current_fields.keys())
        if removed:
            for field_name in sorted(removed):
                violations.append(f"Field removed: '{field_name}'")

        # Check for type changes
        for field_name in sorted(set(current_fields.keys()) & set(previous_fields.keys())):
            current_field = current_fields[field_name]
            previous_field = previous_fields[field_name]

            # Simple type comparison (full type matching would be more complex)
            if hasattr(current_field, "type") and hasattr(previous_field, "type"):
                if _type(current_field.type) != _type(previous_field.type):
                    violations.append(f"Type changed: '{field_name}' ({previous_field.type} → {current_field.type})")

            if getattr(previous_field, "required", False) and not getattr(current_field, "required", False):
                violations.append(f"No longer required: '{field_name}' may now be empty")

        if violations:
            return GateResult(
                gate_name=self.name,
                status=GateStatus.FAILED,
                message=f"Breaking changes detected ({len(violations)})",
                details={
                    "version_current": contract.info.version if contract.info else None,
                    "version_previous": previous.info.version if previous.info else None,
                },
                violations=violations,
            )

        return GateResult(
            gate_name=self.name,
            status=GateStatus.PASSED,
            message="No breaking changes detected.",
            details={
                "fields_checked": len(current_fields),
                "version": contract.info.version if contract.info else None,
            },
        )
