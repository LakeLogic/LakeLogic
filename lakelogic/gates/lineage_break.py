"""
Lineage Break Prevention gate.

Checks the tables a contract says it reads (``upstream`` and ``upstream_contracts``):
a name nothing in the project defines, and tables that depend on each other in a loop.
"""

import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from lakelogic.core.shared_definitions import DOMAIN_FILE
from lakelogic.gates.base import ContractGate, GateResult, GateStatus

# The names a contract file goes by, read without parsing the whole file: a project has hundreds.
_NAME_LINE = re.compile(r"^(?:dataset|table_name):[ \t]*['\"]?([^'\"#\r\n]+)", re.MULTILINE)
_YAML = (".yaml", ".yml")


def _is_file(reference: str) -> bool:
    return reference.lower().endswith(_YAML)


def _key(reference: str) -> str:
    """``catalog.schema.Orders`` and ``orders`` are one table; so are its contract's file and name."""
    text = reference.strip().replace("\\", "/").rsplit("/", 1)[-1]
    if _is_file(text):
        text = text.rsplit(".", 1)[0]
    return text.rsplit(".", 1)[-1].strip('`"[] ').lower()


def _references(upstream: Any, upstream_contracts: Any) -> List[str]:
    """Every upstream named, in order, once."""
    found: List[str] = []
    for item in upstream if isinstance(upstream, list) else []:
        found.append(item)
    for item in upstream_contracts if isinstance(upstream_contracts, list) else []:
        found.append(item.get("contract") if isinstance(item, dict) else getattr(item, "contract", None))
    return list(dict.fromkeys(f.strip() for f in found if isinstance(f, str) and f.strip()))


def _project_folder(contract_root: Any) -> Path:
    """The folder holding every contract of the project, from the folder of one of them: the one
    above its domain, else the nearest folder called ``contracts`` that is not a system's own."""
    start = Path(contract_root).resolve()
    above = [start, *start.parents][:8]
    for folder in above:
        if (folder / DOMAIN_FILE).exists():
            return folder.parent
    named = [folder for folder in above if folder.name.lower() == "contracts"]
    return named[-1] if named else start


def _contracts_by_name(folder: Path) -> Dict[str, Set[Path]]:
    """Each table name in the project -> the contract files that define it."""
    index: Dict[str, Set[Path]] = {}
    for path in folder.rglob("*"):
        if path.suffix.lower() not in _YAML or path.name.startswith(("_", ".")):
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        for name in [path.stem, *_NAME_LINE.findall(text)]:
            index.setdefault(_key(name), set()).add(path)
    return index


def _upstream_of(path: Path) -> List[str]:
    from lakelogic.core.contract_yaml import load_contract_yaml

    try:
        doc = load_contract_yaml(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 - another contract's own fault, reported when it is checked
        return []
    return _references(doc.get("upstream"), doc.get("upstream_contracts")) if isinstance(doc, dict) else []


def _loop(own: str, references: List[str], index: Dict[str, Set[Path]]) -> Optional[List[str]]:
    """The first chain that leads from ``own`` back to it. A table that reads its own earlier rows is
    not a loop, and a name two contracts share is not followed: it could be either."""
    seen: Set[str] = {own}
    waiting = [(_key(r), [own, _key(r)]) for r in references if _key(r) != own]
    while waiting:
        name, chain = waiting.pop(0)
        if name in seen:
            continue
        seen.add(name)
        files = index.get(name, set())
        if len(files) != 1:
            continue
        for reference in _upstream_of(next(iter(files))):
            if _key(reference) == own:
                return [*chain, own]
            waiting.append((_key(reference), [*chain, _key(reference)]))
    return None


class LineageBreakGate(ContractGate):
    """
    Checks the tables a contract reads.

    - A contract file that is named but does not exist: FAILED
    - Tables that depend on each other in a loop: FAILED
    - A table no contract in the project defines: WARNING. Another team or a source system may own
      it. ``strict`` makes the command fail on it.
    """

    def __init__(self, strict: bool = False):
        super().__init__("lineage_break", strict)

    def run(self, contract: Any, context: Optional[Dict[str, Any]] = None) -> GateResult:
        """
        Check the contract's upstream tables.

        Args:
            contract: DataContract instance to validate.
            context: Optional dict with 'contract_root', the folder of the contract, and
                'registry', whose keys are names known to exist.

        Returns:
            GateResult naming each upstream that was not found, and the loop if there is one.
        """
        context = context or {}
        references = _references(contract.upstream, contract.upstream_contracts)
        details: Dict[str, Any] = {"upstream_count": len(references)}
        if not references:
            return GateResult(
                gate_name=self.name,
                status=GateStatus.PASSED,
                message="No upstream dependencies defined (skipping lineage check).",
                details=details,
            )

        root = context.get("contract_root")
        registry = context.get("registry") or {}
        if not root and not registry:
            return GateResult(
                gate_name=self.name,
                status=GateStatus.SKIPPED,
                message="No project folder given, so upstream tables were not looked up.",
                details=details,
            )

        folder = _project_folder(root) if root else None
        index = _contracts_by_name(folder) if folder else {}
        known = {_key(str(name)) for name in registry}

        missing_files: List[str] = []
        unknown: List[str] = []
        for reference in references:
            if reference in registry or _key(reference) in known:
                continue
            if _is_file(reference):
                if not folder or not any((base / reference).exists() for base in (Path(root), folder)):
                    missing_files.append(f"Upstream contract file not found: '{reference}'")
            elif _key(reference) not in index:
                unknown.append(f"No contract in this project defines upstream table '{reference}'")

        chain = _loop(_key(contract.dataset), references, index) if contract.dataset else None
        loops = [f"Tables depend on each other in a loop: {' reads '.join(chain)}"] if chain else []

        broken = missing_files + loops
        details.update(broken_count=len(broken), not_found_count=len(unknown), all_resolved=not broken and not unknown)
        if broken:
            status, message = GateStatus.FAILED, f"Lineage breaks detected ({len(broken)})"
        elif unknown:
            status = GateStatus.WARNING
            message = f"{len(unknown)} of {len(references)} upstream tables have no contract in this project."
        else:
            status, message = GateStatus.PASSED, f"All {len(references)} upstream dependencies are valid."
        return GateResult(
            gate_name=self.name, status=status, message=message, details=details, violations=broken + unknown
        )
