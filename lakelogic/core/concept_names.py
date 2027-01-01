"""Names of business concepts that nothing defines: one function for ``lakelogic validate``, a
pipeline run and the LakeLogic app.

A metric's ``of``, a contract's ``entity``, a field's ``identifies`` and both ends of a relationship
name a concept. A concept is defined under ``concepts:`` in a ``_domain.yaml``; a contract may use one
from any domain beside its own. A name listed under ``also_called`` is defined too.

It is a warning, never a failure: the data is right, only its meaning is missing. An estate that
defines no concepts at all is not told about every name; it has not started.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional

from lakelogic.core.business_map import _norm, _singular
from lakelogic.core.shared_definitions import DOMAIN_FILE


def _known(domains: Iterable[Any]) -> Dict[str, str]:
    """Every accepted name, normalised -> the concept's own name. A concept's own name wins."""
    own: Dict[str, str] = {}
    other: Dict[str, str] = {}
    for domain in domains:
        concepts = domain.get("concepts") if isinstance(domain, Mapping) else None
        for name, spec in concepts.items() if isinstance(concepts, Mapping) else ():
            own.setdefault(_norm(str(name)), str(name))
            called = spec.get("also_called") if isinstance(spec, Mapping) else None
            for alias in called if isinstance(called, list) else ():
                other.setdefault(_norm(str(alias)), str(name))
    return {**other, **own}


def _named(doc: Mapping[str, Any]) -> List[tuple]:
    """``(name, where it is used)`` for each concept a contract or a domain file names."""
    out = [(doc.get("entity"), "entity")]
    for metric in doc.get("metrics") if isinstance(doc.get("metrics"), list) else ():
        if isinstance(metric, Mapping):
            out.append((metric.get("of"), f"metric '{metric.get('name')}'"))
    model = doc.get("model")
    fields = model.get("fields") if isinstance(model, Mapping) else None
    for field in fields if isinstance(fields, list) else ():
        if isinstance(field, Mapping):
            out.append((field.get("identifies"), f"field '{field.get('name')}'"))
    for link in doc.get("relationships") if isinstance(doc.get("relationships"), list) else ():
        if isinstance(link, Mapping):
            where = f"relationship '{link.get('from')} {link.get('verb')} {link.get('to')}'"
            out += [(link.get("from"), where), (link.get("to"), where)]
    return [(name.strip(), where) for name, where in out if isinstance(name, str) and name.strip()]


def undefined_concepts(doc: Any, domains: Iterable[Any]) -> List[Dict[str, Any]]:
    """The concepts ``doc`` names that no domain defines: ``{name, used_by, did_you_mean}`` each."""
    known = _known(domains)
    if not known or not isinstance(doc, Mapping):
        return []
    found: Dict[str, Dict[str, Any]] = {}
    for name, where in _named(doc):
        key = _norm(name)
        if key in known:
            continue
        near = known.get(_norm(_singular(name.lower()))) or known.get(key + "s")
        entry = found.setdefault(key, {"name": name, "used_by": [], "did_you_mean": near})
        if where not in entry["used_by"]:
            entry["used_by"].append(where)
    return list(found.values())


def message(found: Mapping[str, Any]) -> str:
    """One undefined name in words, with both ways to put it right."""
    used = found["used_by"]
    where = ", ".join(used[:3]) + (f" and {len(used) - 3} more" if len(used) > 3 else "")
    near = f' Did you mean "{found["did_you_mean"]}"?' if found.get("did_you_mean") else ""
    return (
        f'"{found["name"]}" is not a defined concept (used by {where}). '
        f"Add it under concepts in {DOMAIN_FILE}, or choose another concept.{near}"
    )


@lru_cache(maxsize=256)
def _read(path: str, _changed: int) -> Any:
    from lakelogic.core.contract_yaml import load_contract_yaml

    return load_contract_yaml(Path(path).read_text(encoding="utf-8"))


def domains_beside(path: Any, *, max_up: int = 8) -> List[Any]:
    """The domain file governing ``path`` and those of the domains beside it."""
    folder: Optional[Path] = Path(path).resolve().parent
    for _ in range(max_up):
        if folder is None or (folder / DOMAIN_FILE).exists():
            break
        folder = folder.parent if folder.parent != folder else None
    if folder is None or not (folder / DOMAIN_FILE).exists():
        return []
    files = {folder / DOMAIN_FILE, *folder.parent.glob(f"*/{DOMAIN_FILE}")}
    return [_read(str(f), os.stat(f).st_mtime_ns) for f in sorted(files)]


def warnings_for(doc: Any, path: Any) -> List[str]:
    """What to tell the author of the contract or domain file at ``path``. Never raises: a domain
    file that cannot be read has its own error elsewhere."""
    if not path or not isinstance(doc, Mapping) or not _named(doc):
        return []
    try:
        return [message(f) for f in undefined_concepts(doc, domains_beside(path))]
    except Exception:  # noqa: BLE001 - advice must never stop a run
        return []
