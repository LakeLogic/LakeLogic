"""Settings in a contract that a run would ignore, each with its fix (one list: ``olc.authoring``)."""

from __future__ import annotations

from typing import Any, List

from loguru import logger

_told = False


def contract_mistakes(doc: Any) -> List[str]:
    """``path: message`` for every setting in the parsed contract ``doc`` that nothing would read."""
    global _told
    try:
        from olc.authoring import authoring_errors
    except ImportError:
        if not _told:
            _told = True
            logger.warning(
                "The installed open-lakehouse-contract is too old to check for settings a run would ignore. "
                "Run: pip install -U open-lakehouse-contract"
            )
        return []
    return authoring_errors(doc)


def as_authored(doc: Any) -> Any:
    """The contract as its file says it. A pipeline adds keys of its own (``ownership``,
    ``quarantine.mode``) before a run, and those are not the author's mistake."""
    path = doc.get("__file__") if isinstance(doc, dict) else None
    if not path:
        return doc
    from lakelogic.core.contract_yaml import load_contract_yaml

    try:
        with open(path, encoding="utf-8") as fh:
            return load_contract_yaml(fh) or {}
    except (OSError, ValueError):  # not a readable local file: nothing to say about it
        return {}


def unknown_keys(doc: Any) -> List[str]:
    """Keys OLC does not define, each with where it belongs.

    Reported, not refused: contracts written before the check carry keys LakeLogic still reads.
    ``lakelogic validate`` and ``olc validate`` refuse them, before the contract is merged."""
    try:
        from olc.authoring import authoring_errors

        refused = set(authoring_errors(doc))
        every = authoring_errors(doc, closed=True)
    except (ImportError, TypeError):
        return []
    return [e.replace(", so it is ignored", "") for e in every if e not in refused]
