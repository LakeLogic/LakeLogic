"""Settings in a contract that a run would ignore, each with its fix (one list: ``olc.authoring``)."""

from __future__ import annotations

import difflib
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


#: What a run sends to the channels under ``quarantine.notifications`` (``DataProcessor.notify``).
#: ``dataset_quality_check`` is the older name of a dataset rule failing, still read.
SENT_EVENTS = ("quarantine", "failure", "schema_drift", "slo_breach")


def alerts_never_sent(doc: Any) -> List[str]:
    """Events a contract asks to be told about that no run sends, each with what to write instead.

    Told, never refused: the data is right, only the alert would stay silent."""
    quarantine = doc.get("quarantine") if isinstance(doc, dict) else None
    channels = quarantine.get("notifications") if isinstance(quarantine, dict) else None
    out: List[str] = []
    for i, channel in enumerate(channels if isinstance(channels, list) else []):
        events = channel.get("on_events") if isinstance(channel, dict) else None
        for event in [events] if isinstance(events, str) else events if isinstance(events, list) else []:
            name = str(event)
            if name in SENT_EVENTS or name == "dataset_quality_check":
                continue
            out.append(
                f"quarantine.notifications[{i}].on_events: no run sends `{name}`, so this alert would never arrive. "
                f"{_instead_of(name.strip().lower())}"
            )
    return out


def _instead_of(name: str) -> str:
    choices = ", ".join(SENT_EVENTS)
    if name in ("*", "all"):
        return f"Name each event: {choices}."
    try:
        from olc.models.registry_v1 import preferred_spelling

        meant = preferred_spelling(name)
    except ImportError:
        meant = None
    near = [meant] if meant else difflib.get_close_matches(name, SENT_EVENTS, n=1)
    hint = f" Did you mean `{near[0]}`?" if near and near[0] in SENT_EVENTS else ""
    return f"The events are: {choices}.{hint}"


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
