"""Superseded rows: what ``deduplicate: {superseded: keep}`` keeps instead of discarding.

The rows a deduplicate ranks below the first in each key failed nothing — a newer or better
ranked version won — so they are NOT quarantine. They are written through the quarantine
writer (:func:`lakelogic.core.quarantine.materialize_quarantine`) with only the table name
swapped, so every quarantine backend works and the two tables are stored alike, while none of
quarantine's alerting applies.

Where they go, most specific first:

1. ``metadata.superseded_table`` — the contract names it;
2. ``metadata.superseded_target`` / ``superseded_location`` — set by the pipeline runner from
   ``storage.superseded_table_name`` (default ``superseded_{table}``), beside the quarantine
   table;
3. otherwise the quarantine target with its last segment replaced by ``superseded_{table}``.

Spec: docs/specs/superseded-rows.md.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from loguru import logger

#: The default name, beside ``quarantine_{table}``. Placeholders: {domain}, {system}, {table}.
DEFAULT_TABLE_NAME = "superseded_{table}"


def keeps_superseded(contract: Any) -> bool:
    """True when any deduplicate in ``contract`` says ``superseded: keep``."""
    for trans in getattr(contract, "transformations", None) or []:
        cfg = getattr(trans, "deduplicate", None)
        if cfg is not None and str(getattr(cfg, "superseded", "drop") or "drop").lower() == "keep":
            return True
    return False


def superseded_table_name(storage: Any, info: Optional[Dict[str, Any]], table_name: str) -> str:
    """``storage.superseded_table_name`` resolved for one contract (default ``superseded_{table}``)."""
    template = getattr(storage, "superseded_table_name", None) or DEFAULT_TABLE_NAME
    info = info or {}
    return template.format(domain=info.get("domain", "") or "", system=info.get("system", "") or "", table=table_name)


def _table_of(contract: Any) -> str:
    info = getattr(contract, "info", None)
    return str(getattr(info, "table_name", None) or getattr(contract, "dataset", None) or "data")


def _swap_leaf(ref: Optional[str], leaf: str) -> Optional[str]:
    """``…/quarantine_trips`` or ``cat.schema.quarantine_trips`` with the last segment replaced."""
    if not ref:
        return ref
    text = str(ref)
    # A path (local, Windows or URI) splits on its last separator; a table name on its last dot.
    # Never fall back to the bare leaf: that is a relative path in the working directory.
    is_path = "/" in text.replace("table:", "", 1) or "\\" in text or "://" in text
    m = re.match(r"^(.*[/\\])[^/\\]+[/\\]?$" if is_path else r"^(.*\.)[^.]+$", text)
    if not m:
        raise ValueError(
            f"Cannot place the superseded table beside quarantine target {text!r}; set metadata.superseded_table."
        )
    return f"{m.group(1)}{leaf}"


def superseded_contract(contract: Any) -> Any:
    """A copy of ``contract`` whose quarantine settings write the superseded table.

    Storage (root, location, format, write mode, backend, dlt settings) is inherited unchanged.
    Everything that makes quarantine mean "needs a person" is switched off: notifications,
    failing the run, error-reason text.
    """
    q = contract.quarantine
    metadata = dict(getattr(contract, "metadata", None) or {})
    leaf = DEFAULT_TABLE_NAME.format(table=_table_of(contract))

    named = metadata.get("superseded_table")
    target = named or metadata.get("superseded_target") or _swap_leaf(getattr(q, "target", None), leaf)
    if named and getattr(q, "target", None) and str(q.target).startswith("table:") and "." not in str(named):
        # A bare name sits beside the quarantine table.
        target = _swap_leaf(q.target, str(named))
    if (
        target
        and getattr(q, "target", None)
        and str(q.target).startswith("table:")
        and not str(target).startswith("table:")
    ):
        target = f"table:{target}"

    update: Dict[str, Any] = {
        "target": target,
        "notifications": [],
        "notifications_enabled": False,
        "strict_notifications": False,
        "fail_on_quarantine": False,
        "include_error_reason": False,
        "enabled": True,
    }
    if getattr(q, "location", None):
        update["location"] = metadata.get("superseded_location") or _swap_leaf(q.location, leaf)
    if getattr(q, "table", None):
        update["table"] = _swap_leaf(q.table, str(named or leaf))
    elif str(getattr(q, "format", "") or "").lower() in ("database", "dlt"):
        update["table"] = f"quarantine.{named or leaf}"
    fields = set(type(q).model_fields)
    return contract.model_copy(
        update={"quarantine": q.model_copy(update={k: v for k, v in update.items() if k in fields})}
    )


def materialize_superseded(
    frames: List[Any],
    contract: Any,
    *,
    engine_name: Optional[str] = None,
    batch_key: Optional[str] = None,
) -> Dict[str, Any]:
    """Write one run's superseded rows through the quarantine writer. Returns what was written."""
    from lakelogic.core.quarantine import has_destination, materialize_quarantine

    if not frames:
        return {}
    if not has_destination(getattr(contract, "quarantine", None)):
        logger.warning(
            "Superseded rows were NOT saved: `superseded: keep` writes beside the quarantine table, and "
            "the contract sets no quarantine target. Set `quarantine: {target: …}` to keep them."
        )
        return {"rows_written": 0, "saved": False}
    target_contract = superseded_contract(contract)
    results = [
        materialize_quarantine(frame, target_contract, engine_name=engine_name, batch_key=batch_key) for frame in frames
    ]
    rows = sum(int(r.get("rows_written") or 0) for r in results if isinstance(r, dict))
    return {"target": target_contract.quarantine.target, "rows_written": rows, "results": results}
