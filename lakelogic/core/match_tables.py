"""What record matching remembers, in four tables beside the run log.

* ``lakelogic_match_runs``: one row per run. Counts and limits, no personal data.
* ``lakelogic_match_evidence``: why two records were joined, why they wait for a person, or why a
  record stands alone. Written only when the answer is new or different, so it does not grow on a
  quiet day. It holds record keys and results (``close``, ``different``), never the values compared.
* ``lakelogic_match_decisions``: what a person answered. An answer is never edited, only replaced.
* ``lakelogic_match_members``: which permanent id each record has belonged to, and when. This is
  what keeps an id the same from one run to the next, even after the Gold table is rebuilt.

Unlike the other evidence tables these are NOT best effort. A run that could not read its past ids
would give everyone a new one, so a failed read or write fails the run.

Two things remove rows. An erasure request removes every row that names the person's record
(:func:`forget_records`). The contract's ``compliance.retention.period`` removes history that is no
longer in force (:func:`apply_retention`), on every run.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from uuid import uuid4

from lakelogic.core.evidence_tables import (
    delete_evidence_rows,
    read_evidence_rows,
    resolve_evidence_target,
    write_evidence_rows,
)

#: A record: the name its table is recorded under, and its key there.
Record = Tuple[str, str]
Pair = Tuple[Record, Record]

DECISIONS = ("same", "different")
#: A fixed list, not free text: a typed note would carry names into a table that holds none.
DECISION_REASONS = (
    "same_details_confirmed",
    "spelling_or_typing_error",
    "changed_name",
    "moved_address",
    "twins_or_siblings",
    "parent_and_child",
    "same_name_different_person",
    "different_organisation",
    "other",
)


class MatchingError(ValueError):
    """Matching cannot run. The message never holds a value from the data."""


def pair_of(a: Record, b: Record) -> Pair:
    """One order for a pair, so (a, b) and (b, a) are the same question."""
    return (a, b) if a <= b else (b, a)


def fingerprint(match_name: str, pair: Pair, values: Sequence[Sequence[Optional[str]]]) -> str:
    """Changes when any compared value of either record changes; does not reveal the values.

    Set ``LAKELOGIC_MATCH_KEY`` to a secret so that nobody who can read the evidence can test a
    guess against it. Changing the key makes every past decision look out of date.
    """
    key = os.environ.get("LAKELOGIC_MATCH_KEY", "") or match_name
    return hmac.new(key.encode(), json.dumps([pair, values]).encode(), hashlib.sha256).hexdigest()[:16]


def require_tables(metadata: Dict[str, Any], engine_name: Optional[str]) -> None:
    """Refuse to match when there is nowhere to keep the reasons and the ids."""
    if resolve_evidence_target("match_members", metadata, engine_name) is None:
        raise MatchingError(
            "record matching needs `metadata.run_log_table`: the reasons, decisions and permanent "
            "ids are kept beside the run log"
        )


def _when(row: Dict[str, Any]) -> datetime:
    """Compared as a moment, not as text: DuckDB returns local time, whose offset changes in summer."""
    at = row["timestamp"]
    at = datetime.fromisoformat(at) if isinstance(at, str) else at
    return at.astimezone(timezone.utc)


def _oldest_first(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return sorted(rows, key=_when)


def read_members(match_name: str, metadata: Dict[str, Any], engine_name: Optional[str] = None):
    """``(record -> its latest row, id -> when it was first used)``."""
    current: Dict[Record, Dict[str, Any]] = {}
    first: Dict[str, str] = {}
    for row in _oldest_first(read_evidence_rows("match_members", metadata, engine_name, match_name=match_name)):
        current[(row["record_source"], row["record_key"])] = row
        first.setdefault(row["matched_id"], _when(row).isoformat())
    return current, first


def read_decisions(
    match_name: str, metadata: Dict[str, Any], engine_name: Optional[str] = None
) -> Dict[Pair, Dict[str, Any]]:
    """The answer in force for each pair: the latest one."""
    out: Dict[Pair, Dict[str, Any]] = {}
    for row in _oldest_first(read_evidence_rows("match_decisions", metadata, engine_name, match_name=match_name)):
        out[pair_of((row["record_source"], row["record_key"]), (row["other_source"], row["other_key"]))] = row
    return out


def evidence_key(row: Dict[str, Any]) -> Tuple[Any, ...]:
    """What a row is about: a pair, or one record. The closest candidate of a record that stands
    alone is information, not identity."""
    if row["about"] == "record":
        return ("record", row["record_source"], row["record_key"])
    return ("pair", row["record_source"], row["record_key"], row["other_source"], row["other_key"])


def read_latest_evidence(
    match_name: str, metadata: Dict[str, Any], engine_name: Optional[str] = None
) -> Dict[Tuple[Any, ...], Dict[str, Any]]:
    rows = read_evidence_rows("match_evidence", metadata, engine_name, match_name=match_name)
    return {evidence_key(r): r for r in _oldest_first(rows)}


_COMPARED = ("other_source", "other_key", "result", "score", "reason", "field_results", "fingerprint", "decision_id")


def changed_evidence(now: List[Dict[str, Any]], before: Dict[Tuple[Any, ...], Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The rows worth writing: new, different, or no longer true."""
    out, seen = [], set()
    for row in now:
        key = evidence_key(row)
        seen.add(key)
        old = before.get(key)
        if old is None or any(old.get(c) != row.get(c) for c in _COMPARED):
            out.append(row)
    for key, old in before.items():
        # A pair that was joined or waiting and no longer is. Without a closing row the last thing
        # the table says about it would stay "matched".
        if key not in seen and old["result"] != "ended":
            out.append(
                {
                    **{c: old.get(c) for c in ("match_name", "about", "record_source", "record_key")},
                    "other_source": old.get("other_source"),
                    "other_key": old.get("other_key"),
                    "result": "ended",
                    "reason": "No longer applies: the records, the rules or the answer changed.",
                }
            )
    return out


def write_rows(kind: str, rows: List[Dict[str, Any]], metadata: Dict[str, Any], engine_name: Optional[str]) -> None:
    write_evidence_rows(kind, rows, metadata, engine_name, strict=True)


def record_match_decision(
    metadata: Dict[str, Any],
    *,
    match_name: str,
    record: Record,
    other: Record,
    decision: str,
    reason: str,
    decided_by: str,
    engine_name: Optional[str] = None,
) -> str:
    """Keep a person's answer about two records. Returns its ``decision_id``.

    The next run applies it whatever the pair scores. A second answer about the same pair replaces
    the first, and names it in ``replaces``.
    """
    if decision not in DECISIONS:
        raise ValueError(f"decision must be one of {DECISIONS}, got {decision!r}")
    if reason not in DECISION_REASONS:
        raise ValueError(f"reason must be one of {DECISION_REASONS}, got {reason!r}")
    if not str(decided_by or "").strip():
        raise ValueError("decided_by is required: a decision belongs to a person")
    pair = pair_of((str(record[0]), str(record[1])), (str(other[0]), str(other[1])))
    if pair[0] == pair[1]:
        raise ValueError("a decision needs two different records")
    require_tables(metadata, engine_name)
    evidence = read_latest_evidence(match_name, metadata, engine_name)
    seen = evidence.get(("pair", *pair[0], *pair[1]))
    earlier = read_decisions(match_name, metadata, engine_name).get(pair)
    row = {
        "decision_id": str(uuid4()),
        "timestamp": datetime.now(timezone.utc),
        "match_name": match_name,
        "record_source": pair[0][0],
        "record_key": pair[0][1],
        "other_source": pair[1][0],
        "other_key": pair[1][1],
        "decision": decision,
        "reason": reason,
        "decided_by": str(decided_by).strip(),
        # What they were looking at. No evidence row means they answered about a pair the rules
        # never put forward; the next run fills in nothing and the answer still holds.
        "score_seen": seen.get("score") if seen else None,
        "fingerprint": seen.get("fingerprint") if seen else None,
        "replaces": earlier["decision_id"] if earlier else None,
    }
    write_rows("match_decisions", [row], metadata, engine_name)
    return row["decision_id"]


# ── Removing what must not be kept ──────────────────────────────────────────

#: Every table that names a record, and the column its rows are deleted by.
ROW_IDS = {"match_evidence": "row_id", "match_decisions": "decision_id", "match_members": "row_id"}


def _names(row: Dict[str, Any]) -> set:
    """The records a row is about: one, or two."""
    pair = {(row["record_source"], row["record_key"])}
    return pair | ({(row["other_source"], row["other_key"])} if row.get("other_key") else set())


def find_records(
    metadata: Dict[str, Any], column: str, values: Sequence[Any], engine_name: Optional[str] = None
) -> Dict[str, Dict[Record, str]]:
    """``match -> {record: its current id}`` for a person named by one of their keys or their permanent id.

    ``column`` is what the data calls it (``resident_id``, ``person_id``).
    """
    wanted = {str(v) for v in values}
    latest: Dict[Tuple[str, Record], Dict[str, Any]] = {}
    for row in _oldest_first(read_evidence_rows("match_members", metadata, engine_name, match_name=None)):
        latest[(row["match_name"], (row["record_source"], row["record_key"]))] = row
    found: Dict[str, Dict[Record, str]] = {}
    for (match, record), row in latest.items():
        by_key = row["key_column"] == column and record[1] in wanted
        if by_key or (row["id_column"] == column and row["matched_id"] in wanted):
            found.setdefault(match, {})[record] = row["matched_id"]
    return found


def forget_records(
    metadata: Dict[str, Any],
    match_name: str,
    records: Sequence[Record],
    engine_name: Optional[str] = None,
    dry_run: bool = False,
) -> Dict[str, int]:
    """Remove every row that names these records, people's answers included. ``table -> rows``."""
    gone, out = set(records), {}
    for kind, id_column in ROW_IDS.items():
        rows = read_evidence_rows(kind, metadata, engine_name, match_name=match_name)
        ids = [r[id_column] for r in rows if _names(r) & gone]
        out[kind] = len(ids) if dry_run else delete_evidence_rows(kind, ids, metadata, engine_name, id_column=id_column)
    return out


def overdue_rows(
    metadata: Dict[str, Any], match_name: str, cutoff: datetime, engine_name: Optional[str] = None
) -> Dict[str, List[str]]:
    """History the retention period no longer allows: ``table -> row ids``. What is still in force is
    never overdue, however old, because the next run needs it:

    * a reason that a later one replaced, or that ended;
    * an answer that was replaced, or is about a record that has gone;
    * an id a record no longer has, or the id of a record that has gone.
    """
    out: Dict[str, List[str]] = {}
    old = lambda row: _when(row) < cutoff  # noqa: E731
    members = _oldest_first(read_evidence_rows("match_members", metadata, engine_name, match_name=match_name))
    latest = {(r["record_source"], r["record_key"]): r for r in members}
    long_gone = {k for k, r in latest.items() if r["status"] == "gone" and old(r)}
    out["match_members"] = [
        r["row_id"]
        for r in members
        if old(r) and (r is not latest[(r["record_source"], r["record_key"])] or _names(r) & long_gone)
    ]
    decisions = _oldest_first(read_evidence_rows("match_decisions", metadata, engine_name, match_name=match_name))
    in_force = {tuple(sorted(_names(r))): r for r in decisions}
    out["match_decisions"] = [
        r["decision_id"]
        for r in decisions
        if old(r) and (r is not in_force[tuple(sorted(_names(r)))] or _names(r) & long_gone)
    ]
    evidence = _oldest_first(read_evidence_rows("match_evidence", metadata, engine_name, match_name=match_name))
    newest = {evidence_key(r): r for r in evidence}
    out["match_evidence"] = [
        r["row_id"] for r in evidence if old(r) and (r is not newest[evidence_key(r)] or r["result"] == "ended")
    ]
    return {kind: ids for kind, ids in out.items() if ids}


def apply_retention(
    metadata: Dict[str, Any], match_name: str, cutoff: datetime, engine_name: Optional[str] = None
) -> int:
    """Delete the overdue history. Returns the number of rows removed."""
    overdue = overdue_rows(metadata, match_name, cutoff, engine_name)
    for kind, ids in overdue.items():
        delete_evidence_rows(kind, ids, metadata, engine_name, id_column=ROW_IDS[kind])
    return sum(len(ids) for ids in overdue.values())


def retention_cutoff(contract: Any, now: Optional[datetime] = None) -> Optional[Tuple[str, datetime]]:
    """``(period, oldest moment allowed)`` from the match contract's own ``compliance.retention``."""
    from lakelogic.core.registry import _iso_period_to_minutes
    from lakelogic.core.slo import _contract_retention

    own = _contract_retention(contract if isinstance(contract, dict) else {"compliance": contract.compliance})
    if not own:
        return None
    minutes = _iso_period_to_minutes(own["period"])
    if not minutes:
        raise MatchingError(f"compliance.retention.period '{own['period']}' is not a period such as P2Y")
    return own["period"], (now or datetime.now(timezone.utc)) - timedelta(minutes=minutes)
