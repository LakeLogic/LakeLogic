"""The quality standard a domain sets for its tables, and whether one table meets it.

``_domain.yaml``::

    slo:
      quality:
        min_good_ratio: 0.95        # at least 95% of rows pass every row rule
        by_severity:
          critical: {min_good_ratio: 0.999}   # ... and 99.9% pass the critical ones

One module says what that means, for the pipeline (``core/slo.py``) and for a check that runs on
demand or on a schedule (``core/rule_check.py``), so the same table cannot pass one and fail the other.

WHICH RULES A LEVEL COVERS. A rule's severity is the same four words: ``critical``, ``high`` (the
default), ``medium``, ``low``. Contracts written before 2026-12-13 say ``error``, ``warning`` and
``info``, read as High, Medium and Low. A severity nobody defined is High, as a rule with none is.

WHAT IS COUNTED. Rows, not failures: a row that breaks three rules is one bad row. Whole-table
rules (unique, row count) have no rows to count, so they keep only their own verdict.

``max_quarantine_ratio`` is the pipeline's alone: a check sets no row aside.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Mapping, Optional

BANDS = ("critical", "high", "medium", "low")
_BAND_OF = {
    "critical": "critical",
    "high": "high",
    "error": "high",
    "medium": "medium",
    "warning": "medium",
    "warn": "medium",
    "low": "low",
    "info": "low",
}


def band_of(severity: Any) -> str:
    """The level of the standard that a rule's written severity falls under."""
    return _BAND_OF.get(str(severity or "").strip().lower(), "high")


def _ratio(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if 0 <= number <= 1 else None


def standard_of(domain: Any) -> Optional[Dict[str, Any]]:
    """``{"min_good_ratio", "by_severity": {level: ratio}}`` from a parsed domain file, or None when
    it sets no standard. A level is only what the file says: nothing is filled in."""
    slo = domain.get("slo") if isinstance(domain, Mapping) else None
    quality = slo.get("quality") if isinstance(slo, Mapping) else None
    if not isinstance(quality, Mapping):
        return None
    overall = _ratio(quality.get("min_good_ratio"))
    declared = quality.get("by_severity")
    levels = {}
    for band in BANDS:
        said = declared.get(band) if isinstance(declared, Mapping) else None
        ratio = _ratio(said.get("min_good_ratio") if isinstance(said, Mapping) else said)
        if ratio is not None:
            levels[band] = ratio
    if overall is None and not levels:
        return None
    return {"min_good_ratio": overall, "by_severity": levels}


def _status(rows: Optional[int], failed: Optional[int], complete: bool, least: float) -> str:
    """``passed`` | ``failed`` | ``not_evaluated``. A rule that did not run can only hide more bad
    rows, so without every rule a failure still stands and a pass does not."""
    if not rows or failed is None:
        return "not_evaluated"
    if (rows - failed) / rows < least:
        return "failed"
    return "passed" if complete else "not_evaluated"


def judge(measured: Optional[Mapping[str, Any]], standard: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """A table's measurement against the standard in force now, or None when either is missing.

    ``measured``: ``{"rows", "failed_rows", "complete", "by_severity": {level: {"rules",
    "failed_rows", "complete"}}}``. A level no rule of the table falls under is left out."""
    if not measured or not standard:
        return None
    rows, parts = measured.get("rows"), []

    def part(level: Optional[str], got: Mapping[str, Any], least: float) -> None:
        failed = got.get("failed_rows")
        parts.append(
            {
                "level": level,
                "status": _status(rows, failed, bool(got.get("complete")), least),
                "failed_rows": failed,
                "good_ratio": (rows - failed) / rows if rows and failed is not None else None,
                "min_good_ratio": least,
            }
        )

    if standard.get("min_good_ratio") is not None:
        part(None, measured, standard["min_good_ratio"])
    for band in BANDS:
        got, least = (measured.get("by_severity") or {}).get(band), (standard.get("by_severity") or {}).get(band)
        if got and least is not None:
            part(band, got, least)
    if not parts:
        return None
    statuses = {p["status"] for p in parts}
    status = "failed" if "failed" in statuses else "not_evaluated" if "not_evaluated" in statuses else "passed"
    return {"status": status, "rows": rows, "parts": parts, "measured": dict(measured)}


def count_rows(groups: Iterable[Any], severities: Mapping[str, Any]) -> Dict[str, int]:
    """Bad rows per level, from ``(rule names a row broke, how many such rows)`` pairs. Every level
    is named: a 0 was counted, and a missing count is a run that did not count."""
    out = {band: 0 for band in BANDS}
    for names, count in groups:
        for band in {band_of(severities.get(n)) for n in names}:
            out[band] += int(count)
    return out


def rule_name(error: Any) -> str:
    """The rule an error on a quarantined row names: ``[pre] Rule failed: name (sql)`` -> ``name``."""
    text = str(error)
    if text.startswith("[") and "] " in text:
        text = text.split("] ", 1)[1]
    if text.startswith("Rule failed: "):
        text = text[len("Rule failed: ") :]
        return text.split(" (", 1)[0] if text.endswith(")") else text
    return text


def rules_by_band(rules: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """A contract's written rules, grouped by the level each falls under."""
    out: Dict[str, List[Dict[str, Any]]] = {}
    for r in rules:
        out.setdefault(band_of(r.get("severity")), []).append(r)
    return {b: out[b] for b in BANDS if b in out}
