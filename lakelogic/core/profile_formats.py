"""Value formats — what the values of a text column look like, and whether they all look alike.

One definition, used by the profile (what formats a column holds), by the rule sets (a format a
person agrees a column must have) and by the check that runs them.

**A shape** says what a value looks like without saying the value: a capital letter is ``A``, a
small letter ``a``, a digit ``9``, everything else is kept. ``TEN-00042`` is ``AAA-99999``.

**A known format** is one with a name (a UK postcode, an email address) and a pattern.

Patterns use no backslash, no quote and no look-ahead, so the same text means the same thing to
DuckDB, Spark, Databricks, Snowflake, BigQuery and Denodo.

**What is kept.** A shape is kept only when at least ``MIN_VALUE_COUNT`` values have it, and never for
a sensitive column: there, only the number of values that match a known format is kept.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

#: ``names``: column names that say the format. ``by_shape``: distinctive enough to be recognised
#: from the values alone (eight digits could be anything; a postcode could not).
KNOWN_FORMATS: Dict[str, Dict[str, Any]] = {
    "uk_postcode": {
        "label": "UK postcode",
        "example": "NW1 1AA",
        "pattern": "^[A-Za-z]{1,2}[0-9][A-Za-z0-9]? ?[0-9][A-Za-z]{2}$",
        "names": r"(^|_)(postcode|post_code)($|_)",
        "by_shape": True,
    },
    "email": {
        "label": "Email address",
        "example": "name@example.org",
        "pattern": "^[^@ ]+@[^@ ]+[.][^@ ]+$",
        "names": r"(^|_)(email|e_mail|email_address)($|_)",
        "by_shape": True,
    },
    "phone": {
        "label": "Phone number",
        "example": "020 7946 0000",
        "pattern": "^[+(]?[0-9][0-9 ()-]{8,18}$",
        "names": r"(^|_)(phone|telephone|mobile|phone_number|mobile_number|tel)($|_)",
        "by_shape": False,
    },
    "uprn": {
        "label": "UPRN (1 to 12 digits)",
        "example": "100023336956",
        "pattern": "^[0-9]{1,12}$",
        "names": r"(^|_)uprn($|_)",
        "by_shape": False,
    },
    "ni_number": {
        "label": "National Insurance number",
        "example": "QQ 12 34 56 C",
        "pattern": "^[A-Za-z]{2} ?[0-9]{2} ?[0-9]{2} ?[0-9]{2} ?[A-Da-d]$",
        "names": r"(^|_)(nino|ni_number|ni_no|national_insurance(_number)?)($|_)",
        "by_shape": False,
    },
}

#: How many shapes are kept for one column, most common first.
MAX_SHAPES = 5
#: Text longer than this is prose or a list, not a code.
MAX_LENGTH = 40
#: A table's text columns beyond this many are not read for shapes; the profile says so.
MAX_COLUMNS = 50
#: A column has a known format when at least this share of its values match.
RECOGNISED_SHARE = 0.8

_FROM = "012345678" + "BCDEFGHIJKLMNOPQRSTUVWXYZ" + "bcdefghijklmnopqrstuvwxyz"
_TO = "9" * 9 + "A" * 25 + "a" * 25
#: What a shape may hold beside A, a and 9. The rest would need a backslash or a quote.
_LITERALS = " -/_.,:@+#&()"
_CLASS = {"A": "[A-Z]", "a": "[a-z]", "9": "[0-9]"}


def shape_of(value: Any) -> str:
    """The shape of one value. Letters outside A to Z are ``a`` or ``A`` too."""
    out = []
    for ch in str(value):
        if ch.isdigit():
            out.append("9")
        elif ch.isalpha():
            out.append("A" if ch.isupper() else "a")
        else:
            out.append(ch)
    return "".join(out)


def shape_sql(column_sql: str) -> str:
    """``shape_of`` in SQL, for the letters A to Z."""
    return f"TRANSLATE({column_sql}, '{_FROM}', '{_TO}')"


def pattern_of_shape(shape: str) -> str:
    """The pattern a shape stands for: ``AAA-99999`` is ``^[A-Z]{3}-[0-9]{5}$``. Raises ``ValueError``."""
    shape = str(shape or "").strip()
    if not shape:
        raise ValueError("Give the format: A for a capital letter, a for a small letter, 9 for a digit.")
    if len(shape) > MAX_LENGTH:
        raise ValueError(f"A format has at most {MAX_LENGTH} characters.")
    wrong = sorted({c for c in shape if c not in _CLASS and c not in _LITERALS})
    if wrong:
        raise ValueError(
            "A format uses A for a capital letter, a for a small letter and 9 for a digit. "
            f"It cannot hold: {' '.join(wrong)}"
        )
    out = []
    for run in re.finditer(r"(.)\1*", shape):
        ch, n = run.group(1), len(run.group(0))
        unit = _CLASS.get(ch) or (f"[{ch}]" if ch in ".+()" else ch)
        out.append(unit + (f"{{{n}}}" if n > 1 else ""))
    return f"^{''.join(out)}$"


def shape_of_pattern(pattern: str) -> Optional[str]:
    """The shape a pattern was written from, or None."""
    body = str(pattern or "")
    if not (body.startswith("^") and body.endswith("$")):
        return None
    units = {v: k for k, v in _CLASS.items()} | {f"[{c}]": c for c in ".+()"}
    out, rest = "", body[1:-1]
    while rest:
        m = re.match(r"(\[[^\]]+\]|[^\[\]{}])(?:\{(\d+)\})?", rest)
        if not m:
            return None
        ch = units.get(m.group(1), m.group(1))
        if len(ch) != 1 or (ch in _CLASS and m.group(1) == ch):
            return None
        out += ch * int(m.group(2) or 1)
        rest = rest[m.end() :]
    try:
        return out if pattern_of_shape(out) == pattern else None
    except ValueError:
        return None


def format_of_pattern(pattern: str) -> Optional[Dict[str, str]]:
    """``{"format": key}`` or ``{"shape": shape}`` for a pattern this module wrote, else None."""
    for key, f in KNOWN_FORMATS.items():
        if f["pattern"] == pattern:
            return {"format": key}
    shape = shape_of_pattern(pattern)
    return {"shape": shape} if shape else None


def format_for(name: str, shapes: Sequence[str] = ()) -> Optional[str]:
    """The known format a column should have: its name says so, or its commonest shape is one."""
    low = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", str(name)).lower()
    for key, f in KNOWN_FORMATS.items():
        if re.search(f["names"], low):
            return key
    for shape in list(shapes)[:1]:
        for key, f in KNOWN_FORMATS.items():
            if f["by_shape"] and re.match(f["pattern"], shape):
                return key
    return None


# ─────────────────────────────────────────────────────────────────────────────
# Reading a table
# ─────────────────────────────────────────────────────────────────────────────


def column_shapes(rel: Any, name: str, at_least: int) -> List[Tuple[str, int]]:
    """The commonest shapes of one column, each held by at least ``at_least`` values."""
    c = rel.quote(name)
    merged: Dict[str, int] = {}
    for shape, n in rel.fetch(
        f"SELECT {shape_sql(c)} AS ll_shape, COUNT(*) AS n FROM {rel.from_sql} WHERE {c} IS NOT NULL "
        f"GROUP BY ll_shape HAVING COUNT(*) >= {int(at_least)} ORDER BY n DESC LIMIT {MAX_SHAPES}",
        MAX_SHAPES,
    ):
        shape = shape_of(shape)  # letters outside A to Z, which the SQL leaves as they are
        merged[shape] = merged.get(shape, 0) + int(n)
    return sorted(merged.items(), key=lambda p: -p[1])


#: How each engine asks "does it match". The first that runs is used for the rest of the table.
_MATCHES = ("REGEXP_MATCHES({c}, '{p}')", "{c} RLIKE '{p}'")


def count_matching(rel: Any, name: str, pattern: str) -> Tuple[int, int]:
    """``(values, values that match)`` of one column."""
    c = rel.quote(name)
    known = getattr(rel, "matches_form", None)
    error: Optional[Exception] = None
    for form in (known,) if known else _MATCHES:
        test = form.format(c=c, p=pattern)
        try:
            row = rel.one(f"SELECT COUNT({c}), SUM(CASE WHEN {test} THEN 1 ELSE 0 END) FROM {rel.from_sql}")
        except Exception as exc:  # noqa: BLE001 — the next spelling may run
            error = error or exc
            continue
        rel.matches_form = form
        return int(row[0] or 0), int(row[1] or 0)
    raise error if error else ValueError("This engine has no pattern matching.")


def read_formats(
    rel: Any,
    columns: Sequence[Dict[str, Any]],
    guard: Callable[[str, Callable[[], Any]], Any],
    *,
    at_least: int,
    skip: Callable[[Dict[str, Any]], bool],
) -> int:
    """Write ``formats`` on each text column worth reading. Returns how many were left unread.

    ``formats``: ``{values, shapes: [{shape, count}], known: {format, label, matching, not_matching} | None}``.
    Absent: not read. ``skip`` says which columns hold no format (dates, prose, code lists)."""
    todo = [c for c in columns if not skip(c)]
    for c in todo[:MAX_COLUMNS]:
        name, shapes = c["name"], []
        if not c.get("sensitive"):
            got = guard(f"formats of {name}", lambda n=name: column_shapes(rel, n, at_least))
            if got is None:
                continue
            shapes = got
        key = format_for(name, [s for s, _n in shapes])
        known, values = None, None
        if key:
            counted = guard(
                f"{KNOWN_FORMATS[key]['label']} format of {name}",
                lambda n=name, k=key: count_matching(rel, n, KNOWN_FORMATS[k]["pattern"]),
            )
            if counted is not None:
                values, matching = counted
                if values and matching >= RECOGNISED_SHARE * values:
                    known = {
                        "format": key,
                        "label": KNOWN_FORMATS[key]["label"],
                        "matching": matching,
                        "not_matching": values - matching,
                    }
        if shapes or known:
            c["formats"] = {
                "values": values,
                "shapes": [{"shape": s, "count": n} for s, n in shapes],
                "known": known,
            }
    return max(0, len(todo) - MAX_COLUMNS)
