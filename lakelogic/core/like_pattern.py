"""A pattern (regular expression) said as SQL Server ``LIKE`` tests, for servers with no patterns of their own.

``LIKE`` knows one character of a set (``[A-Z]``) and any run of characters (``%``). That is enough
for a format: ``^[A-Z]{3}-[0-9]{5}$``, optional parts, and one run of unknown length
(``^TEN-[0-9]+$``), or several runs that avoid the same characters (an email address). A pattern it
cannot say exactly raises ``ValueError``: the rule reads "not evaluated", never a near answer.

The value must compare by code point (a ``_BIN2`` collation), or ``[A-Z]`` would hold small letters.
"""

from __future__ import annotations

from typing import Any, List, NamedTuple, Optional

try:
    from re import _parser as _sre  # type: ignore[attr-defined]
except ImportError:  # pragma: no cover - Python before 3.11
    import sre_parse as _sre  # type: ignore[no-redef]

#: More ways to match than this is not a format.
MAX_WAYS = 64
MAX_PATTERN = 400
CANNOT = "SQL Server has no test for this pattern, so the rule was not checked."
_SETS = {"CATEGORY_DIGIT": "0-9", "CATEGORY_WORD": "0-9A-Za-z_", "CATEGORY_SPACE": " \t\n\r\f"}


class _One(NamedTuple):
    """One character: in ``chars`` (as LIKE writes a set), or with ``other`` any character that is not."""

    chars: str
    other: bool = False
    run: bool = False  # any number of them, none included

    def like(self) -> str:
        if self.run:
            return "%"
        if not self.chars:
            return "_"
        plain = len(self.chars) == 1 and not self.other and self.chars not in "%_[^"
        return self.chars if plain else f"[{'^' if self.other else ''}{self.chars}]"

    def opposite(self) -> str:
        return f"[{'' if self.other else '^'}{self.chars}]"


_ANY = _One("", True, True)


def _set(items: Any) -> _One:
    other, hyphen, caret, body = False, False, False, ""
    for kind, value in items:
        name = str(kind)
        if name == "NEGATE":
            other = True
        elif name == "LITERAL":
            ch = chr(value)
            if ch == "]":
                raise ValueError(CANNOT)  # LIKE has no way to put it in a set
            hyphen, caret = hyphen or ch == "-", caret or ch == "^"
            body += "" if ch in "-^" else ch
        elif name == "RANGE":
            low, high = chr(value[0]), chr(value[1])
            if any(value[0] <= ord(c) <= value[1] for c in "]^"):
                raise ValueError(CANNOT)
            body += f"{low}-{high}"
        elif name == "CATEGORY" and str(value) in _SETS:
            body += _SETS[str(value)]
        else:
            raise ValueError(CANNOT)
    if caret and not body:
        raise ValueError(CANNOT)  # a lone ^ would turn the set round
    # A hyphen stands for itself only when it comes first.
    return _One(("-" if hyphen else "") + body + ("^" if caret else ""), other)


def _ways(items: Any) -> List[List[Any]]:
    """Every way the pattern can match, each a list of characters and runs; '^' and '$' are kept."""
    out: List[List[Any]] = [[]]
    for kind, value in items:
        name = str(kind)
        if name == "LITERAL":
            more: List[List[Any]] = [[_One(chr(value))]]
        elif name == "NOT_LITERAL":
            more = [[_set([("NEGATE", None), ("LITERAL", value)])]]
        elif name == "ANY":
            more = [[_One("\n", True)]]
        elif name == "IN":
            more = [[_set(value)]]
        elif name == "AT" and str(value) in ("AT_BEGINNING", "AT_BEGINNING_STRING"):
            more = [["^"]]
        elif name == "AT" and str(value) in ("AT_END", "AT_END_STRING"):
            more = [["$"]]
        elif name == "SUBPATTERN" and not value[1] and not value[2]:
            more = _ways(value[3])
        elif name == "BRANCH":
            more = [way for branch in value[1] for way in _ways(branch)]
        elif name in ("MAX_REPEAT", "MIN_REPEAT"):
            low, high, inner = value
            each = _ways(inner)
            endless = high == _sre.MAXREPEAT
            if endless and (len(each) != 1 or len(each[0]) != 1 or not isinstance(each[0][0], _One)):
                raise ValueError(CANNOT)
            if low > MAX_PATTERN or (not endless and high > MAX_PATTERN):
                raise ValueError(CANNOT)
            more = []
            for n in [low] if endless else range(low, high + 1):
                built: List[List[Any]] = [[]]
                for _ in range(n):
                    built = [a + b for a in built for b in each]
                    if len(built) > MAX_WAYS:
                        raise ValueError(CANNOT)
                more += built
            if endless:
                more = [way + [each[0][0]._replace(run=True)] for way in more]
        else:
            raise ValueError(CANNOT)
        out = [a + b for a in out for b in more]
        if len(out) > MAX_WAYS or any(len(way) > MAX_PATTERN for way in out):
            raise ValueError(CANNOT)
    return out


def _quoted(text: str) -> str:
    return "N'" + text.replace("'", "''") + "'"


def _one_way(value: str, way: List[Any]) -> str:
    starts, ends = way[:1] == ["^"], way[-1:] == ["$"]
    chars = [c for c in way if isinstance(c, _One)]
    if len(chars) != len(way) - starts - ends:
        raise ValueError(CANNOT)  # ^ or $ in the middle
    chars = ([] if starts else [_ANY]) + chars + ([] if ends else [_ANY])
    test = f"{value} LIKE {_quoted(''.join(c.like() for c in chars))}"
    runs = [c for c in chars if c.run and c.chars]
    if not runs:
        return test
    fixed = [c for c in chars if not c.run]
    if len([c for c in chars if c.run]) == 1:
        before = chars.index(runs[0])
        length = f"LEN({value} + N'.') - {1 + len(fixed)}"  # LEN alone leaves out spaces at the end
        middle = f"SUBSTRING({value}, {before + 1}, CASE WHEN {length} > 0 THEN {length} ELSE 0 END)"
        return f"({test} AND {middle} NOT LIKE {_quoted('%' + runs[0].opposite() + '%')})"
    # Several runs that avoid the same characters: each such character may appear only where the
    # pattern itself names it.
    avoided = runs[0].chars
    if any(not c.other or c.chars != avoided for c in runs) or any(c is _ANY for c in chars) or "-" in avoided[1:-1]:
        raise ValueError(CANNOT)
    out = [test]
    for ch in avoided:
        named = 0
        for c in fixed:
            if not c.other and c.chars == ch:
                named += 1
            elif (c.other and ch not in c.chars) or (not c.other and len(c.chars) > 1):
                raise ValueError(CANNOT)  # it might match there too
        out.append(f"{value} NOT LIKE {_quoted('%' + (_One(ch).like() + '%') * (named + 1))}")
    return "(" + " AND ".join(out) + ")"


def like_tests(value: str, pattern: str) -> str:
    """A T-SQL condition that is true when ``pattern`` is found in ``value`` (an ``nvarchar``
    expression in T-SQL, read by code point)."""
    try:
        parsed = _sre.parse(pattern)
    except Exception as exc:  # noqa: BLE001 - not a pattern at all
        raise ValueError("The pattern in this rule cannot be read.") from exc
    flags: Optional[int] = getattr(getattr(parsed, "state", None), "flags", 0)
    if flags and flags & ~32:  # 32 is Unicode, which every pattern has
        raise ValueError(CANNOT)
    return "(" + " OR ".join(dict.fromkeys(_one_way(value, way) for way in _ways(parsed))) + ")"
