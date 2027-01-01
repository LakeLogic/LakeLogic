"""Halves round away from zero in Polars SQL, as they do on DuckDB, Spark and SQL Server.

Polars rounds a half to the even digit, so VAT of 0.005 became 0.00 where every other engine gives
0.01, with no error. This covers the places a contract's SQL rounds: ``ROUND(x, n)`` and
``CAST(x AS DECIMAL(p, s))``, written with ``TRY_CAST`` or ``::`` too.

* A decimal is moved away from zero by a tenth of its own last digit, then rounded. Only an exact
  half is close enough for that to change the answer.
* A float is rounded the way DuckDB does it: times 10^n, half away from zero, divided by 10^n.
* Text is read as a decimal of 18 places first, then treated as one.

An expression whose type cannot be told from the query is left as it is.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Any, Dict, FrozenSet, List, Optional, Tuple

from loguru import logger

#: What a column that is not a decimal holds, when that decides how it rounds.
FLOAT, TEXT = "float", "text"
ROUNDS = re.compile(r"\bround\s*\(|\bdecimal\s*\(|\bnumeric\s*\(", re.IGNORECASE)
_CASTS = ("CAST", "TRY_CAST")
_TEXT_SCALE = 18


def round_half_up(sql: str, scales: Dict[str, Optional[int]], kinds: Dict[str, str]) -> str:
    """``sql`` with each rounding step made to send a half away from zero."""
    if not ROUNDS.search(sql):
        return sql
    return _rewrite(sql, frozenset(scales.items()), frozenset(kinds.items()))


@lru_cache(maxsize=512)
def _rewrite(sql: str, scales: FrozenSet[Tuple[str, Optional[int]]], kinds: FrozenSet[Tuple[str, str]]) -> str:
    import sqlglot
    from sqlglot import exp

    from lakelogic.engines.polars_sql import _Scales

    tree = None
    for dialect in ("duckdb", "spark"):
        try:
            tree = sqlglot.parse_one(sql, read=dialect)
            break
        except Exception:  # noqa: BLE001 - the next dialect, then the query as it was written
            continue
    if tree is None:
        logger.debug("Polars SQL: query not parsed; its halves round as Polars rounds them")
        return sql
    read = _Kinds(exp, _Scales(exp, dict(scales), tree), dict(kinds))
    # Right to left: an inner step always starts after the one around it, so it is done first.
    before = len(sql) + 1
    while True:
        try:
            step = _step_before(sqlglot.tokenize(sql, read="duckdb"), sql, before)
        except Exception as exc:  # noqa: BLE001 - not SQL we can read: leave it to Polars
            logger.debug(f"Polars SQL: could not read the rounding steps of a query: {exc}")
            return sql
        if step is None:
            return sql
        before, start, end, inner, places, wrap = step
        try:
            node = sqlglot.parse_one(inner, read="duckdb")
        except Exception:  # noqa: BLE001
            continue
        new = _halves_away(inner, read.of(node), places)
        if new is not None:
            sql = sql[:start] + wrap.format(new) + sql[end:]


def _halves_away(x: str, kind: Any, places: int) -> Optional[str]:
    if kind == TEXT:
        x, kind = f"CAST({x} AS DECIMAL(38, {_TEXT_SCALE}))", _TEXT_SCALE
    if kind == FLOAT:
        power = f"{10.0**places!r}"
        return f"(SIGN({x}) * FLOOR(ABS({x}) * {power} + 0.5) / {power})" if 0 <= places <= 15 else None
    if not isinstance(kind, int) or kind <= places:
        return None  # not known, or it has no digits to drop
    scale = min(kind + 1, 37)
    tiny = "0." + "0" * (scale - 1) + "1"
    kind = f"DECIMAL(38, {scale})"
    sign = f"CASE WHEN ({x}) < 0 THEN CAST('-{tiny}' AS {kind}) ELSE CAST('{tiny}' AS {kind}) END"
    moved = f"TRY_CAST(TRY_CAST({x} AS {kind}) + {sign} AS DECIMAL(38, {places}))"
    # A number of nearly 38 digits has no room for one more: it takes the plain cast.
    return f"COALESCE({moved}, TRY_CAST({x} AS DECIMAL(38, {places})))"


def _step_before(tokens: List[Any], sql: str, before: int) -> Optional[Tuple[int, int, int, str, int, str]]:
    """The last rounding step that starts before ``before``:
    ``(key, start, end, what is rounded, places, template)``; ``start:end`` is what to replace."""
    for i in range(len(tokens) - 1, -1, -1):
        token = tokens[i]
        if token.start >= before:
            continue
        word = token.text.upper()
        if word == "::":
            size = _decimal_at(tokens, i + 1)
            first = _operand(tokens, i - 1)
            if size is None or first is None:
                continue
            places, last = size
            start, inner = tokens[first].start, sql[tokens[first].start : token.start]
            kind = sql[tokens[i + 1].start : tokens[last].end + 1]
            return token.start, start, tokens[last].end + 1, inner, places, "CAST({} AS " + kind + ")"
        if word not in (*_CASTS, "ROUND") or i + 1 >= len(tokens) or tokens[i + 1].text != "(":
            continue
        close = _closing(tokens, i + 1)
        if close is None:
            continue
        begin = tokens[i + 1].end + 1
        if word == "ROUND":
            comma = next((j for j in _top_level(tokens, i + 1, close) if tokens[j].text == ","), None)
            places = _whole(sql[tokens[comma].end + 1 : tokens[close].start]) if comma is not None else 0
            stop = tokens[comma].start if comma is not None else tokens[close].start
        else:
            stop_at = [j for j in _top_level(tokens, i + 1, close) if tokens[j].text.upper() == "AS"]
            size = _decimal_at(tokens, stop_at[-1] + 1) if stop_at else None
            places, stop = (size[0], tokens[stop_at[-1]].start) if size else (None, 0)
        if places is None:
            continue
        return token.start, begin, stop, sql[begin:stop].strip(), places, "{} "
    return None


def _whole(text: str) -> Optional[int]:
    return int(text) if re.fullmatch(r"\s*\d+\s*", text) else None


def _closing(tokens: List[Any], opening: int) -> Optional[int]:
    depth = 0
    for j in range(opening, len(tokens)):
        depth += {"(": 1, ")": -1}.get(tokens[j].text, 0) if not _quoted(tokens[j]) else 0
        if depth == 0:
            return j
    return None


def _top_level(tokens: List[Any], opening: int, close: int) -> List[int]:
    depth, out = 0, []
    for j in range(opening + 1, close):
        text = "" if _quoted(tokens[j]) else tokens[j].text
        if text == "(":
            depth += 1
        elif text == ")":
            depth -= 1
        elif depth == 0 and text:
            out.append(j)
    return out


def _quoted(token: Any) -> bool:
    return token.token_type.name in ("STRING", "IDENTIFIER")


def _decimal_at(tokens: List[Any], i: int) -> Optional[Tuple[int, int]]:
    """``(places, last token)`` of ``DECIMAL(p, s)`` or ``NUMERIC(p)`` starting at token ``i``."""
    if i + 1 >= len(tokens) or tokens[i].text.upper() not in ("DECIMAL", "NUMERIC") or tokens[i + 1].text != "(":
        return None
    close = _closing(tokens, i + 1)
    sizes = [t.text for t in tokens[i + 2 : close] if t.text != ","] if close is not None else []
    if not 1 <= len(sizes) <= 2 or not all(s.isdigit() for s in sizes):
        return None
    return (int(sizes[1]) if len(sizes) == 2 else 0), close


def _operand(tokens: List[Any], i: int) -> Optional[int]:
    """The first token of what stands before ``::``: a name, a value, a call or a bracket."""
    if i < 0:
        return None
    called = tokens[i].text == ")" and not _quoted(tokens[i])
    if called:
        depth = 0
        while i >= 0:
            depth += {")": 1, "(": -1}.get(tokens[i].text, 0) if not _quoted(tokens[i]) else 0
            if depth == 0:
                break
            i -= 1
        if i < 0:
            return None
        if i > 0 and tokens[i - 1].end + 1 == tokens[i].start and re.fullmatch(r"\w+", tokens[i - 1].text):
            i -= 1
        else:
            return i
    while i > 1 and tokens[i - 1].text == ".":
        i -= 2
    return i


class _Kinds:
    """A decimal's scale (an int), ``FLOAT``, ``TEXT``, or ``None`` when it cannot be told."""

    def __init__(self, exp: Any, scales: Any, kinds: Dict[str, str]) -> None:
        self.exp, self.scales, self.kinds = exp, scales, kinds
        self.reading: set = set()

    def of(self, node: Any) -> Any:
        scale = self.scales.of(node)
        if isinstance(scale, int):
            return None if self._other(node) == FLOAT else scale
        return self._other(node) if scale == self.scales.PLAIN else None

    def _other(self, node: Any) -> Optional[str]:
        exp = self.exp
        if isinstance(node, exp.Column):
            name = node.name.lower()
            if name in self.scales.computed:
                if name in self.reading:
                    return None
                self.reading.add(name)
                try:
                    found = {self._other(n) for n in self.scales.computed[name]}
                finally:
                    self.reading.discard(name)
                if name in self.scales.columns:
                    found.add(self.kinds.get(name))
                return found.pop() if len(found) == 1 else None
            return self.kinds.get(name)
        if isinstance(node, (exp.Div, exp.Avg)):
            return FLOAT
        if isinstance(node, exp.Literal):
            return TEXT if node.is_string else FLOAT if "." in node.name else None
        if isinstance(node, (exp.Cast, exp.TryCast)):
            kind = node.to.this
            types = exp.DataType.Type
            return FLOAT if kind in (types.DOUBLE, types.FLOAT) else TEXT if kind in exp.DataType.TEXT_TYPES else None
        if isinstance(node, (exp.Mul, exp.Add, exp.Sub)):
            return FLOAT if FLOAT in (self._other(node.this), self._other(node.expression)) else None
        if isinstance(node, (exp.Paren, exp.Neg, exp.Abs, exp.Sum, exp.Min, exp.Max, exp.Round, exp.Window)):
            return self._other(node.this)
        if isinstance(node, exp.Coalesce):
            return self._other(node.this)
        return None


def as_decimal(col: Any, source: Any, target: Any, *, empty_if_too_big: bool = True) -> Any:
    """The column ``col`` (of type ``source``) as the decimal ``target``, halves away from zero and
    empty where it does not fit. The same rule as above, for a cast made outside SQL.
    ``empty_if_too_big=False`` lets Polars stop on a float that does not fit, as DuckDB does."""
    import polars as pl

    places = target.scale or 0
    if isinstance(source, pl.Decimal):
        # A number of nearly 38 digits has no room for one more: it takes the plain cast.
        moved = _nudged(col, source.scale or 0, places)
        return pl.coalesce(moved.cast(target, strict=False), col.cast(target, strict=False))
    if source == pl.String:
        # 18 places leave room for 20 whole digits; a longer number takes the plain cast.
        exact = _nudged(col.cast(pl.Decimal(38, _TEXT_SCALE), strict=False), _TEXT_SCALE, places)
        return pl.coalesce(exact.cast(target, strict=False), col.cast(target, strict=False))
    if source in (pl.Float32, pl.Float64):
        power = 10.0**places
        rounded = col.sign() * (col.abs() * power + 0.5).floor() / power
        if not empty_if_too_big:
            return rounded.cast(target, strict=False)
        # A float too big for the decimal RAISES even with strict=False ("decimal precision 5
        # can't fit values with 7 digits"), stopping the whole load for one value (2026-12-30).
        fits = rounded.abs() < 10.0 ** ((target.precision or 38) - places)
        return pl.when(fits).then(rounded).cast(target, strict=False)
    return col.cast(target, strict=False)


def _nudged(col: Any, scale: int, places: int) -> Any:
    from decimal import Decimal

    import polars as pl

    if scale <= places:
        return col
    finer = min(scale + 1, 37)
    tiny = Decimal(1).scaleb(-finer)
    # Room for the extra digit first, empty where there is none: adding without it stops the load.
    col = col.cast(pl.Decimal(38, finer), strict=False)
    return col + pl.when(col < 0).then(pl.lit(-tiny)).otherwise(pl.lit(tiny))
