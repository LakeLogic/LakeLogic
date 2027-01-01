"""Polars SQL whose decimal arithmetic keeps its digits, as DuckDB and Spark keep them.

Polars gives a decimal result the larger scale of its two inputs. Two money columns divide to two
places (12.34 / 100.00 = 0.12) and two 3-place rates multiply to three (0.175 * 0.175 = 0.031), so
one contract gave different numbers on different engines, with no error. :class:`SQLContext` runs:

* ``a / b`` in floating point, as DuckDB does, when either side is (or may be) a decimal;
* ``a * b`` of two decimals at the sum of their scales, as SQL does;
* ``ROUND`` and ``CAST(... AS DECIMAL)`` with halves away from zero (``polars_rounding``).

A factor of one is put beside the operator (``a * CAST(1 AS DOUBLE) / b``) and nothing else in the
query text changes: operators of equal precedence read left to right, so it lands on the operand.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Any, Dict, FrozenSet, List, Optional, Tuple

import polars as pl
from loguru import logger

from lakelogic.core.pattern_sql import for_polars
from lakelogic.engines.polars_rounding import FLOAT, ROUNDS, TEXT, round_half_up
from lakelogic.engines.polars_version import IS_POLARS_2

#: 38 digits in all; past this many decimal places the whole-number part starts to run out.
_MAX_SCALE = 18
_MARK = "__ll_op_"
#: Polars 2 multiplies decimals at the sum of their scales by itself.
_SCALES_ADD_UP = IS_POLARS_2
#: Polars 2 runs REGEXP_REPLACE, on the first match only. Spark replaces every match.
_FIRST_MATCH_ONLY = re.compile(r"\bREGEXP_REPLACE\s*\(", re.IGNORECASE)

#: Functions whose result has the scale of their (widest) arguments.
_SCALE_KEEPERS = (
    "Sum", "Min", "Max", "First", "Last", "AnyValue", "Coalesce", "Nullif", "Greatest", "Least",
    "Abs", "Paren", "Neg", "Add", "Sub", "Alias", "Lag", "Lead", "FirstValue", "LastValue",
    "Filter", "Subquery", "Distinct",
)  # fmt: skip


class SQLContext(pl.SQLContext):
    """``pl.SQLContext`` with the decimal rule above. Use it wherever Core runs Polars SQL."""

    def __init__(self, frames: Optional[Dict[str, Any]] = None, *, eager: bool = False, **named: Any) -> None:
        super().__init__(eager=eager)
        self._ll_frames: Dict[str, Any] = {}
        for name, frame in {**(frames or {}), **named}.items():
            self.register(name, frame)

    def register(self, name: str, frame: Any) -> "SQLContext":  # type: ignore[override]
        self._ll_frames[name] = frame
        super().register(name, frame)
        return self

    def execute(self, query: str, *, eager: Optional[bool] = None) -> Any:  # type: ignore[override]
        if _FIRST_MATCH_ONLY.search(query):
            # Refused, as Polars 1 does, so the caller's translated DuckDB query runs instead.
            raise pl.exceptions.SQLInterfaceError("unsupported function 'regexp_replace'")
        if "~" in query:
            query = for_polars(query)
        # First, because it writes an expression out twice and each copy's products need their digits.
        query = round_half_up(query, *self._column_types()) if ROUNDS.search(query) else query
        if "/" in query or "*" in query:
            query = keep_decimals(query, self._decimal_scales())
        return super().execute(query, eager=eager)

    def _column_types(self) -> Tuple[Dict[str, Optional[int]], Dict[str, str]]:
        """The decimal scales, and which of the other columns are floats or text."""
        kinds: Dict[str, set] = {}
        for frame in self._ll_frames.values():
            try:
                schema = frame.collect_schema() if hasattr(frame, "collect_schema") else frame.schema
            except Exception:  # noqa: BLE001 - the query itself reports a broken frame
                continue
            for name, dtype in schema.items():
                kind = FLOAT if dtype in (pl.Float32, pl.Float64) else TEXT if dtype == pl.String else ""
                kinds.setdefault(name.lower(), set()).add(kind)
        # Two tables may share a column name: only a type they agree on is used.
        return self._decimal_scales(), {n: k.copy().pop() for n, k in kinds.items() if len(k) == 1 and "" not in k}

    def _decimal_scales(self) -> Dict[str, Optional[int]]:
        """Column name -> decimal scale, or None for a column that is not a decimal."""
        scales: Dict[str, Optional[int]] = {}
        for frame in self._ll_frames.values():
            try:
                schema = frame.collect_schema() if hasattr(frame, "collect_schema") else frame.schema
            except Exception:  # noqa: BLE001 - the query itself reports a broken frame
                continue
            for name, dtype in schema.items():
                scale = (dtype.scale or 0) if isinstance(dtype, pl.Decimal) else None
                # Two tables may share a column name: the wider decimal loses nothing.
                known = scales.get(name.lower())
                scales[name.lower()] = scale if known is None else max(known, scale or 0)
        return scales


def keep_decimals(sql: str, scales: Dict[str, Optional[int]]) -> str:
    """``sql`` with every decimal division and multiplication made exact enough to keep."""
    lowered = sql.lower()
    if all(s is None for s in scales.values()) and "decimal" not in lowered and "numeric" not in lowered:
        return sql
    return _rewrite(sql, frozenset(scales.items()))


@lru_cache(maxsize=512)
def _rewrite(sql: str, scales: FrozenSet[Tuple[str, Optional[int]]]) -> str:
    import sqlglot
    from sqlglot import exp

    try:
        operators = _operators(sql)
    except Exception as exc:  # noqa: BLE001 - not SQL we can read: leave it to Polars
        logger.debug(f"Polars SQL: could not read the operators of a query: {exc}")
        return sql
    if not operators:
        return sql

    marked = _insert(sql, operators, [f"* {_MARK}{i} " for i in range(len(operators))])
    tree = None
    for dialect in ("duckdb", "spark"):
        try:
            tree = sqlglot.parse_one(marked, read=dialect)
            break
        except Exception:  # noqa: BLE001 - the next dialect, then the fallback below
            continue
    if tree is None:
        # A division in floating point is right whatever its operands are.
        logger.debug("Polars SQL: query not parsed; only its divisions keep their digits")
        return _insert(sql, operators, ["* CAST(1 AS DOUBLE) " if op == "/" else "" for _, op in operators])

    read = _Scales(exp, dict(scales), tree)
    texts = [""] * len(operators)
    for column in tree.find_all(exp.Column):
        if not column.name.startswith(_MARK):
            continue
        i = int(column.name[len(_MARK) :])
        inner = column.parent  # left * mark
        outer = inner.parent if inner is not None else None  # (left * mark) <op> right
        if not isinstance(inner, exp.Mul) or not isinstance(outer, (exp.Mul, exp.Div)):
            continue
        left, right = read.of(inner.this), read.of(outer.expression)
        if isinstance(outer, exp.Div):
            if not (left == right == _Scales.PLAIN):
                texts[i] = "* CAST(1 AS DOUBLE) "
        elif not _SCALES_ADD_UP and isinstance(left, int) and isinstance(right, int) and left and right:
            texts[i] = f"* CAST(1 AS DECIMAL(38, {max(left, right, min(left + right, _MAX_SCALE))})) "
    return _insert(sql, operators, texts)


def _operators(sql: str) -> List[Tuple[int, str]]:
    """``(position, "*" or "/")`` of each multiplication and division; not the star of SELECT *."""
    import sqlglot
    from sqlglot.tokens import TokenType as T

    not_an_operand = {T.SELECT, T.DISTINCT, T.ALL, T.COMMA, T.L_PAREN, T.DOT}
    found, before = [], None
    for token in sqlglot.tokenize(sql, read="duckdb"):
        if token.token_type == T.SLASH:
            found.append((token.start, "/"))
        elif token.token_type == T.STAR and before is not None and before not in not_an_operand:
            found.append((token.start, "*"))
        before = token.token_type
    return found


def _insert(sql: str, operators: List[Tuple[int, str]], texts: List[str]) -> str:
    for (at, _), text in reversed(list(zip(operators, texts))):
        sql = sql[:at] + text + sql[at:]
    return sql


class _Scales:
    """The decimal scale of an expression: an int, ``PLAIN`` (known not to be a decimal) or
    ``None`` (not known)."""

    PLAIN = "plain"

    def __init__(self, exp: Any, columns: Dict[str, Optional[int]], tree: Any) -> None:
        self.exp = exp
        self.columns = columns
        self.keepers = tuple(getattr(exp, n) for n in _SCALE_KEEPERS if hasattr(exp, n))
        # A name a CTE or subquery computes is read from its expression.
        self.computed: Dict[str, List[Any]] = {}
        for alias in tree.find_all(exp.Alias):
            if isinstance(alias.parent, exp.Select) and alias.parent is not tree:
                self.computed.setdefault(alias.alias.lower(), []).append(alias.this)
        self.reading: set = set()

    def _widest(self, nodes: List[Any]) -> Any:
        scales = [self.of(n) for n in nodes if n is not None]
        numbers = [s for s in scales if isinstance(s, int)]
        if numbers:
            return max(numbers)
        return self.PLAIN if scales and all(s == self.PLAIN for s in scales) else None

    def of(self, node: Any) -> Any:
        exp = self.exp
        if isinstance(node, exp.Column):
            name = node.name.lower()
            if name in self.computed and name not in self.reading:
                self.reading.add(name)
                try:
                    return self._widest(
                        self.computed[name] + ([_Known(self.columns[name])] if name in self.columns else [])
                    )
                finally:
                    self.reading.discard(name)
            return _Known(self.columns[name]).scale if name in self.columns else None
        if isinstance(node, _Known):
            return node.scale
        if isinstance(node, (exp.Literal, exp.Null, exp.Count, exp.Avg)):
            return self.PLAIN  # Polars reads 0.175 as a float, and averages in floating point
        if isinstance(node, (exp.Cast, exp.TryCast)):
            if node.to.this in (exp.DataType.Type.DECIMAL, exp.DataType.Type.DECIMAL128):
                sizes = [int(p.name) for p in node.to.expressions if p.name.isdigit()]
                return sizes[1] if len(sizes) > 1 else 0
            return self.PLAIN
        if isinstance(node, exp.Mul):
            if isinstance(node.expression, exp.Column) and node.expression.name.startswith(_MARK):
                return self.of(node.this)
            left, right = self.of(node.this), self.of(node.expression)
            if isinstance(left, int) and isinstance(right, int):
                return max(left, right, min(left + right, _MAX_SCALE))
            return None if None in (left, right) else self._of_pair(node)
        if isinstance(node, exp.Div):
            return self.PLAIN  # in floating point, by the rule above
        if isinstance(node, (exp.Case, exp.If)):
            results = [node.args.get("true"), node.args.get("default"), node.args.get("false")]
            results += [i.args.get("true") for i in node.args.get("ifs") or []]
            return self._widest(results)
        if isinstance(node, (exp.Window, exp.Round, exp.Floor, exp.Ceil)):
            return self.of(node.this)
        if isinstance(node, exp.Subquery):
            node = node.this
        if isinstance(node, exp.Select):
            return self._widest(list(node.expressions))
        if isinstance(node, self.keepers):
            return self._widest([c for c in node.iter_expressions()])
        return None

    def _of_pair(self, node: Any) -> Any:
        """One side a decimal, the other a whole number or a float literal: Polars keeps the
        decimal's scale for the first and returns a float for the second."""
        sides = (node.this, node.expression)
        if any(isinstance(s, self.exp.Literal) and "." in s.name for s in sides):
            return self.PLAIN
        return self._widest(list(sides))


class _Known:
    """A scale already known, where a node is expected."""

    def __init__(self, scale: Optional[int]) -> None:
        self.scale: Any = _Scales.PLAIN if scale is None else scale
