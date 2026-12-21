"""``~`` and ``REGEXP_FULL_MATCH`` in a rule, said the same way to every engine.

Rules are read as DuckDB, where ``ref ~ 'A[0-9]+'`` asks that the WHOLE value matches. sqlglot keeps
that meaning in some releases only (28 to 30.21 do; those before and after read it as "contains"),
so a bad value such as ``xA1x`` passed or failed by which one was installed. Both are written here as
``RLIKE '^(A[0-9]+)$'``, which every release reads alike, before anything is translated.
"""

from __future__ import annotations

from typing import Any, Iterator, List, Tuple


def _whole(pattern: str) -> str:
    # A plain group: Snowflake has no ``(?:``, and DuckDB's patterns have no back references to move.
    return f"^({pattern})$"


def whole_value_matches(sql: str) -> str:
    """``sql`` with each ``~ 'p'`` as ``RLIKE '^(p)$'`` and each ``!~ 'p'`` as ``NOT RLIKE``.

    Raises ``ValueError`` when the pattern is not one piece of text: what it would match cannot be
    said to another engine, and "contains" would let bad values through."""
    tokens, out, at = [], [], 0
    for tokens, i, start, negated in _marks(sql):
        value = tokens[i + 1] if i + 1 < len(tokens) else None
        then = tokens[i + 2].text if i + 2 < len(tokens) else ""
        if value is None or not _is_text(value) or then in ("||", "+"):
            raise ValueError("The pattern after ~ must be written as one piece of text, in quotes.")
        text = _whole(value.text).replace("'", "''")
        out.append(f"{sql[at:start]} {'NOT ' if negated else ''}RLIKE '{text}'")
        at = value.end + 1
    return "".join(out) + sql[at:]


def for_duckdb(sql: str) -> str:
    """``sql`` with each ``~`` as ``SIMILAR TO``, which asks for the whole value on every DuckDB.
    DuckDB 2 reads ``~`` as "contains", so a rule written on DuckDB 1 would let bad values through."""
    out, at = [], 0
    try:
        for tokens, i, start, negated in _marks(sql):
            out.append(f"{sql[at:start]} {'NOT ' if negated else ''}SIMILAR TO ")
            at = tokens[i].end + 1
    except Exception:  # noqa: BLE001 - not readable as DuckDB: DuckDB says what is wrong with it
        return sql
    return "".join(out) + sql[at:]


def for_polars(sql: str) -> str:
    """``sql`` with each ``~`` as a match of the whole value; Polars reads ``~`` as "contains"."""
    try:
        return whole_value_matches(sql)
    except Exception:  # noqa: BLE001 - a pattern that is not one text: Polars runs or refuses it as written
        return sql


def _is_text(token: Any) -> bool:
    from sqlglot.tokens import TokenType

    return token.token_type == TokenType.STRING


def _marks(sql: str) -> Iterator[Tuple[List[Any], int, int, bool]]:
    """Each ``~`` and ``!~`` that matches a pattern: all tokens, its index, where it starts, whether negated."""
    if "~" not in sql:
        return
    import sqlglot

    tokens = sqlglot.tokenize(sql, read="duckdb")
    i = 0
    while i < len(tokens):
        t, start = tokens[i], tokens[i].start
        negated = t.text == "!~"
        if t.text == "!" and i + 1 < len(tokens) and tokens[i + 1].text == "~" and tokens[i + 1].start == t.end + 1:
            negated, i = True, i + 1  # older releases read ``!~`` as two marks
            t = tokens[i]
        if t.text not in ("~", "!~") or _is_text(t) or not _after_a_value(tokens, i, negated):
            i += 1
            continue
        value = tokens[i + 1] if i + 1 < len(tokens) else None
        if value is not None and value.text in ("~", "*") and value.start == t.end + 1:
            i += 2  # ``~~`` and ``~*`` are other marks, which older releases read as two
            continue
        yield tokens, i, start, negated
        i += 2


#: What can stand before a ``~`` that turns a number's bits around (``~5``), never before a match.
_NO_VALUE_YET = frozenset(
    "( [ , = == < > <= >= <> != + - * / // % | & || ~ << >> SELECT DISTINCT WHERE AND OR NOT WHEN THEN ELSE CASE ON BY "
    "HAVING QUALIFY IN BETWEEN LIKE ILIKE LIMIT OFFSET VALUES".split()
)


def _after_a_value(tokens: Any, i: int, negated: bool) -> bool:
    return negated or (i > 0 and tokens[i - 1].text.upper() not in _NO_VALUE_YET)


def full_match(node: Any) -> Any:
    """For ``tree.transform``: ``REGEXP_FULL_MATCH(x, 'p')`` as a match of ``^(p)$``."""
    from sqlglot import exp

    value = pattern = None
    if isinstance(node, getattr(exp, "RegexpFullMatch", ())):
        if not node.args.get("options"):
            value, pattern = node.this, node.expression
    elif isinstance(node, exp.Anonymous) and str(node.this).upper() == "REGEXP_FULL_MATCH":
        if len(node.expressions) == 2:
            value, pattern = node.expressions
    if value is None or not isinstance(pattern, exp.Literal) or not pattern.is_string:
        return node
    return exp.RegexpLike(this=value.copy(), expression=exp.Literal.string(_whole(pattern.name)))


def read_rule(sql: str) -> Any:
    """One statement written in DuckDB's words, parsed, with whole-value matches made plain."""
    import sqlglot

    return sqlglot.parse_one(whole_value_matches(sql), read="duckdb").transform(full_match)
