"""Contract SQL (written in Spark's dialect) translated for DuckDB (the polars and duckdb engines).

sqlglot's ``spark`` -> ``duckdb`` transpile is the base. Fixed here:

- ``UNIX_TIMESTAMP(x)``: sqlglot writes ``EPOCH(STRPTIME(x, '%Y-%m-%d %H:%M:%S'))``, which DuckDB
  refuses when ``x`` is a TIMESTAMP (binder error ``strptime(TIMESTAMP, STRING_LITERAL)``; LakeFreight
  gold_fact_stop / gold_fact_parcel_scan in the Studio rehearsal, 2026-12-10). One argument (or the
  default pattern) -> ``CAST(FLOOR(EPOCH(CAST(x AS TIMESTAMPTZ))) AS BIGINT)``: the cast takes a
  TIMESTAMP, a DATE or a string alike and, like Spark, reads a zone-less value in the session's
  time zone; Spark returns whole seconds. ``UNIX_TIMESTAMP()`` -> the same of CURRENT_TIMESTAMP.
  ``UNIX_TIMESTAMP(s, fmt)`` keeps sqlglot's ``STRPTIME``: a pattern means a string.
- ``FROM_JSON(x, '<Spark DDL>')``: sqlglot passes the DDL string through as DuckDB's JSON structure
  ("Malformed JSON at byte 0"). The DDL is parsed and written as DuckDB's structure (``array<struct<a:
  string>>`` -> ``[{"a": "VARCHAR"}]``); malformed JSON gives NULL, as in Spark (LakeConform
  silver_alpha_order_line).
- ``LATERAL VIEW [OUTER] [POS]EXPLODE(arr) t AS [pos,] col``: sqlglot's ``CROSS JOIN LATERAL (...)``
  leaves the subquery without the alias ``t``, so ``t.col`` does not resolve. Written as a join to an
  ``UNNEST ... WITH ORDINALITY`` subquery aliased ``t`` (``LEFT JOIN ... ON TRUE`` for OUTER); pos is
  0-based as in Spark.
- ``TRUNC(d, 'MM')`` and ``DATE_TRUNC('YYYY', d)``: Spark's unit spellings are passed through, and
  DuckDB knows only ``month``, ``year`` and so on. Written as DuckDB's names, and ``TRUNC``
  keeps Spark's DATE result.

Silent differences: SQL that runs on DuckDB as written can still mean something else than in Spark.
``needs_spark_translation`` names those, so callers translate first instead of only after an error:

- ``REGEXP_REPLACE(s, p, r)`` replaces every match in Spark, the first only in DuckDB (the translation
  adds ``'g'``; LakeConform silver_alpha_payment).
- A backslash in a string literal: Spark unescapes literals (``'\\d'`` is the regex ``\\d``), DuckDB
  and polars do not, so a rule spelled as Spark wants it never matched (silver_alpha_event).
  ``unescape_spark_literals`` does Spark's unescape for the polars SQL engine.
"""

from __future__ import annotations

import json
import re
from typing import List, Optional

import sqlglot
from sqlglot import exp

from lakelogic.engines.duckdb_version import IS_DUCKDB_2

_DEFAULT_FMT = "%Y-%m-%d %H:%M:%S"

# Spark's string-literal escapes (unescapeSQLString). Any other escaped character is kept without its
# backslash; \% and \_ keep it (they are LIKE escapes).
_SPARK_ESCAPES = {"0": "\0", "b": "\b", "n": "\n", "r": "\r", "t": "\t", "Z": "\x1a", "\\": "\\", "'": "'", '"': '"'}


def _iter_literals(sql: str):
    """Yield ``(start, end, body)`` for each single-quoted literal of Spark SQL (``end`` exclusive,
    quotes included). Backslash escapes and doubled quotes stay inside the body as written."""
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c == "-" and sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
            continue
        if c in ('"', "`"):
            j = sql.find(c, i + 1)
            i = n if j < 0 else j + 1
            continue
        if c != "'":
            i += 1
            continue
        j = i + 1
        while j < n:
            if sql[j] == "\\" and j + 1 < n:
                j += 2
                continue
            if sql[j] == "'":
                if j + 1 < n and sql[j + 1] == "'":
                    j += 2
                    continue
                break
            j += 1
        yield i, min(j + 1, n), sql[i + 1 : j]
        i = j + 1


def _spark_unescape(body: str) -> str:
    out: List[str] = []
    i = 0
    while i < len(body):
        c = body[i]
        if c == "\\" and i + 1 < len(body):
            n = body[i + 1]
            if n in ("%", "_"):
                out.append("\\" + n)
            else:
                out.append(_SPARK_ESCAPES.get(n, n))
            i += 2
            continue
        if c == "'" and body.startswith("''", i):
            out.append("'")
            i += 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


def unescape_spark_literals(sql: str) -> str:
    """``sql`` with every single-quoted literal unescaped as Spark reads it and re-quoted for an engine
    whose literals take backslashes as written (polars SQL, DuckDB): ``'\\\\d'`` -> ``'\\d'``,
    ``'it\\'s'`` -> ``'it''s'``. Literals without a backslash are untouched."""
    parts: List[str] = []
    last = 0
    for start, end, body in _iter_literals(sql):
        if "\\" not in body:
            continue
        parts.append(sql[last:start])
        parts.append("'" + _spark_unescape(body).replace("'", "''") + "'")
        last = end
    if not parts:
        return sql
    parts.append(sql[last:])
    return "".join(parts)


_SILENT = re.compile(r"\b(REGEXP_REPLACE|FROM_JSON)\s*\(|\bLATERAL\s+VIEW\b|\bRLIKE\b", re.IGNORECASE)


def needs_spark_translation(sql: str) -> bool:
    """True when ``sql`` holds Spark that DuckDB runs differently (or refuses), so the translation
    should be tried first: REGEXP_REPLACE (global in Spark), FROM_JSON with a DDL schema, LATERAL VIEW,
    RLIKE, or a backslash in a string literal (Spark unescapes it)."""
    if _SILENT.search(sql):
        return True
    return any("\\" in body for _, _, body in _iter_literals(sql))


def _epoch_seconds(value: exp.Expression) -> exp.Expression:
    return sqlglot.parse_one(f"CAST(FLOOR(EPOCH(CAST({value.sql('duckdb')} AS TIMESTAMPTZ))) AS BIGINT)", read="duckdb")


def _json_structure(dt: exp.DataType):
    """A Spark DataType as DuckDB's ``from_json`` structure (JSON-able)."""
    if dt.is_type(exp.DataType.Type.ARRAY):
        return [_json_structure(dt.expressions[0])]
    if dt.is_type(exp.DataType.Type.STRUCT):
        out = {}
        for col in dt.expressions:
            out[col.name] = _json_structure(col.args["kind"])
        return out
    return dt.sql("duckdb")


def _from_json(node: exp.FromJson) -> Optional[exp.Expression]:
    schema = node.expression
    if not (isinstance(schema, exp.Literal) and schema.is_string) or node.this is None:
        return None
    try:
        dt = exp.DataType.build(schema.this, dialect="spark")
        structure = json.dumps(_json_structure(dt))
    except Exception:  # noqa: BLE001 - leave sqlglot's form
        return None
    x = node.this.sql("duckdb")
    lit = structure.replace("'", "''")
    return sqlglot.parse_one(f"CASE WHEN json_valid({x}) THEN from_json({x}, '{lit}') END", read="duckdb")


def _lateral_views_to_joins(select: exp.Select) -> None:
    """Spark ``LATERAL VIEW [OUTER] [POS]EXPLODE`` on ``select`` -> joins to an UNNEST subquery."""
    laterals = select.args.get("laterals") or []
    keep = []
    for lat in laterals:
        fn = lat.this
        if not (lat.args.get("view") and isinstance(fn, (exp.Explode, exp.Posexplode))):
            keep.append(lat)
            continue
        alias = lat.args.get("alias")
        table = alias.name if alias is not None and alias.name else "_ll_lv"
        cols = [c.name for c in (alias.columns if alias is not None else [])]
        pos_mode = isinstance(fn, exp.Posexplode)
        if pos_mode:
            pos, col = (cols if len(cols) >= 2 else ["pos", "col"])[:2]
        else:
            pos, col = None, (cols[0] if cols else "col")
        arr = fn.this.sql("duckdb")
        q = lambda s: '"' + s.replace('"', '""') + '"'  # noqa: E731
        if pos_mode:
            inner = (
                f"SELECT CAST(_ll_o - 1 AS INT) AS {q(pos)}, _ll_v AS {q(col)} "
                f"FROM UNNEST({arr}) WITH ORDINALITY AS _ll_u(_ll_v, _ll_o)"
            )
        else:
            inner = f"SELECT UNNEST({arr}) AS {q(col)}"
        kind = "LEFT JOIN" if lat.args.get("outer") else "CROSS JOIN"
        on = " ON TRUE" if lat.args.get("outer") else ""
        join = sqlglot.parse_one(f"SELECT 1 FROM _x {kind} LATERAL ({inner}) AS {q(table)}{on}", read="duckdb")
        select.append("joins", join.args["joins"][0])
    select.set("laterals", keep or None)


#: Spark's truncation units, including the Oracle-style ``TRUNC(d, 'MM')`` spellings, as DuckDB names them.
#: sqlglot passes the unit through, and DuckDB refuses ``'MM'`` ("extract specifier "MM" not
#: recognized"; LakeCouncil gold_fact_rent_monthly and three more monthly facts, 2026-12-16).
_TRUNC_UNITS = {
    "YEAR": "year",
    "YYYY": "year",
    "YY": "year",
    "QUARTER": "quarter",
    "MONTH": "month",
    "MM": "month",
    "MON": "month",
    "WEEK": "week",
    "DAY": "day",
    "DD": "day",
    "HOUR": "hour",
    "MINUTE": "minute",
    "SECOND": "second",
}


def _trunc_unit(node: exp.Expression) -> exp.Expression:
    unit = node.args.get("unit")
    name = _TRUNC_UNITS.get(unit.name.upper()) if unit is not None and unit.name else None
    if not name or unit.name == name:
        return node
    new = node.copy()
    new.set("unit", exp.Literal.string(name) if isinstance(unit, exp.Literal) else exp.var(name))
    return new


#: Marks a ``CONCAT_WS(sep, <list>)`` written by ``_joined_list``.
_JOINED_LIST = "/* list joined */"


def _joined_list(node: exp.ConcatWs) -> exp.Expression:
    """``CONCAT_WS(sep, x)`` as Spark joins it when ``x`` is a list: ``a,b``. DuckDB 1 writes ``[a, b]``
    (LakeConform gold_fact_order_summary.skus, 2026-12-20); DuckDB 2 does as Spark. The type of ``x`` is
    not known here, so it is asked for at run time; joining one plain value gives that value."""
    sep, x = (e.sql("duckdb") for e in node.expressions)
    as_list = f"from_json(to_json({x}), '[\"VARCHAR\"]')"
    joined = sqlglot.parse_one(
        f"COALESCE(CASE WHEN json_type(to_json({x})) = 'ARRAY' THEN array_to_string({as_list}, {sep}) "
        f"ELSE CAST({x} AS VARCHAR) END, '')",
        read="duckdb",
    )
    joined.add_comments([_JOINED_LIST[2:-2]])
    return joined


def _rewrite(node: exp.Expression) -> exp.Expression:
    if isinstance(node, exp.ConcatWs) and len(node.expressions) == 2 and not IS_DUCKDB_2:
        return _joined_list(node)
    if isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
        node = _trunc_unit(node)
    if isinstance(node, exp.DateTrunc) and not isinstance(node.parent, exp.Cast):
        # Spark's TRUNC(d, unit) returns a DATE; DuckDB's date_trunc of a DATE returns a TIMESTAMP.
        return exp.cast(node, exp.DataType.build("DATE"))
    if isinstance(node, exp.Select) and node.args.get("laterals"):
        _lateral_views_to_joins(node)
        return node
    if isinstance(node, exp.FromJson):
        return _from_json(node) or node
    if (
        isinstance(node, exp.TimestampTrunc)
        and node.this is not None
        and not (isinstance(node.this, exp.Cast) and node.this.to.is_type("timestamp", "timestamptz"))
    ):
        # Spark's DATE_TRUNC casts its argument to TIMESTAMP; DuckDB's date_trunc refuses a
        # VARCHAR (LakeConform silver_alpha_reading). A no-op on a TIMESTAMP.
        new = node.copy()
        new.set("this", exp.cast(node.this.copy(), exp.DataType.build("TIMESTAMP")))
        return new
    if isinstance(node, exp.StrToUnix):
        x = node.this
        fmt = node.args.get("format")
        fmt_s = fmt.this if isinstance(fmt, exp.Literal) and fmt.is_string else None
        if x is None or isinstance(x, exp.CurrentTimestamp):
            return _epoch_seconds(exp.CurrentTimestamp())
        if fmt is None or (fmt_s is not None and fmt_s.replace("strict", "") == _DEFAULT_FMT):
            return _epoch_seconds(x)
    return node


def spark_to_duckdb(sql: str) -> Optional[str]:
    """``sql`` read as Spark SQL and written as DuckDB SQL, or None when sqlglot cannot. ``sql`` may be a
    whole statement or one expression (a rule, a filter, a derive)."""
    try:
        trees = sqlglot.parse(sql, read="spark")
        if len(trees) != 1 or trees[0] is None:
            return None
        return trees[0].transform(_rewrite).sql(dialect="duckdb")
    except Exception:  # noqa: BLE001 - no translation is the same as before
        return None


def duckdb_candidates(sql: str) -> List[str]:
    """The SQL to try on DuckDB, in order. Spark that DuckDB runs differently (``needs_spark_translation``)
    goes translated first; anything else runs as written first, so SQL that already ran keeps running
    exactly as written, and the translation is the retry."""
    from lakelogic.core.pattern_sql import for_duckdb

    as_written, translated = for_duckdb(sql), spark_to_duckdb(sql)
    if not translated or translated == sql:
        return [as_written]
    joins_list = _JOINED_LIST in translated and _JOINED_LIST not in sql
    if joins_list or needs_spark_translation(sql):
        return [translated, as_written]
    return [as_written, translated]
