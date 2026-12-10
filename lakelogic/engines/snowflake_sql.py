"""Contract SQL (written in Spark's dialect) translated for Snowflake.

Contracts share one SQL string across engines and that string is Spark SQL. The Snowflake
adapter used to send it unchanged; an audit of the Fabric blueprint corpora (2026-12-10) found
Spark-only functions, two-argument ``DATEDIFF``, ``LATERAL VIEW`` and ``FILTER (WHERE ..)`` that
Snowflake refuses. sqlglot (``spark`` -> ``snowflake``) is the base; the cases it gets wrong or
leaves alone are rewritten here on its parse tree (mirrors ``bigquery_sql``):

- ``UNIX_TIMESTAMP([x[, fmt]])`` -> ``DATE_PART(EPOCH_SECOND, ..)`` (sqlglot writes STR_TO_UNIX,
  which is not a Snowflake function).
- ``FROM_UNIXTIME(u[, fmt])`` -> ``TO_CHAR(TO_TIMESTAMP(u), fmt)``.
- ``TO_DATE(s, fmt)`` / ``TO_TIMESTAMP(s, fmt)`` / ``DATE_FORMAT(t, fmt)`` -> ``TRY_TO_DATE`` /
  ``TRY_TO_TIMESTAMP`` / ``TO_CHAR`` with the Java pattern rewritten as a Snowflake format
  (``yyyyMMdd`` -> ``YYYYMMDD``, ``HH:mm:ss.SSS`` -> ``HH24:MI:SS.FF3``, ...). Spark returns NULL
  for a string that does not match, hence ``TRY_``.
- ``TO_DATE(x)`` -> ``TO_DATE(x)`` (sqlglot writes TRY_TO_DATE, which refuses a TIMESTAMP).
- ``DATEDIFF(end, start)`` -> ``DATEDIFF(DAY, start, end)`` (sqlglot; pinned by a test) and
  ``DATEDIFF(MINUTE, a, b)``: sqlglot casts both sides to DATE, which zeroes every sub-day
  difference; the casts are removed.
- ``x RLIKE p`` -> ``REGEXP_INSTR(x, p) > 0``: Snowflake's REGEXP_LIKE matches the WHOLE string,
  Spark's RLIKE matches anywhere.
- ``CONCAT_WS(sep, a, ..)`` -> ``ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(a, ..), sep)``: Spark
  skips NULL parts; sqlglot's COALESCE(a, '') keeps a separator for each.
- ``MAX(arr)`` / ``MIN(arr)`` (an array column, e.g. aliased from ``COLLECT_SET``) ->
  ``CAST(GET(ARRAY_AGG(arr) WITHIN GROUP (ORDER BY arr DESC), 0) AS ARRAY)``: Snowflake's MAX
  refuses an ARRAY; ``CONCAT_WS(sep, arr)`` joins the array's elements (``ARRAY_TO_STRING``).
- ``SPLIT(s, p)`` -> ``SPLIT(s, literal)`` (sqlglot writes REGEXP_SPLIT, not a Snowflake function);
  a real regex goes through ``REGEXP_REPLACE`` to CHR(31) first.
- ``FROM_JSON(j, schema)`` -> ``PARSE_JSON(j)`` (a VARIANT; fields read with ``:``).
- ``TRY_CAST(x AS T)`` -> ``TRY_CAST(CAST(x AS VARCHAR) AS T)`` (Snowflake's TRY_CAST takes only
  a string; sqlglot drops the TRY).
- ``COUNT(*) FILTER (WHERE c)`` -> ``COUNT_IF(c)``, ``agg(x) FILTER (WHERE c)`` ->
  ``agg(IFF(c, x, NULL))`` (sqlglot; pinned by tests).
- ``LATERAL VIEW [OUTER] [POS]EXPLODE(arr) t AS [i,] v`` -> ``, LATERAL FLATTEN(INPUT => arr
  [, OUTER => TRUE]) t``; ``v`` reads ``t.VALUE``, ``v.f`` reads ``t.VALUE:f``, ``i`` reads
  ``t.INDEX``.
- ``SELECT .., EXPLODE(arr) AS x ..`` -> the select wrapped and flattened.
- ``SEQUENCE(a, b, INTERVAL n DAY)`` exploded -> a FLATTEN over ``ARRAY_GENERATE_RANGE(0,
  DATEDIFF(DAY, a, b) + 1, n)`` and ``DATEADD(DAY, VALUE, a)``.
- Backtick-quoted plain names (```order```) become UPPER-case quoted names, as Snowflake stores
  an unquoted name (see ``snowflake._fold``); ``upper_quoted=False`` keeps the spelling.

``to_snowflake`` returns None (and logs why) when the SQL does not parse as Spark or a construct
cannot be translated; callers then send the SQL unchanged (it may already be Snowflake SQL).
``spark_leftovers`` names the Spark-only constructs still present in a string.
"""

from __future__ import annotations

import re
from typing import List, Optional

import sqlglot
from sqlglot import exp

_SUBDAY = {"MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR"}
_DATE_STEPS = {"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"}
_REGEX_META = set(".^$*+?()[]{}|\\")
_PLAIN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_FRAGMENT_ALIAS = "__lakelogic_expr"
_ARR = "__lakelogic_arr"
_SEQ_START = "__lakelogic_seq_start"
_SEQ_END = "__lakelogic_seq_end"

# sqlglot holds a Spark (Java) date pattern as strftime, with "strict" after numeric fields.
# Each strftime token -> its Snowflake format element. Spark output case is kept: MMM -> "Jan"
# ("Mon"), EEE -> "Mon" ("Dy"), a -> "PM" ("AM").
_STRFTIME_TO_SNOWFLAKE = {
    "%Y": "YYYY",
    "%y": "YY",
    "%m": "MM",
    "%-m": "MM",
    "%d": "DD",
    "%-d": "DD",
    "%H": "HH24",
    "%-H": "HH24",
    "%I": "HH12",
    "%-I": "HH12",
    "%M": "MI",
    "%-M": "MI",
    "%S": "SS",
    "%-S": "SS",
    "%b": "Mon",
    "%B": "MMMM",
    "%a": "Dy",
    "%p": "AM",
    "%z": "TZHTZM",
    "%Z": "TZH:TZM",
}

# Spark-only constructs that must not survive translation (the corpus test checks every output).
_LEFTOVERS = {
    "UNIX_TIMESTAMP": re.compile(r"\bUNIX_TIMESTAMP\s*\(", re.I),
    "STR_TO_UNIX": re.compile(r"\bSTR_TO_UNIX\s*\(", re.I),
    "UNIX_TO_STR": re.compile(r"\bUNIX_TO_STR\s*\(", re.I),
    "FROM_UNIXTIME": re.compile(r"\bFROM_UNIXTIME\s*\(", re.I),
    "EXPLODE": re.compile(r"\b(POS)?EXPLODE\s*\(", re.I),
    "COLLECT_LIST": re.compile(r"\bCOLLECT_LIST\s*\(", re.I),
    "COLLECT_SET": re.compile(r"\bCOLLECT_SET\s*\(", re.I),
    "FROM_JSON": re.compile(r"\bFROM_JSON\s*\(", re.I),
    "SIZE": re.compile(r"(?<![\w.])SIZE\s*\(", re.I),
    "DATE_FORMAT": re.compile(r"\bDATE_FORMAT\s*\(", re.I),
    "LATERAL VIEW": re.compile(r"\bLATERAL\s+VIEW\b", re.I),
    "FILTER (WHERE": re.compile(r"\bFILTER\s*\(\s*WHERE\b", re.I),
    "RLIKE": re.compile(r"\bRLIKE\b", re.I),
    "REGEXP_SPLIT": re.compile(r"\bREGEXP_SPLIT\s*\(", re.I),
    "SEQUENCE": re.compile(r"\bSEQUENCE\s*\(", re.I),
    "Java date pattern": re.compile(r"'[^']*(yyyy|HH:mm|mm:ss)[^']*'"),
    "backtick": re.compile(r"`"),
}


class SnowflakeTranslationError(ValueError):
    """A Spark construct this translator cannot express in Snowflake."""


def _T(*names: str) -> tuple:
    """The sqlglot node classes named, skipping any this sqlglot version lacks (see bigquery_sql)."""
    return tuple(getattr(exp, n) for n in names if isinstance(getattr(exp, n, None), type))


def _raw(sql: str) -> exp.Expression:
    """A Snowflake expression, parsed in Snowflake's dialect."""
    return sqlglot.parse_one(sql, read="snowflake")


def _sf(node: exp.Expression) -> str:
    return node.sql(dialect="snowflake")


def _anon(name: str, *args: exp.Expression) -> exp.Anonymous:
    return exp.Anonymous(this=name, expressions=list(args))


def _unit(node: exp.Expression) -> str:
    unit = node.args.get("unit")
    if unit is None:
        return ""
    text = (unit.name if hasattr(unit, "name") and unit.name else unit.sql()).strip("'\"").upper()
    return text[:-1] if text.endswith("S") and text[:-1] in _SUBDAY | _DATE_STEPS else text


def _string_arg(node: Optional[exp.Expression]) -> Optional[str]:
    if isinstance(node, _T("Literal")) and node.is_string:
        return node.this
    return None


def snowflake_format(strftime_fmt: str) -> str:
    """A sqlglot strftime pattern (read from a Spark/Java pattern) as a Snowflake format.

    Java-quoted text (``'T'``) becomes Snowflake-quoted text (``"T"``); separators and digits pass
    through; any other letter is refused, since Snowflake would read it as a format element."""
    fmt = strftime_fmt.replace("strict", "").replace("%f_three", "%FF3")
    out: List[str] = []
    i = 0
    while i < len(fmt):
        ch = fmt[i]
        if fmt.startswith("%FF3", i):
            out.append("FF3")  # SSS: milliseconds
            i += 4
            continue
        if ch == "%":
            tok = fmt[i : i + 3] if fmt[i + 1 : i + 2] == "-" else fmt[i : i + 2]
            if tok == "%%":
                out.append("%")
            elif tok == "%f":
                out.append("FF6")  # SSSSSS: microseconds
            elif tok in _STRFTIME_TO_SNOWFLAKE:
                out.append(_STRFTIME_TO_SNOWFLAKE[tok])
            else:
                raise SnowflakeTranslationError(f"date pattern element {tok!r} has no Snowflake format")
            i += len(tok)
            continue
        if ch == "'":
            end = fmt.find("'", i + 1)
            if end < 0:
                raise SnowflakeTranslationError("unterminated quote in a date pattern")
            out.append('"' + fmt[i + 1 : end] + '"')
            i = end + 1
            continue
        if ch.isalpha():
            j = i
            while j < len(fmt) and fmt[j] == ch:
                j += 1
            run = fmt[i:j]
            if run in ("XXX", "ZZZZZ"):
                out.append("TZH:TZM")
            elif run in ("XX", "Z", "ZZ"):
                out.append("TZHTZM")
            else:
                raise SnowflakeTranslationError(f"date pattern letters {run!r} have no Snowflake format")
            i = j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _fmt_literal(node: Optional[exp.Expression]) -> Optional[exp.Literal]:
    fmt = _string_arg(node)
    if fmt is None:
        return None
    return exp.Literal.string(snowflake_format(fmt))


def _is_default_timestamp_fmt(fmt: Optional[str]) -> bool:
    return not fmt or fmt.replace("strict", "") == "%Y-%m-%d %H:%M:%S"


def _rewrite_node(node: exp.Expression) -> exp.Expression:  # noqa: C901 - one dispatch table
    """One Spark node rewritten for Snowflake, or returned unchanged."""
    if isinstance(node, _T("StrToUnix")):
        x = node.this
        fmt = node.args.get("format")
        if x is None or isinstance(x, _T("CurrentTimestamp")):
            return _raw("DATE_PART(EPOCH_SECOND, CURRENT_TIMESTAMP())")
        if _is_default_timestamp_fmt(_string_arg(fmt)):
            # TO_TIMESTAMP takes a TIMESTAMP, a DATE or a string in the default layout alike.
            return _anon("DATE_PART", exp.var("EPOCH_SECOND"), _anon("TO_TIMESTAMP", x))
        lit = _fmt_literal(fmt)
        if lit is None:
            raise SnowflakeTranslationError("UNIX_TIMESTAMP with a non-literal format")
        return _anon("DATE_PART", exp.var("EPOCH_SECOND"), _anon("TRY_TO_TIMESTAMP", x, lit))
    if isinstance(node, _T("UnixToStr")):
        fmt = _string_arg(node.args.get("format")) or "%Y-%m-%d %H:%M:%S"
        return _anon("TO_CHAR", _anon("TO_TIMESTAMP", node.this), exp.Literal.string(snowflake_format(fmt)))
    if isinstance(node, _T("UnixToTime")) and node.args.get("scale") is None:
        return _anon("TO_TIMESTAMP", node.this)
    if isinstance(node, _T("TsOrDsToDate", "StrToDate")):
        fmt = node.args.get("format")
        if fmt is None:
            inner = node.this
            if isinstance(inner, _T("Anonymous")) and inner.name.upper() in ("TO_DATE", "TRY_TO_DATE"):
                return inner  # TO_DATE(TO_DATE(x)): already a date
            return _anon("TO_DATE", inner)
        lit = _fmt_literal(fmt)
        if lit is None:
            raise SnowflakeTranslationError("TO_DATE with a non-literal format")
        return _anon("TRY_TO_DATE", node.this, lit)
    if isinstance(node, _T("StrToTime")):
        lit = _fmt_literal(node.args.get("format"))
        if lit is None:
            raise SnowflakeTranslationError("TO_TIMESTAMP with a non-literal format")
        return _anon("TRY_TO_TIMESTAMP", node.this, lit)
    if isinstance(node, _T("TimeToStr")):
        lit = _fmt_literal(node.args.get("format"))
        if lit is None:
            raise SnowflakeTranslationError("DATE_FORMAT with a non-literal format")
        return _anon("TO_CHAR", node.this, lit)
    if isinstance(node, _T("DateDiff")) and _unit(node) in _SUBDAY:
        # sqlglot casts both sides to DATE for Spark, which zeroes a MINUTE/HOUR difference.
        new = node.copy()
        for key in ("this", "expression"):
            side = new.args.get(key)
            if isinstance(side, _T("TsOrDsToDate")) and side.args.get("format") is None:
                new.set(key, side.this)
            elif isinstance(side, _T("Anonymous")) and side.name.upper() == "TO_DATE" and len(side.expressions) == 1:
                new.set(key, side.expressions[0])  # already rewritten (children go first)
        return new
    if isinstance(node, _T("TimestampTrunc")):
        # Spark's DATE_TRUNC casts its argument to TIMESTAMP; Snowflake's refuses a VARCHAR
        # ("Function DATE_TRUNC does not support VARCHAR argument type"). TO_TIMESTAMP takes a
        # TIMESTAMP, DATE or default-layout string alike, so wrap anything not already typed.
        x = node.this
        typed = (
            isinstance(x, (exp.Cast, exp.TryCast))
            or (
                isinstance(x, _T("Anonymous"))
                and x.name.upper() in ("TO_TIMESTAMP", "TRY_TO_TIMESTAMP", "TO_DATE", "TRY_TO_DATE", "DATEADD")
            )
            or isinstance(
                x, _T("CurrentTimestamp", "CurrentDate", "TsOrDsToDate", "StrToTime", "StrToDate", "TimestampTrunc")
            )
        )
        if x is not None and not typed:
            new = node.copy()
            new.set("this", _anon("TO_TIMESTAMP", x))
            return new
        return node
    if isinstance(node, _T("RegexpLike")):
        return exp.GT(this=_anon("REGEXP_INSTR", node.this, node.expression), expression=exp.Literal.number(0))
    if isinstance(node, _T("ConcatWs")) and len(node.expressions) >= 2:
        sep, *parts = node.expressions
        return _anon("ARRAY_TO_STRING", _anon("ARRAY_CONSTRUCT_COMPACT", *parts), sep)
    if isinstance(node, _T("RegexpSplit", "Split")):
        sep = _string_arg(node.expression)
        if sep is not None and (len(sep) == 1 or not any(c in _REGEX_META for c in sep)):
            return _anon("SPLIT", node.this, exp.Literal.string(sep.replace("\\", "")))
        if sep is not None:
            return _raw(f"SPLIT(REGEXP_REPLACE({_sf(node.this)}, {_sf(node.expression)}, CHR(31)), CHR(31))")
        raise SnowflakeTranslationError("SPLIT with a non-literal pattern")
    if type(node).__name__ in ("FromJson", "JSONToStruct") or (
        isinstance(node, _T("Anonymous")) and node.name.upper() == "FROM_JSON"
    ):
        return _anon("PARSE_JSON", node.this)
    if isinstance(node, _T("TryCast")):
        to = node.args.get("to")
        if to is not None and to.is_type(*exp.DataType.TEXT_TYPES):
            return exp.cast(node.this, to)
        return exp.TryCast(this=exp.cast(node.this, exp.DataType.build("VARCHAR")), to=to)
    return node


#: Spark nodes whose value is an ARRAY (sqlglot class names; COLLECT_SET is ArrayUniqueAgg /
#: SetAgg, COLLECT_LIST is ArrayAgg).
_ARRAY_NODES = (
    "ArrayAgg",
    "ArrayUniqueAgg",
    "SetAgg",
    "ArraySort",
    "SortArray",
    "Array",
    "ArrayDistinct",
    "ArrayConcat",
    "ArrayCompact",
    "ArrayFilter",
    "ArraySlice",
    "ArrayIntersect",
    "ArrayExcept",
    "ArrayUnion",
    "RegexpSplit",
    "Split",
    "Flatten",
)
_ARRAY_FUNCS = {
    "COLLECT_SET",
    "COLLECT_LIST",
    "ARRAY_SORT",
    "SORT_ARRAY",
    "ARRAY_DISTINCT",
    "ARRAY_UNION",
    "ARRAY_INTERSECT",
    "ARRAY_EXCEPT",
    "ARRAY_COMPACT",
    "SPLIT",
    "ARRAY_UNIQUE_AGG",
    "ARRAY_CONSTRUCT",
    "ARRAY_CONSTRUCT_COMPACT",
    "ARRAY_CAT",
}


def _array_aliases(tree: exp.Expression) -> set:
    """Lower-cased names of columns that some SELECT in ``tree`` defines as an array
    (``ARRAY_SORT(COLLECT_SET(sku)) AS sku_set``). By name, not scope: good enough to tell
    ``MAX(s.sku_set)`` takes an array, which Snowflake's MAX refuses."""
    names: set = set()
    for alias in tree.find_all(exp.Alias):
        if _is_array(alias.this, names):
            names.add(alias.alias.lower())
    return names


def _is_array(node: Optional[exp.Expression], names: set) -> bool:
    if node is None:
        return False
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, (exp.Cast, exp.TryCast)):
        to = node.args.get("to")
        return to is not None and to.is_type(exp.DataType.Type.ARRAY)
    if type(node).__name__ in _ARRAY_NODES:
        return True
    if isinstance(node, _T("Anonymous")) and node.name.upper() in _ARRAY_FUNCS:
        return True
    if isinstance(node, exp.Column):
        return node.name.lower() in names
    if isinstance(node, _T("Max", "Min")):
        return _is_array(node.this, names)
    return False


def _array_rewrite(names: set):
    """MAX / MIN of an array and CONCAT_WS over an array, for Snowflake.

    - ``MAX(arr)`` / ``MIN(arr)``: Spark orders arrays element by element; Snowflake's MAX
      refuses an ARRAY ("Function MAX does not support ARRAY argument type", LakeConform
      gold_fact_order_summary 2026-12-10). Written as the first of the group's arrays in that
      order: ``CAST(GET(ARRAY_AGG(arr) WITHIN GROUP (ORDER BY arr DESC), 0) AS ARRAY)``
      (ARRAY_AGG skips NULLs, as MAX does). A windowed MAX is left alone.
    - ``CONCAT_WS(sep, arr, ..)``: Spark joins an array's elements; wrapping it in
      ARRAY_CONSTRUCT_COMPACT made one element of the whole array. Parts are concatenated
      (scalars as one-element arrays), NULLs dropped, then joined."""

    def fn(node: exp.Expression) -> exp.Expression:
        if (
            isinstance(node, _T("Max", "Min"))
            and not isinstance(node.parent, exp.Window)
            and _is_array(node.this, names)
        ):
            x = node.this
            order = exp.Ordered(this=x.copy(), desc=isinstance(node, _T("Max")))
            agg = exp.WithinGroup(this=_anon("ARRAY_AGG", x.copy()), expression=exp.Order(expressions=[order]))
            return exp.cast(_anon("GET", agg, exp.Literal.number(0)), exp.DataType.build("ARRAY"))
        if (
            isinstance(node, _T("ConcatWs"))
            and len(node.expressions) >= 2
            and any(_is_array(p, names) for p in node.expressions[1:])
        ):
            sep, *parts = node.expressions
            arrs = [p if _is_array(p, names) else _anon("ARRAY_CONSTRUCT", p) for p in parts]
            joined = arrs[0]
            for a in arrs[1:]:
                joined = _anon("ARRAY_CAT", joined, a)
            return _anon("ARRAY_TO_STRING", _anon("ARRAY_COMPACT", joined), sep)
        return node

    return fn


def _post_order(tree: exp.Expression, fn) -> exp.Expression:
    """``fn`` applied to every node, children before parents, so a rewrite sees rewritten
    arguments (sqlglot's pre-order ``transform`` skipped the inner call of
    ``TO_DATE(TO_TIMESTAMP(s, 'yyyyMMdd'))``)."""
    for node in reversed(list(tree.walk(bfs=False))):
        new = fn(node)
        if new is not node:
            if node is tree:
                tree = new
            else:
                node.replace(new)
    return tree


def _upper_quoted(node: exp.Expression) -> exp.Expression:
    if isinstance(node, _T("Identifier")) and node.args.get("quoted") and _PLAIN_NAME.match(node.name):
        return exp.Identifier(this=node.name.upper(), quoted=True)
    return node


def _flatten_source(arr: exp.Expression, alias: str) -> tuple:
    """(FLATTEN input SQL, the value as SQL) for an exploded array ``arr`` in view ``alias``."""
    if isinstance(arr, _T("GenerateSeries")):
        step = arr.args.get("step")
        start, end = arr.args.get("start"), arr.args.get("end")
        if isinstance(step, _T("Interval")) and _unit(step) in _DATE_STEPS:
            n = _sf(step.this).strip("'")
            unit = _unit(step)
            # Spark: every date from start to end inclusive, n units apart.
            return (
                f"ARRAY_GENERATE_RANGE(0, DATEDIFF({unit}, {_sf(start)}, {_sf(end)}) + 1, {n})",
                f"DATEADD({unit}, {alias}.VALUE, {_sf(start)})",
            )
        if step is None or not isinstance(step, _T("Interval")):
            stop = f"{_sf(end)} + 1"
            return (
                f"ARRAY_GENERATE_RANGE({_sf(start)}, {stop}{', ' + _sf(step) if step else ''})",
                f"{alias}.VALUE",
            )
        raise SnowflakeTranslationError("SEQUENCE with a sub-day interval")
    return _sf(arr), f"{alias}.VALUE"


def _lateral_to_flatten(select: exp.Select) -> None:
    """``LATERAL VIEW [OUTER] [POS]EXPLODE(arr) t AS [i,] v`` -> ``, LATERAL FLATTEN(..) t``."""
    laterals = select.args.get("laterals") or []
    if not laterals:
        return
    for lat in list(laterals):
        fn = lat.this
        alias = lat.args.get("alias")
        if not isinstance(fn, _T("Explode", "Posexplode")) or alias is None:
            raise SnowflakeTranslationError("unsupported LATERAL VIEW")
        view = alias.name
        cols = [c.name for c in alias.columns]
        pos = isinstance(fn, _T("Posexplode"))
        if (pos and len(cols) != 2) or (not pos and len(cols) != 1):
            raise SnowflakeTranslationError("LATERAL VIEW needs its column names")
        value_col, index_col = cols[-1], (cols[0] if pos else None)
        source, value_sql = _flatten_source(fn.this, view)
        outer = ", OUTER => TRUE" if lat.args.get("outer") else ""
        join = _raw(f"SELECT 1 FROM __x, LATERAL FLATTEN(INPUT => {source}{outer}) AS {view}").args["joins"][0]
        select.append("joins", join)
        value_node = _raw(value_sql)

        def _refs(node: exp.Expression) -> exp.Expression:
            if not isinstance(node, _T("Column")):
                return node
            table, name = node.table, node.name
            if name == value_col and table in ("", view):
                return value_node.copy()
            if index_col and name == index_col and table in ("", view):
                return _raw(f"{view}.INDEX")
            if table == value_col and not node.args.get("db"):
                # v.field: a struct field of the exploded value -> a VARIANT path.
                return _raw(f"{view}.VALUE:{name}")
            if table == value_col and node.args.get("db") and node.args["db"].name == view:
                # t.v.field: the same struct field, qualified with the view's name.
                return _raw(f"{view}.VALUE:{name}")
            return node

        for i, proj in enumerate(select.expressions):
            new = proj.transform(_refs)
            if isinstance(proj, _T("Column")) and _sf(new) != _sf(proj):
                new = exp.alias_(new, proj.name)  # keep the output column's name
            select.expressions[i] = new
        for key in ("where", "group", "having", "order", "qualify"):
            part = select.args.get(key)
            if part is not None:
                select.set(key, part.transform(_refs))
    select.set("laterals", None)


def _projection_explode(select: exp.Select) -> exp.Expression:
    """``SELECT a, EXPLODE(arr) AS x FROM ...`` -> the select wrapped, flattened."""
    found = [(i, p) for i, p in enumerate(select.expressions) if isinstance(p.unalias(), _T("Explode", "Posexplode"))]
    if not found:
        return select
    if len(found) > 1 or isinstance(found[0][1].unalias(), _T("Posexplode")):
        raise SnowflakeTranslationError("more than one EXPLODE in a select list")
    idx, proj = found[0]
    name = proj.alias_or_name if isinstance(proj, _T("Alias")) else "col"
    arr = proj.unalias().this
    inner = select.copy()
    for i, p in enumerate(inner.expressions):
        if i != idx and not isinstance(p, _T("Alias", "Column", "Star")):
            inner.expressions[i] = exp.alias_(p, f"_c{i}")  # an unnamed expression needs a name outside
    others = [p.alias_or_name for i, p in enumerate(inner.expressions) if i != idx]
    if isinstance(arr, _T("GenerateSeries")):
        # The bounds may be aggregates: computed in the inner select, the range built outside.
        bounds = [exp.alias_(arr.args["start"], _SEQ_START), exp.alias_(arr.args["end"], _SEQ_END)]
        inner.set("expressions", inner.expressions[:idx] + bounds + inner.expressions[idx + 1 :])
        series = arr.copy()
        series.set("start", exp.column(_SEQ_START, "__t"))
        series.set("end", exp.column(_SEQ_END, "__t"))
        source, value = _flatten_source(series, "__f")
    else:
        inner.expressions[idx] = exp.alias_(arr, _ARR)
        source, value = f"__t.{_ARR}", "__f.VALUE"
    outer_cols = [f"__t.{c}" for c in others[:idx]] + [f"{value} AS {name}"] + [f"__t.{c}" for c in others[idx:]]
    return _raw(f"SELECT {', '.join(outer_cols)} FROM ({_sf(inner)}) AS __t, LATERAL FLATTEN(INPUT => {source}) AS __f")


def _no_series_left(node: exp.Expression) -> exp.Expression:
    """A SEQUENCE not under EXPLODE: integers -> ARRAY_GENERATE_RANGE (end exclusive there)."""
    if isinstance(node, _T("GenerateSeries")) and not isinstance(node.parent, _T("Explode", "Posexplode")):
        step = node.args.get("step")
        if isinstance(step, _T("Interval")):
            raise SnowflakeTranslationError("SEQUENCE of dates outside EXPLODE")
        stop = exp.Add(this=node.args["end"], expression=exp.Literal.number(1))
        return _anon("ARRAY_GENERATE_RANGE", node.args["start"], stop, *([step] if step else []))
    return node


def spark_leftovers(sql: str) -> List[str]:
    """The Spark-only constructs still present in ``sql`` (string literals included for the
    Java date pattern check; empty when none)."""
    found = [name for name, pat in _LEFTOVERS.items() if pat.search(sql or "")]
    for m in re.finditer(r"\bDATEDIFF\s*\(\s*'?(\w+)'?\s*,", sql or "", re.I):
        if m.group(1).upper().rstrip("S") not in _SUBDAY | _DATE_STEPS | {"NANOSECOND", "D", "DD", "MM", "YY", "YYYY"}:
            found.append("two-argument DATEDIFF")
            break
    try:
        text = sql if re.match(r"\s*(SELECT|WITH)\b", sql or "", re.I) else f"SELECT {sql}"
        tree = sqlglot.parse_one(text, read="snowflake")
        tree.find_all(exp.DateDiff)  # parse check only
    except Exception:  # noqa: BLE001 - not parseable is reported by the caller
        pass
    return found


def _why_not(reason: str, sql: str) -> None:
    from loguru import logger

    logger.warning(
        f"SQL not translated for Snowflake (sqlglot {sqlglot.__version__}): {reason[:300]} | "
        f"{' '.join(sql.split())[:160]}"
    )


def translate(sql: str, *, fragment: bool = False, upper_quoted: bool = True) -> str:
    """``sql`` (Spark dialect) as Snowflake SQL; raises ``SnowflakeTranslationError`` (or a
    sqlglot error) when it cannot. ``to_snowflake`` is the non-raising form."""
    if not sql or not sql.strip():
        return sql
    text = f"SELECT ({sql}) AS {_FRAGMENT_ALIAS}" if fragment else sql
    trees = sqlglot.parse(text, read="spark")
    if len(trees) != 1 or trees[0] is None or isinstance(trees[0], _T("Command")):
        raise SnowflakeTranslationError("not a single SQL statement")
    tree = _post_order(trees[0], _array_rewrite(_array_aliases(trees[0])))
    tree = _post_order(tree, _rewrite_node)
    tree = _post_order(tree, _no_series_left)
    for select in list(tree.find_all(exp.Select)):
        _lateral_to_flatten(select)
    tree = tree.transform(lambda n: _projection_explode(n) if isinstance(n, _T("Select")) else n)
    if upper_quoted:
        tree = tree.transform(_upper_quoted)
    out = tree.sql(dialect="snowflake")
    if fragment:
        m = re.match(rf"^SELECT \((.*)\) AS {_FRAGMENT_ALIAS}$", out, flags=re.S)
        if not m:
            raise SnowflakeTranslationError("fragment did not round-trip")
        out = m.group(1)
    left = spark_leftovers(out)
    if left:
        raise SnowflakeTranslationError(f"Spark-only constructs remain: {', '.join(left)}")
    return out


def to_snowflake(sql: str, *, fragment: bool = False, upper_quoted: bool = True) -> Optional[str]:
    """``sql`` (Spark dialect) as Snowflake SQL, or None if it does not parse as Spark or holds a
    construct this module cannot translate (the reason is logged).

    ``fragment``: a boolean or scalar expression (a rule, a filter, a derived column), not a
    statement. ``upper_quoted``: backtick-quoted plain names become UPPER-case quoted names."""
    try:
        return translate(sql, fragment=fragment, upper_quoted=upper_quoted)
    except Exception as exc:  # noqa: BLE001 - the caller keeps the SQL as written
        _why_not(f"{type(exc).__name__}: {exc}", sql)
        return None
