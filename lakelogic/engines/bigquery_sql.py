"""Contract SQL (written in Spark's dialect) translated for BigQuery.

Contracts share one SQL string across engines and that string is Spark SQL. BigQuery refuses
much of it: SHA2, RLIKE, UNIX_TIMESTAMP, DATEDIFF(MINUTE, ...), LATERAL VIEW EXPLODE,
FROM_JSON, YEAR(), ... (an audit of 46 delivered projects on 2026-12-09 found 619 statements
that would fail). sqlglot translates most of them; the cases it gets wrong or leaves alone are
rewritten here on its parse tree before BigQuery SQL is generated:

- ``SHA2(x, 256|512)`` -> ``TO_HEX(SHA256|SHA512(x))`` (Spark returns hex, BigQuery bytes).
- ``UNIX_TIMESTAMP([x[, fmt]])`` -> ``UNIX_SECONDS(...)``.
- ``REGEXP_EXTRACT(s, p, n)`` -> group ``n`` kept as the only capturing group.
- ``TRUNC(d, 'MM')`` / ``DATE_TRUNC('week', d)`` -> BigQuery units (a Spark week starts Monday).
- ``COLLECT_SET`` -> ``ARRAY_AGG(DISTINCT .. IGNORE NULLS)``; ``SORT_ARRAY``/``ARRAY_SORT``.
- ``MONTHS_BETWEEN``, ``ADD_MONTHS``, ``YEAR()``/``MONTH()``/``DAY()``/``HOUR()``...
- ``TO_UTC_TIMESTAMP(t, tz)`` -> ``TIMESTAMP(CAST(t AS DATETIME), tz)``.
- ``DATEDIFF(MINUTE, a, b)`` (sub-day units) -> ``TIMESTAMP_DIFF``.
- ``FROM_JSON(j, 'array<...>')`` -> ``JSON_VALUE_ARRAY`` / an array of structs from JSON.
- ``SEQUENCE(a, b, INTERVAL 1 DAY)`` -> ``GENERATE_DATE_ARRAY``.
- ``SPLIT(s, p)``: Spark splits on a regex, BigQuery on a literal.
- ``LATERAL VIEW [OUTER] [POS]EXPLODE(..) t AS [i,] v`` -> ``[LEFT] JOIN UNNEST(..) AS v [WITH OFFSET AS i]``.
- ``SELECT EXPLODE(arr) AS x ...`` -> the query wrapped and joined to ``UNNEST``.

``to_bigquery`` returns None when the SQL does not parse as Spark; callers then keep their
older string rewrites.
"""

from __future__ import annotations

import re
from typing import Optional

import sqlglot
from sqlglot import exp

_SUBDAY = {"MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR"}
_TRUNC_UNITS = {
    "YEAR": "YEAR",
    "YYYY": "YEAR",
    "YY": "YEAR",
    "QUARTER": "QUARTER",
    "MONTH": "MONTH",
    "MON": "MONTH",
    "MM": "MONTH",
    "WEEK": "ISOWEEK",
    "DAY": "DAY",
    "DD": "DAY",
    "HOUR": "HOUR",
    "MINUTE": "MINUTE",
    "SECOND": "SECOND",
}
_EXTRACT_PARTS = {
    "Year": "YEAR",
    "Quarter": "QUARTER",
    "Month": "MONTH",
    "Day": "DAY",
    "DayOfMonth": "DAY",
    "Hour": "HOUR",
    "Minute": "MINUTE",
    "Second": "SECOND",
    "WeekOfYear": "ISOWEEK",
    "DayOfYear": "DAYOFYEAR",
    "DayOfWeek": "DAYOFWEEK",
}
_REGEX_META = set(".^$*+?()[]{}|\\")
_FRAGMENT_ALIAS = "__lakelogic_expr"
_ARR = "__lakelogic_arr"
_HYPHENATED_TABLE = re.compile(r"(?<![`\w.'-])([A-Za-z0-9_-]*-[A-Za-z0-9_-]*\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+)(?![`\w'])")


def _T(*names: str) -> tuple:
    """The sqlglot node classes named, skipping any this sqlglot version lacks (30.39 has no
    ``SortArray``; one missing name failed EVERY statement live, 2026-12-09)."""
    return tuple(getattr(exp, n) for n in names if isinstance(getattr(exp, n, None), type))


def _raw(sql: str) -> exp.Expression:
    """A BigQuery expression, parsed in BigQuery's dialect."""
    return sqlglot.parse_one(sql, read="bigquery")


def _bq(node: exp.Expression) -> str:
    return node.sql(dialect="bigquery")


def _anon(name: str, *args: exp.Expression) -> exp.Anonymous:
    return exp.Anonymous(this=name, expressions=list(args))


def _unit(node: exp.Expression) -> str:
    unit = node.args.get("unit")
    if unit is None:
        return ""
    return (unit.name if hasattr(unit, "name") and unit.name else unit.sql()).strip("'\"").upper()


def _string_arg(node: Optional[exp.Expression]) -> Optional[str]:
    if isinstance(node, _T("Literal")) and node.is_string:
        return node.this
    return None


def _one_capturing_group(pattern: str, keep: int) -> str:
    """``pattern`` with every capturing group made non-capturing except group ``keep`` (1-based).
    ``keep == 0`` (the whole match) wraps the pattern in one group."""
    out, i, n, in_class = [], 0, 0, False
    while i < len(pattern):
        ch = pattern[i]
        if ch == "\\":
            out.append(pattern[i : i + 2])
            i += 2
            continue
        if in_class:
            in_class = ch != "]"
        elif ch == "[":
            in_class = True
        elif ch == "(" and not pattern.startswith("(?", i):
            n += 1
            if n != keep:
                out.append("(?:")
                i += 1
                continue
        out.append(ch)
        i += 1
    body = "".join(out)
    return f"({body})" if keep == 0 else body


def _json_array(json_col: exp.Expression, schema: str) -> Optional[exp.Expression]:
    """``FROM_JSON(j, schema)`` for an array schema, as a BigQuery array."""
    try:
        dt = exp.DataType.build(schema, dialect="spark")
    except Exception:  # noqa: BLE001
        return None
    if not dt.is_type(exp.DataType.Type.ARRAY) or not dt.expressions:
        return None
    item = dt.expressions[0]
    j = _bq(json_col)
    if item.is_type(exp.DataType.Type.STRUCT):
        fields = []
        for f in item.expressions:
            kind = f.args.get("kind")
            name = f.name
            value = f"JSON_VALUE(__e, '$.{name}')"
            if kind is not None and not kind.is_type(exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT):
                if kind.is_type(exp.DataType.Type.ARRAY, exp.DataType.Type.STRUCT):
                    value = f"JSON_QUERY(__e, '$.{name}')"
                else:
                    value = f"SAFE_CAST({value} AS {kind.sql('bigquery')})"
            fields.append(f"{value} AS `{name}`")
        return _raw(f"ARRAY(SELECT AS STRUCT {', '.join(fields)} FROM UNNEST(JSON_QUERY_ARRAY({j})) AS __e)")
    if item.is_type(exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT):
        return _raw(f"JSON_VALUE_ARRAY({j})")
    return _raw(f"ARRAY(SELECT SAFE_CAST(__e AS {item.sql('bigquery')}) FROM UNNEST(JSON_VALUE_ARRAY({j})) AS __e)")


def _array_expr(node: exp.Expression) -> exp.Expression:
    """An array argument (of EXPLODE, SIZE, ...) made BigQuery-ready."""
    return node.transform(_rewrite_node)


def _rewrite_node(node: exp.Expression) -> exp.Expression:  # noqa: C901 - one dispatch table
    """One Spark node rewritten for BigQuery, or returned unchanged."""
    if isinstance(node, _T("DataType")) and node.this == exp.DataType.Type.TIMESTAMP:
        # Spark's TIMESTAMP is an instant: BigQuery's TIMESTAMP (sqlglot would write DATETIME,
        # which then fails beside every real TIMESTAMP column).
        return exp.DataType.build("TIMESTAMPTZ")
    if isinstance(node, _T("Cast", "TryCast")) and isinstance(node.to, _T("DataType")) and node.to.expressions:
        # BigQuery refuses a sized type in CAST ("Parameterized types are not allowed in CAST
        # expressions", LakeWell gold 2026-12-11). DECIMAL(14, 2) casts to NUMERIC; precision is
        # the column's, not the cast's. Round where a scale was given so the value still matches.
        to = node.to
        scale = to.expressions[1] if len(to.expressions) > 1 else None
        bare = exp.DataType(this=to.this, nested=to.args.get("nested"))
        cast = node.copy()
        cast.set("to", bare)
        if scale is not None and to.this in (exp.DataType.Type.DECIMAL, exp.DataType.Type.BIGDECIMAL):
            return _anon("ROUND", cast, scale.this if isinstance(scale, _T("DataTypeParam")) else scale)
        return cast
    if isinstance(node, _T("ConcatWs")) and len(node.expressions) >= 2:
        # Both skip NULLs; BigQuery has no CONCAT_WS.
        sep, *parts = node.expressions
        return _raw(f"ARRAY_TO_STRING([{', '.join(_bq(x.transform(_rewrite_node)) for x in parts)}], {_bq(sep)})")
    if isinstance(node, _T("SHA2")):
        bits = node.args.get("length")
        b = bits.name if bits is not None else "256"
        if b in ("0", "256", "512"):
            return _anon("TO_HEX", _anon("SHA512" if b == "512" else "SHA256", node.this))
        return node
    if isinstance(node, _T("StrToUnix")):
        x = node.this
        fmt = node.args.get("format")
        if x is None or isinstance(x, _T("CurrentTimestamp")):
            return _raw("UNIX_SECONDS(CURRENT_TIMESTAMP())")
        fmt_s = _string_arg(fmt) or ""
        if not fmt_s or fmt_s.startswith("%Y-%mstrict-%dstrict %H"):
            return _anon("UNIX_SECONDS", exp.cast(x, exp.DataType.build("TIMESTAMPTZ")))
        return _anon("UNIX_SECONDS", exp.StrToTime(this=x, format=fmt))
    if isinstance(node, _T("RegexpExtract")):
        group = node.args.get("group")
        pat = _string_arg(node.expression)
        if group is not None and pat is not None and group.is_int:
            keep = int(group.name)
            new = node.copy()
            new.set("group", None)
            new.set("expression", exp.Literal.string(_one_capturing_group(pat, keep)))
            return new
        return node
    if isinstance(node, _T("DateTrunc", "TimestampTrunc")):
        unit = _TRUNC_UNITS.get(_unit(node))
        if unit:
            fn = "TIMESTAMP_TRUNC" if isinstance(node, _T("TimestampTrunc")) else "DATE_TRUNC"
            # Spark's DATE_TRUNC casts its argument to TIMESTAMP; BigQuery's TIMESTAMP_TRUNC has no
            # STRING signature (LakeConform silver_alpha_reading, live 2026-12-10). The cast is a
            # no-op on a TIMESTAMP and widens a DATE.
            arg = f"CAST({_bq(node.this)} AS TIMESTAMP)" if fn == "TIMESTAMP_TRUNC" else f"DATE({_bq(node.this)})"
            return _raw(f"{fn}({arg}, {unit})")
        return node
    if isinstance(node, _T("Radians", "Degrees")):
        # BigQuery has neither RADIANS nor DEGREES (LakeConform gold_fact_trip, live 2026-12-11).
        x = _bq(node.this.transform(_rewrite_node))
        return _raw(f"(({x}) * ACOS(-1) / 180)" if isinstance(node, _T("Radians")) else f"(({x}) * 180 / ACOS(-1))")
    if isinstance(node, _T("ArrayUniqueAgg")):
        return _raw(f"ARRAY_AGG(DISTINCT {_bq(node.this)} IGNORE NULLS)")
    if isinstance(node, _T("SortArray", "ArraySort")):
        asc = node.args.get("asc")
        desc = " DESC" if isinstance(asc, _T("Boolean")) and not asc.this else ""
        inner = node.this
        if isinstance(inner, _T("ArrayDistinct")) and isinstance(inner.this, _T("ArrayAgg")):
            inner = inner.this  # ARRAY_DISTINCT(COLLECT_LIST(x)) is COLLECT_SET(x)
        if isinstance(inner, _T("ArrayUniqueAgg", "ArrayAgg")):
            # A sorted aggregate (ARRAY_SORT(COLLECT_SET(x))) sorts inside the aggregate: BigQuery
            # rejects an aggregate under UNNEST ("Aggregate function ARRAY_AGG not allowed in
            # UNNEST", LakeConform gold_fact_order_summary, live 2026-12-11).
            x = _bq(inner.this.transform(_rewrite_node))
            distinct = "" if isinstance(inner, _T("ArrayAgg")) and inner is node.this else "DISTINCT "
            return _raw(f"ARRAY_AGG({distinct}{x} IGNORE NULLS ORDER BY {x}{desc})")
        return _raw(f"ARRAY(SELECT __e FROM UNNEST({_bq(_array_expr(node.this))}) AS __e ORDER BY __e{desc})")
    if isinstance(node, _T("MonthsBetween")):
        a, b = f"DATE({_bq(node.this)})", f"DATE({_bq(node.expression)})"
        # Spark: whole months when the days match or both are month ends; else + day gap / 31.
        return _raw(
            f"(DATE_DIFF({a}, {b}, MONTH) + IF(EXTRACT(DAY FROM {a}) = EXTRACT(DAY FROM {b}) "
            f"OR ({a} = LAST_DAY({a}) AND {b} = LAST_DAY({b})), 0, "
            f"(EXTRACT(DAY FROM {a}) - EXTRACT(DAY FROM {b})) / 31.0))"
        )
    if isinstance(node, _T("AddMonths")):
        return _raw(f"DATE_ADD(DATE({_bq(node.this)}), INTERVAL {_bq(node.expression)} MONTH)")
    part = _EXTRACT_PARTS.get(type(node).__name__)
    if part and isinstance(node, _T("Func")) and len([a for a in node.args.values() if a is not None]) == 1:
        return _raw(f"EXTRACT({part} FROM {_bq(node.this)})")
    if isinstance(node, _T("FromTimeZone")):
        zone = node.args.get("zone")
        if zone is not None:
            return _raw(f"TIMESTAMP(CAST({_bq(node.this)} AS DATETIME), {_bq(zone)})")
        return node
    if isinstance(node, _T("DateDiff")) and _unit(node) in _SUBDAY:

        def _plain(side: exp.Expression) -> str:
            return _bq(side.this if isinstance(side, _T("Cast", "TsOrDsToDate")) else side)

        return _raw(
            f"TIMESTAMP_DIFF(CAST({_plain(node.this)} AS TIMESTAMP), "
            f"CAST({_plain(node.expression)} AS TIMESTAMP), {_unit(node)})"
        )
    if type(node).__name__ in ("FromJson", "JSONToStruct") or (
        isinstance(node, _T("Anonymous")) and node.name.upper() == "FROM_JSON"
    ):
        args = (
            [node.this, *node.expressions]
            if isinstance(node, _T("Anonymous"))
            else [node.this, node.args.get("expression") or node.args.get("schema")]
        )
        args = [a for a in args if a is not None]
        if len(args) >= 2 and _string_arg(args[1]):
            arr = _json_array(args[0], _string_arg(args[1]))
            if arr is not None:
                return arr
        return node
    if isinstance(node, _T("GenerateSeries")):
        step = node.args.get("step")
        start, end = node.args.get("start"), node.args.get("end")
        if isinstance(step, _T("Interval")) and _unit(step) in ("DAY", "WEEK", "MONTH", "QUARTER", "YEAR"):
            return _raw(
                f"GENERATE_DATE_ARRAY(DATE({_bq(start)}), DATE({_bq(end)}), "
                f"INTERVAL {_bq(step.this).strip(chr(39))} {_unit(step)})"
            )
        if isinstance(step, _T("Interval")):
            return _raw(
                f"GENERATE_TIMESTAMP_ARRAY(CAST({_bq(start)} AS TIMESTAMP), "
                f"CAST({_bq(end)} AS TIMESTAMP), INTERVAL {_bq(step.this).strip(chr(39))} {_unit(step)})"
            )
        return _raw(f"GENERATE_ARRAY({_bq(start)}, {_bq(end)}{', ' + _bq(step) if step else ''})")
    if isinstance(node, _T("RegexpSplit", "Split")):
        sep = _string_arg(node.expression)
        if sep is not None and (len(sep) == 1 or not any(c in _REGEX_META for c in sep)):
            return _anon("SPLIT", node.this, exp.Literal.string(sep.replace("\\", "")))
        if sep is not None:
            return _raw(f"SPLIT(REGEXP_REPLACE({_bq(node.this)}, {_bq(node.expression)}, '\\x1f'), '\\x1f')")
        return node
    return node


def _lateral_to_unnest(select: exp.Select) -> None:
    """``LATERAL VIEW [OUTER] [POS]EXPLODE(arr) t AS [i,] v`` -> a join to ``UNNEST``; columns
    qualified with the view alias ``t`` lose that qualifier."""
    laterals = select.args.get("laterals") or []
    if not laterals:
        return
    for lat in list(laterals):
        fn = lat.this
        alias = lat.args.get("alias")
        if not isinstance(fn, _T("Explode", "Posexplode")) or alias is None:
            raise ValueError("unsupported LATERAL VIEW")
        view = alias.name
        cols = [c.name for c in alias.columns]
        pos = isinstance(fn, _T("Posexplode"))
        if (pos and len(cols) != 2) or (not pos and len(cols) != 1):
            raise ValueError("LATERAL VIEW needs its column names")
        value = cols[-1]
        arr = _bq(_array_expr(fn.this))
        offset = f" WITH OFFSET AS `{cols[0]}`" if pos else ""
        join_sql = (
            f"LEFT JOIN UNNEST({arr}) AS `{value}`{offset} ON TRUE"
            if lat.args.get("outer")
            else f"CROSS JOIN UNNEST({arr}) AS `{value}`{offset}"
        )
        join = sqlglot.parse_one(f"SELECT 1 FROM __x {join_sql}", read="bigquery").args["joins"][0]
        select.append("joins", join)
        for col in select.find_all(exp.Column):
            if col.table == view:
                col.set("table", None)
            elif col.args.get("db") is not None and col.args["db"].name == view:
                col.set("db", None)  # t.v.field -> v.field: the struct field of the unnested value
    select.set("laterals", None)


def _projection_explode(select: exp.Select) -> exp.Expression:
    """``SELECT a, EXPLODE(arr) AS x FROM ...`` -> the select wrapped, joined to UNNEST."""
    found = [(i, p) for i, p in enumerate(select.expressions) if isinstance(p.unalias(), _T("Explode", "Posexplode"))]
    if not found:
        return select
    if len(found) > 1 or isinstance(found[0][1].unalias(), _T("Posexplode")):
        raise ValueError("more than one EXPLODE in a select list")
    idx, proj = found[0]
    name = proj.alias_or_name if isinstance(proj, _T("Alias")) else "col"
    inner = select.copy()
    inner.expressions[idx] = exp.alias_(_array_expr(proj.unalias().this), _ARR)
    others = [p.alias_or_name for i, p in enumerate(select.expressions) if i != idx]
    outer_cols = [f"__t.`{c}`" for c in others[:idx]] + [f"`{name}`"] + [f"__t.`{c}`" for c in others[idx:]]
    return _raw(f"SELECT {', '.join(outer_cols)} FROM ({_bq(inner)}) AS __t CROSS JOIN UNNEST(__t.{_ARR}) AS `{name}`")


def _why_not(exc: Exception, sql: str) -> None:
    """Say why a statement was not translated: a silent fallback hid a live failure (2026-12-09)."""
    from loguru import logger

    logger.warning(
        f"SQL not translated for BigQuery (sqlglot {sqlglot.__version__}): "
        f"{type(exc).__name__}: {str(exc)[:300]} | {' '.join(sql.split())[:160]}"
    )


def to_bigquery(sql: str, *, fragment: bool = False) -> Optional[str]:
    """``sql`` (Spark dialect) as BigQuery SQL, or None if it does not parse as Spark.

    ``fragment``: a boolean or scalar expression (a rule, a filter, a derived column), not a
    statement."""
    if not sql or not sql.strip():
        return sql
    # A project-qualified name (`lakelogic-gcp-dev.sales.silver_x`, put there by the engine) does
    # not parse unquoted: the `-` reads as minus. Backticks are valid in both dialects.
    sql = _HYPHENATED_TABLE.sub(lambda m: f"`{m.group(1)}`", sql)
    text = f"SELECT ({sql}) AS {_FRAGMENT_ALIAS}" if fragment else sql
    try:
        trees = sqlglot.parse(text, read="spark")
    except Exception as exc:  # noqa: BLE001 - not Spark: the caller keeps its own rewrites
        _why_not(exc, sql)
        return None
    if len(trees) != 1 or trees[0] is None or isinstance(trees[0], _T("Command")):
        return None
    tree = trees[0]
    try:
        for select in list(tree.find_all(exp.Select)):
            _lateral_to_unnest(select)
        tree = tree.transform(_rewrite_node)
        tree = tree.transform(lambda n: _projection_explode(n) if isinstance(n, _T("Select")) else n)
        out = tree.sql(dialect="bigquery")
    except Exception as exc:  # noqa: BLE001
        _why_not(exc, sql)
        return None
    if fragment:
        m = re.match(rf"^SELECT \((.*)\) AS {_FRAGMENT_ALIAS}$", out, flags=re.S)
        return m.group(1) if m else None
    return out
