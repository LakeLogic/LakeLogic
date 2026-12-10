"""Contract SQL (written in Spark's dialect) translated for DuckDB (the polars and duckdb engines).

sqlglot's ``spark`` -> ``duckdb`` transpile is the base. Fixed here:

- ``UNIX_TIMESTAMP(x)``: sqlglot writes ``EPOCH(STRPTIME(x, '%Y-%m-%d %H:%M:%S'))``, which DuckDB
  refuses when ``x`` is a TIMESTAMP (binder error ``strptime(TIMESTAMP, STRING_LITERAL)``; LakeFreight
  gold_fact_stop / gold_fact_parcel_scan in the Studio rehearsal, 2026-12-10). One argument (or the
  default pattern) -> ``CAST(FLOOR(EPOCH(CAST(x AS TIMESTAMPTZ))) AS BIGINT)``: the cast takes a
  TIMESTAMP, a DATE or a string alike and, like Spark, reads a zone-less value in the session's
  time zone; Spark returns whole seconds. ``UNIX_TIMESTAMP()`` -> the same of CURRENT_TIMESTAMP.
  ``UNIX_TIMESTAMP(s, fmt)`` keeps sqlglot's ``STRPTIME``: a pattern means a string.
"""

from __future__ import annotations

from typing import Optional

import sqlglot
from sqlglot import exp

_DEFAULT_FMT = "%Y-%m-%d %H:%M:%S"


def _epoch_seconds(value: exp.Expression) -> exp.Expression:
    return sqlglot.parse_one(f"CAST(FLOOR(EPOCH(CAST({value.sql('duckdb')} AS TIMESTAMPTZ))) AS BIGINT)", read="duckdb")


def _rewrite(node: exp.Expression) -> exp.Expression:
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
    """``sql`` read as Spark SQL and written as DuckDB SQL, or None when sqlglot cannot."""
    try:
        trees = sqlglot.parse(sql, read="spark")
        if len(trees) != 1 or trees[0] is None:
            return None
        return trees[0].transform(_rewrite).sql(dialect="duckdb")
    except Exception:  # noqa: BLE001 - no translation is the same as before
        return None
