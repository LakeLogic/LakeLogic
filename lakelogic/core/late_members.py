"""Late-arriving dimension members on gold tables (facts and dimensions).

A gold table looks a dimension's surrogate key up in its own transformation SQL and falls back
to the unknown key when the member has not arrived yet::

    COALESCE(d1.accounts_sk, '-1') AS account_sk  ...  LEFT JOIN gold_dim_accounts d1 ON ...

When the member arrives later, nothing repairs those rows. This module reads the SQL to find
the keys that can be orphaned and the table's own key passed through from its source, then finds
the rows still on the unknown key. The repair re-runs the table's transformation for just those
rows (a targeted reprocess on the table's key) and merges them: rows whose member has arrived get
their real key, the rest are rewritten unchanged. The join logic stays in one place, the SQL.

Settings (``materialization.late_members``, OLC ``LateMembers``): unset means on with 30 days;
``auto_days: all`` repairs every match; ``false`` turns it off. Gold only.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

DEFAULT_AUTO_DAYS = 30


def layer_of(contract: Any) -> Optional[str]:
    meta = getattr(contract, "metadata", None) or {}
    info = getattr(contract, "info", None)
    layer = (
        (meta.get("data_layer") if isinstance(meta, dict) else None)
        or (getattr(info, "target_layer", None) if info else None)
        or (getattr(info, "data_layer", None) if info else None)
    )
    if layer:
        return str(layer).lower()
    ds = str(getattr(contract, "dataset", "") or "").lower()
    return "gold" if ds.startswith("gold") else None


def settings(contract: Any) -> Optional[Any]:
    """``auto_days`` (an int or ``"all"``) when the repair applies to this table, else None."""
    mat = getattr(contract, "materialization", None)
    raw = getattr(mat, "late_members", None) if mat is not None else None
    if raw is None and isinstance(getattr(mat, "model_extra", None), dict):
        raw = mat.model_extra.get("late_members")
    if raw is False:
        return None
    layer = layer_of(contract)
    if layer != "gold":
        if raw not in (None, True):
            logger.warning(f"late_members applies to gold tables only; ignored on {layer or 'this table'}.")
        return None
    if raw in (None, True):
        return DEFAULT_AUTO_DAYS
    days = raw.get("auto_days") if isinstance(raw, dict) else getattr(raw, "auto_days", None)
    return DEFAULT_AUTO_DAYS if days is None else days


def _sqls(contract: Any) -> List[str]:
    out = []
    for t in getattr(contract, "transformations", None) or []:
        sql = t.get("sql") if isinstance(t, dict) else getattr(t, "sql", None)
        if sql and "select" in str(sql).lower():
            out.append(str(sql))
    return out


def orphan_keys(contract: Any) -> Tuple[List[Dict[str, Any]], Dict[str, str]]:
    """From the transformation SQL: the keys that fall back to an unknown value
    (``[{"column", "unknown", "dimension"}]``) and the table's primary key columns passed straight
    through from its source (``{output: source column}``). Anything the SQL does not state
    plainly is left out, never guessed."""
    import sqlglot
    from sqlglot import exp

    keys: List[Dict[str, Any]] = []
    passthrough: Dict[str, str] = {}
    pk = {str(k) for k in (getattr(contract, "primary_key", None) or [])}
    for sql in _sqls(contract):
        try:
            tree = sqlglot.parse_one(sql, read="duckdb")
        except Exception as exc:  # noqa: BLE001 - SQL Core cannot read is skipped, said once
            logger.info(f"late_members: transformation SQL not read ({exc})")
            continue
        select = tree if isinstance(tree, exp.Select) else tree.find(exp.Select)
        if select is None:
            continue
        aliases: Dict[str, str] = {}
        from_ = select.args.get("from") or select.args.get("from_")
        base = from_.this if from_ is not None else None
        base_alias = base.alias_or_name if isinstance(base, exp.Table) else None
        for j in select.args.get("joins") or []:
            if isinstance(j.this, exp.Table):
                aliases[j.this.alias_or_name] = j.this.name
        for proj in select.expressions:
            out = proj.alias_or_name
            inner = proj.this if isinstance(proj, exp.Alias) else proj
            if isinstance(inner, exp.Coalesce):
                first = inner.this
                rest = inner.expressions
                if (
                    isinstance(first, exp.Column)
                    and first.table in aliases
                    and len(rest) == 1
                    and isinstance(rest[0], exp.Literal)
                ):
                    keys.append({"column": out, "unknown": rest[0].this, "dimension": aliases[first.table]})
            elif isinstance(inner, exp.Column) and out in pk and (not inner.table or inner.table == base_alias):
                passthrough[out] = inner.name
    return keys, passthrough


def _spark_frame(contract: Any, spark: Any) -> Any:
    """The target as a Spark DataFrame (Delta or Parquet, path or catalogue), or None."""
    from lakelogic.core.materialization import _resolve_target

    path, fmt = _resolve_target(contract)
    if path is None:
        return None
    target = str(path)
    try:
        if target.startswith("table:"):
            return spark.table(target[len("table:") :])
        return spark.read.format(fmt or "delta").load(target)
    except Exception:  # noqa: BLE001 - nothing written yet
        return None


def row_count(contract: Any, spark: Any = None) -> Optional[int]:
    """Rows in the target, counted where it lives; None when it cannot be read."""
    if spark is not None:
        sdf = _spark_frame(contract, spark)
        return int(sdf.count()) if sdf is not None else None
    df = _read_target(contract)
    return df.height if df is not None else None


def _read_target(
    contract: Any,
    spark: Any = None,
    *,
    unknown: Optional[List[Dict[str, Any]]] = None,
    in_keys: Optional[Tuple[str, List[str]]] = None,
) -> Any:
    """The table as written, as a Polars frame; None when it cannot be read. On Spark the table is
    read through Spark (OneLake and cloud stores need its credentials) and only the rows asked for
    are brought back: those on an ``unknown`` key, or those whose ``in_keys`` column is listed."""
    import os

    import polars as pl

    from lakelogic.core.materialization import _resolve_target

    if spark is not None:
        from pyspark.sql import functions as F

        sdf = _spark_frame(contract, spark)
        if sdf is None:
            return None
        if unknown:
            cond = None
            for k in unknown:
                if k["column"] in sdf.columns:
                    c = F.col(k["column"]).cast("string") == str(k["unknown"])
                    cond = c if cond is None else (cond | c)
            if cond is None:
                return None
            sdf = sdf.filter(cond)
        if in_keys:
            sdf = sdf.filter(F.col(in_keys[0]).cast("string").isin([str(v) for v in in_keys[1]]))
        return pl.from_pandas(sdf.toPandas())

    path, fmt = _resolve_target(contract)
    if path is None:
        return None
    target = str(path)
    if target.startswith("table:"):
        if fmt == "iceberg":
            from lakelogic.core.materialization import _iceberg_catalog

            cat, ident, _ = _iceberg_catalog(target[len("table:") :], contract)
            try:
                return pl.from_arrow(cat.load_table(ident).scan().to_arrow())
            except Exception:  # noqa: BLE001 - nothing written yet
                return None
        return None  # a catalogue Delta table is read on Spark
    if not os.path.exists(target) and "://" not in target:
        return None
    if fmt == "delta":
        from lakelogic.core.delta_compat import read_delta

        return read_delta(target)
    if fmt == "parquet":
        return pl.read_parquet(os.path.join(target, "**", "*.parquet") if os.path.isdir(target) else target)
    if fmt == "csv":
        return pl.read_csv(target)
    return None


def stuck_rows(
    contract: Any,
    *,
    date_col: Optional[str],
    auto_days: Any,
    today: Optional[date] = None,
    frame: Any = None,
    spark: Any = None,
) -> Optional[Dict[str, Any]]:
    """The rows still on an unknown key: their keys split into ``auto`` (repaired now) and
    ``older`` (proposed for approval), with counts per key column. None when the table cannot
    be read or has no orphan-capable key and pass-through key."""
    import polars as pl

    keys, passthrough = orphan_keys(contract)
    pk = [k for k in (getattr(contract, "primary_key", None) or [])]
    if not keys or len(pk) != 1 or pk[0] not in passthrough:
        return None
    df = frame if frame is not None else _read_target(contract, spark, unknown=keys if spark is not None else None)
    if df is None or df.height == 0:
        return None
    hit = None
    per_key: Dict[str, int] = {}
    for k in keys:
        if k["column"] not in df.columns:
            continue
        cond = pl.col(k["column"]).cast(pl.Utf8) == str(k["unknown"])
        per_key[k["column"]] = int(df.filter(cond).height)
        hit = cond if hit is None else (hit | cond)
    if hit is None:
        return None
    stuck = df.filter(hit)
    out: Dict[str, Any] = {
        "key": pk[0],
        "source_key": passthrough[pk[0]],
        "per_key": per_key,
        "auto": [],
        "older": [],
        "from": None,
    }
    if stuck.height == 0:
        return out
    if auto_days == "all" or not date_col or date_col not in stuck.columns:
        if auto_days != "all" and (not date_col or date_col not in stuck.columns):
            logger.info("late_members: no date column on the table, so every stuck row is repaired now.")
        auto = stuck
        older = stuck.head(0)
    else:
        cutoff = str((today or date.today()) - timedelta(days=int(auto_days)))
        day = pl.col(date_col).cast(pl.Utf8).str.slice(0, 10)
        auto = stuck.filter(day >= cutoff)
        older = stuck.filter(day < cutoff)
    if date_col and date_col in older.columns and older.height:
        out["older_from"] = str(older[date_col].cast(pl.Utf8).str.slice(0, 10).min())
    out["auto"] = [str(v) for v in auto[pk[0]].to_list()]
    out["older"] = [str(v) for v in older[pk[0]].to_list()]
    if date_col and date_col in auto.columns and auto.height:
        out["from"] = str(auto[date_col].cast(pl.Utf8).str.slice(0, 10).min())
    return out


def _norm(path: Any) -> str:
    p = str(path or "").replace("\\", "/").lower().rstrip("/")
    for marker in ("/**", "/*"):
        i = p.find(marker)
        if i >= 0:
            p = p[:i]
    return p


def reads_from(contract: Any) -> List[str]:
    """Where this table reads: its source path and its link paths, normalised."""
    out = []
    src = getattr(contract, "source", None)
    if src is not None and getattr(src, "path", None):
        out.append(_norm(src.path))
    for link in getattr(contract, "links", None) or []:
        if getattr(link, "path", None):
            out.append(_norm(link.path))
    return [p for p in out if p]


def target_of(contract: Any) -> Optional[str]:
    from lakelogic.core.materialization import _resolve_target

    try:
        path, _ = _resolve_target(contract)
    except Exception:  # noqa: BLE001
        return None
    return _norm(path) if path is not None else None


def source_domains(contract: Any, own: Optional[str], log_name: Optional[str]) -> List[str]:
    """The other domains this table reads from, where each domain keeps its own run log. A run log
    named after its domain shows where the domain sits in a name (``lakehouse_finance.lakelogic.log``),
    so the same place in each source (``lakehouse_claims.gold.fact``) is that source's domain. Empty
    when one log serves every domain: it already holds their repairs."""
    import re

    def parts(name: Any) -> List[str]:
        text = _norm(name).replace("`", "").replace('"', "").removeprefix("table:")
        return re.split(r"[/.]" if "/" not in text else "/", text)

    if not own or not log_name:
        return []
    own, log, out = own.lower(), parts(log_name), []
    spots = [i for i, p in enumerate(log) if re.search(rf"(?<![a-z0-9]){re.escape(own)}(?![a-z0-9])", p)]
    if not spots:
        return []
    at = spots[-1]
    hit = list(re.finditer(rf"(?<![a-z0-9]){re.escape(own)}(?![a-z0-9])", log[at]))[-1]
    before, after = log[at][: hit.start()], log[at][hit.end() :]
    for read in reads_from(contract):
        p = parts(read)
        if len(p) <= at or p[:at] != log[:at] or not p[at].startswith(before) or not p[at].endswith(after):
            continue
        other = p[at][len(before) : len(p[at]) - len(after)]
        if other and other != own and other not in out:
            out.append(other)
    return out


def upstream_repair(contract: Any, rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """A late-member repair upstream of this table that it has not carried on yet:
    ``{"id", "from", "to"}``, read from the shared run log. An upstream table's repair, or its own
    carrying on of one, is recorded with ``reprocess_target``; this table follows once."""
    import json as _json

    mine = target_of(contract)
    reads = reads_from(contract)
    if not reads:
        return None
    seen: Dict[str, Dict[str, Any]] = {}
    done: set = set()
    for row in rows or []:
        if str(row.get("status") or "").lower() not in ("success", "succeeded"):
            continue
        raw = row.get("report_json")
        try:
            rep = _json.loads(raw) if isinstance(raw, str) else dict(raw or {})
        except Exception:  # noqa: BLE001
            continue
        inc = rep.get("incremental_metadata") or {}
        rid = str(inc.get("reprocess_request_id") or "")
        if not rid.startswith("late-"):
            continue
        tgt = _norm(inc.get("reprocess_target"))
        if mine and tgt == mine:
            done.add(rid)
        elif any(r == tgt or r.startswith(tgt + "/") for r in reads if tgt):
            if inc.get("reprocess_from"):
                seen[rid] = {
                    "id": rid,
                    "from": str(inc["reprocess_from"])[:10],
                    "to": str(inc.get("reprocess_to") or inc["reprocess_from"])[:10],
                }
    for rid in sorted(seen):
        if rid not in done:
            return seen[rid]
    return None


_GRAINS = ("day", "week", "month", "quarter", "year")


def period_of(contract: Any) -> Optional[str]:
    """The period a table adds up by, read from its transformation SQL: the finest grain of a
    date truncation (``DATE_TRUNC('month', d)``, ``MONTH(d)``, ``YEAR(d)``...) in a GROUP BY.
    None for a table that does not group by a period. Such a table cannot be restated for a few
    days or a few records: the whole period must be recomputed."""
    import sqlglot
    from sqlglot import exp

    best: Optional[str] = None
    for sql in _sqls(contract):
        try:
            tree = sqlglot.parse_one(sql, read="duckdb")
        except Exception:  # noqa: BLE001
            continue
        for group in tree.find_all(exp.Group):
            parts = []
            select = group.parent if isinstance(group.parent, exp.Select) else None
            for g in group.expressions:
                if isinstance(g, exp.Literal) and g.is_int and select is not None:
                    i = int(g.this) - 1
                    if 0 <= i < len(select.expressions):
                        g = select.expressions[i]
                parts.append(g)
            for node in (n for part in parts for n in part.walk()):
                grain = None
                if isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
                    unit = node.args.get("unit")
                    grain = str(getattr(unit, "name", None) or unit or "").strip("'\"").lower()
                elif isinstance(node, exp.Year):
                    grain = "year"
                elif isinstance(node, exp.Quarter):
                    grain = "quarter"
                elif isinstance(node, exp.Month):
                    grain = "month"
                elif isinstance(node, exp.Week):
                    grain = "week"
                if grain in _GRAINS and (best is None or _GRAINS.index(grain) < _GRAINS.index(best)):
                    best = grain
    return best


def widen(start: Optional[str], end: Optional[str], grain: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """Stretch a ``YYYY-MM-DD`` window out to whole periods of ``grain``."""
    import calendar
    import datetime as _dt

    if not grain or grain == "day":
        return start, end

    def first(d: _dt.date) -> _dt.date:
        if grain == "week":
            return d - _dt.timedelta(days=d.weekday())
        if grain == "month":
            return d.replace(day=1)
        if grain == "quarter":
            return d.replace(month=3 * ((d.month - 1) // 3) + 1, day=1)
        return d.replace(month=1, day=1)

    def last(d: _dt.date) -> _dt.date:
        if grain == "week":
            return first(d) + _dt.timedelta(days=6)
        if grain == "month":
            return d.replace(day=calendar.monthrange(d.year, d.month)[1])
        if grain == "quarter":
            m = 3 * ((d.month - 1) // 3) + 3
            return d.replace(month=m, day=calendar.monthrange(d.year, m)[1])
        return d.replace(month=12, day=31)

    s = first(_dt.date.fromisoformat(str(start)[:10])).isoformat() if start else None
    e = last(_dt.date.fromisoformat(str(end)[:10])).isoformat() if end else None
    return s, e


def period_column(contract: Any) -> Optional[str]:
    """The output column holding the period a table adds up by (the alias of its date
    truncation), or None. Used to delete whole periods before they are recomputed."""
    import sqlglot
    from sqlglot import exp

    grain = period_of(contract)
    if not grain:
        return None
    kinds = (exp.DateTrunc, exp.TimestampTrunc, exp.Year, exp.Quarter, exp.Month, exp.Week)
    for sql in _sqls(contract):
        try:
            tree = sqlglot.parse_one(sql, read="duckdb")
        except Exception:  # noqa: BLE001
            continue
        for select in tree.find_all(exp.Select):
            for e in select.expressions:
                if e.alias_or_name and any(isinstance(n, kinds) for n in e.walk()):
                    found = [n for n in e.walk() if isinstance(n, kinds)]
                    n = found[0]
                    g = (
                        str(getattr(n.args.get("unit"), "name", "") or "").strip("'\"").lower()
                        if isinstance(n, (exp.DateTrunc, exp.TimestampTrunc))
                        else type(n).__name__.lower()
                    )
                    if g == grain and isinstance(n, (exp.DateTrunc, exp.TimestampTrunc)):
                        return e.alias_or_name
    return None
