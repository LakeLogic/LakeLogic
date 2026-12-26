"""
lakelogic.core.incremental
--------------------------
Resolves the time boundary for incremental layer-to-layer processing.

Given a source layer (e.g. Bronze) that may have accumulated multiple days of
partitions, this module answers: **which partitions have NOT yet been processed
into the target layer (Silver / Gold)?**

Five strategies â€” all produce the same ``Boundary(from_dt, to_dt)`` output:

  1. ``max_target`` *(default)* â€” query MAX(watermark_field) from the target
                         Delta table.  Processes everything newer than that
                         high-water mark.  Self-healing: if silver is manually
                         modified, the next run re-reads based on the timestamp
                         boundary, not a version pointer.

  2. ``pipeline_log``  â€” query a pipeline audit log table for the last
                         successful run.  More reliable than watermark when the
                         target table can be partially overwritten.

  3. ``manifest``      â€” read a JSON manifest file listing already-processed
                         partition values.  Lightweight, no Spark required.

  4. ``date_range``    â€” explicit from/to dates or a human-readable lookback
                         string (e.g. ``"7 days"``, ``"3 hours"``).
                         Useful for ad-hoc backfills and Databricks Widgets.

  5. ``delta_version`` â€” use Delta transaction log versions to identify new
                         commits.  Fastest for large tables: reads only the
                         specific Parquet files added/changed between versions.
                         State is stored in target table TBLPROPERTIES
                         (``lakelogic.last_source_version``).

Default strategy
~~~~~~~~~~~~~~~~
When ``watermark_strategy`` is not specified in the contract source block,
``max_target`` is used.  When ``watermark_field`` is also omitted,
the processor defaults to ``_lakelogic_processed_at`` (stamped by lineage).

Choosing a strategy
~~~~~~~~~~~~~~~~~~~
==============  ===================  ==========================================
Strategy        Best for             Notes
==============  ===================  ==========================================
max_target      Most batch pipelines Self-healing; safe with external edits
pipeline_log    Partial overwrites   Needs a log table; most reliable
manifest        No-Spark pipelines   Lightweight JSON; good for Polars/Pandas
date_range      Backfills & widgets  Explicit control; not automated
delta_version   Large streaming      Fastest; Spark-only; gap-free capture
==============  ===================  ==========================================

Usage
-----
::

    from lakelogic.core.incremental import IncrementalBoundary

    # Strategy 1 â€” watermark on target table (DEFAULT)
    boundary = IncrementalBoundary.from_max_target(
        target_path="abfss://silver@.../listings",
        watermark_field="_lakelogic_processed_at",
    )

    # Strategy 2 â€” pipeline log
    boundary = IncrementalBoundary.from_pipeline_log(
        log_table="pipeline_runs",
        pipeline_name="bronze_to_silver_zoopla_listings",
    )

    # Strategy 3 â€” manifest file
    boundary = IncrementalBoundary.from_manifest(
        manifest_path="abfss://meta@.../manifests/bronze_to_silver.json",
        partition_field="_snapshot_date",
    )

    # Strategy 4a â€” explicit date range
    boundary = IncrementalBoundary.from_date_range(
        from_date="2024-03-01",
        to_date="2024-03-31",
    )

    # Strategy 4b â€” lookback string
    boundary = IncrementalBoundary.from_lookback("7 days")
    boundary = IncrementalBoundary.from_lookback("3 hours")
    boundary = IncrementalBoundary.from_lookback("1 month")

    # Strategy 5 â€” Delta table version tracking
    boundary = IncrementalBoundary.from_delta_version(
        source_path="table:catalog.bronze.sessions",
        target_path="table:catalog.silver.sessions",
    )
    # First run:  reads all versions from 0
    # Next runs:  reads only versions > last stored version
    # State:      stored in target TBLPROPERTIES('lakelogic.last_source_version')
    # Safeguards: detects source rollback (from_v > to_v) and auto-resets

    # Use the boundary to filter source data
    bronze_df = (
        spark.read.format("delta").load(BRONZE_ROOT)
             .filter(boundary.spark_filter("_lakelogic_processed_at"))
    )
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Union
import logging

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Watermark values, compared in the column's own type
# ---------------------------------------------------------------------------
# As text, "10" comes before "9" and "09:30:00.000000" after "09:30:00": rows were lost and loaded
# twice (2026-12-25). A value from the run log is a number: seconds since 1970 for a time.


def _utc(value: datetime) -> datetime:
    """A time without a zone is UTC, never the zone of the machine."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _parse_time(value: Any) -> Optional[datetime]:
    try:
        return _utc(datetime.fromisoformat(str(value).strip().replace("Z", "+00:00")))
    except ValueError:
        return None


def _kind(dtype: str) -> str:
    """``instant`` | ``local`` | ``date`` | ``number`` | ``text`` for a Spark or Polars type name."""
    t = dtype.lower()
    if t.startswith("timestamp_ntz") or (t.startswith("datetime") and "time_zone=none" in t):
        return "local"
    if t.startswith(("timestamp", "datetime")):
        return "instant"
    if t == "date":
        return "date"
    if t.startswith(("int", "uint", "bigint", "long", "smallint", "tinyint", "float", "double", "decimal")):
        return "number"
    return "text"


def _as_kind(value: Any, kind: str) -> Any:
    """``value`` in the terms of a column of ``kind``; None when it says nothing about one."""
    if value is None:
        return None
    if kind == "number":
        if isinstance(value, (date, datetime)):
            return None
        if isinstance(value, str):
            from decimal import Decimal, InvalidOperation

            try:
                value = Decimal(value)
            except InvalidOperation:
                return None
        return int(value) if value == int(value) else value
    if kind == "text" and isinstance(value, str):
        return value
    if isinstance(value, datetime):
        when = _utc(value)
    elif isinstance(value, date):
        when = datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    elif isinstance(value, str):
        when = _parse_time(value)
    else:
        when = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=round(float(value) * 1_000_000))
    if when is None or kind in ("instant", "text"):
        return when
    return when.date() if kind == "date" else when.replace(tzinfo=None)


def _sql_text(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _sql_value(value: Any, kind: str) -> str:
    if isinstance(value, datetime):
        micros = (_utc(value) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
        # An instant as a number, so neither the session's zone nor this machine's can shift it.
        return f"TIMESTAMP_MICROS({micros})" if kind == "instant" else f"TIMESTAMP_NTZ '{value.isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    return _sql_text(value) if isinstance(value, str) else str(value)


#: The day a row belongs to, worked out from ``watermark_date_parts``; never written.
DATE_PARTS_COLUMN = "_lakelogic_parts_day"


def date_parts_of(source_config: Any) -> Optional[List[str]]:
    """``[year, month, day]`` columns from ``source.watermark_date_parts`` (day may be left out)."""
    parts = getattr(source_config, "watermark_date_parts", None)
    if not parts:
        return None
    return [parts[k] for k in ("year", "month", "day") if parts.get(k)] if isinstance(parts, dict) else list(parts)


def parts_day_sql(parts: List[str]) -> str:
    day = f"CAST(`{parts[2]}` AS INT)" if len(parts) > 2 else "1"
    return f"make_date(CAST(`{parts[0]}` AS INT), CAST(`{parts[1]}` AS INT), {day})"


def parts_day_polars(parts: List[str]) -> Any:
    import polars as pl

    ints = [pl.col(c).cast(pl.Int32) for c in parts[:3]]
    return pl.date(ints[0], ints[1], ints[2] if len(ints) > 2 else 1).alias(DATE_PARTS_COLUMN)


def spark_newest(df: Any, field: str) -> Any:
    """The largest value of a Spark column, exactly: a timestamp as UTC, whatever the zones."""
    from pyspark.sql import functions as F

    if dict(df.dtypes)[field] == "timestamp":
        micros = df.select(F.expr(f"unix_micros(max(`{field}`))")).collect()[0][0]
        return None if micros is None else datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)
    return df.agg(F.max(field)).collect()[0][0]


def as_log_number(value: Any) -> Optional[float]:
    """A watermark as the run log keeps it (``max_source_mtime``); text that is no time: None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (date, str)):
        value = _as_kind(value, "instant")
        return None if value is None else value.timestamp()
    return float(value)


# ---------------------------------------------------------------------------
# Boundary dataclass â€” unified output of all strategies
# ---------------------------------------------------------------------------


@dataclass
class Boundary:
    """
    Resolved incremental processing window.

    Attributes
    ----------
    from_dt : datetime
        Inclusive start of the window (UTC).
    to_dt : datetime
        Inclusive end of the window (UTC).
    strategy : str
        Name of the strategy that resolved this boundary.
    partition_filters : dict
        Static (non-temporal) partition values to AND into every filter.
        Example: ``{"country": "GB", "region": "south"}``
    metadata : dict
        Strategy-specific metadata (watermark value found, manifest entries, etc.)
    """

    from_dt: datetime
    to_dt: datetime
    strategy: str
    partition_filters: Dict[str, Any] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)
    #: The newest watermark value already loaded, exactly as stored. New rows are strictly past it:
    #: see :meth:`new_rows_sql`. ``from_dt`` is a rounded, readable copy.
    after: Any = None

    # ------------------------------------------------------------------
    # What is new: one rule for every engine
    # ------------------------------------------------------------------

    @property
    def is_window(self) -> bool:
        """The contract or the caller names the window (``lookback``, ``date_range``)."""
        return self.strategy in ("lookback", "date_range")

    def _latest(self) -> datetime:
        """The newest time a row may carry. A row dated years ahead would become the watermark and
        hide every later row, so it waits. 14 hours covers local times ahead of UTC."""
        return self.to_dt if self.is_window else _utc(self.to_dt) + timedelta(hours=14)

    def new_rows_sql(self, field: str, kind: str) -> str:
        """Spark SQL for the rows not loaded yet. ``kind``: the source column's Spark type."""
        col, k = f"`{field}`", _kind(kind)
        parts = [f"{c} = {_sql_text(v) if isinstance(v, str) else v}" for c, v in self.partition_filters.items()]
        after = _as_kind(self.after, k)
        if k == "text" and not isinstance(after, str):
            col, k = f"CAST({col} AS TIMESTAMP)", "instant"
        if self.is_window or (after is None and not self.metadata.get("first_load")):
            parts.append(f"{col} >= {_sql_value(_as_kind(self.from_dt, k), k)}")
        elif after is not None:
            parts.append(f"{col} > {_sql_value(after, k)}")
        if k in ("instant", "local", "date"):
            upper = f"{col} <= {_sql_value(_as_kind(self._latest(), k), k)}"
            parts.append(upper if self.is_window or after is not None else f"({col} IS NULL OR {upper})")
        return " AND ".join(parts) or "TRUE"

    def new_rows_polars(self, df: Any, field: str) -> Any:
        """``df`` (Polars) without the rows already loaded. The same rule as :meth:`new_rows_sql`."""
        import polars as pl

        for c, v in self.partition_filters.items():
            df = df.filter(pl.col(c) == v)
        dtype = df.schema[field]
        k = _kind(str(dtype))
        col, after = pl.col(field), _as_kind(self.after, k)
        if k == "text" and not isinstance(after, str):
            col = pl.col(field).map_elements(_parse_time, return_dtype=pl.Datetime("us", "UTC"))
            k = "instant"
            after = _as_kind(self.after, k)
        if self.is_window or (after is None and not self.metadata.get("first_load")):
            df = df.filter(col >= _as_kind(self.from_dt, k))
        elif after is not None:
            df = df.filter(col > after)
        if k in ("instant", "local", "date"):
            upper = col <= _as_kind(self._latest(), k)
            df = df.filter(upper if self.is_window or after is not None else upper | col.is_null())
        return df

    # Convenience properties
    @property
    def from_date(self) -> date:
        return self.from_dt.date()

    @property
    def to_date(self) -> date:
        return self.to_dt.date()

    @property
    def from_iso(self) -> str:
        return self.from_dt.isoformat()

    @property
    def to_iso(self) -> str:
        return self.to_dt.isoformat()

    # ------------------------------------------------------------------
    # Spark filter helpers
    # ------------------------------------------------------------------

    def spark_filter(
        self,
        field: Optional[str] = None,
        *,
        date_parts: Optional[Union[List[str], Dict[str, str]]] = None,
    ) -> str:
        """
        Return a Spark SQL filter string covering the resolved time window.

        Supports three field layouts â€” pick the one that matches your table:

        **Single date/timestamp column** (most common)::

            # Table has: _snapshot_date DATE
            df.filter(boundary.spark_filter("_snapshot_date"))
            # â†’ "_snapshot_date >= '2024-03-01' AND _snapshot_date <= '2024-03-31'"

        **Split date-part columns as a list** (year, month, day)::

            # Table has: year INT, month INT, day INT
            df.filter(boundary.spark_filter(date_parts=["year", "month", "day"]))
            # â†’ "MAKE_DATE(year, month, day) >= '2024-03-01'
            #    AND MAKE_DATE(year, month, day) <= '2024-03-31'"

        **Split date-part columns as a dict** (custom column names)::

            # Table has: partition_year INT, partition_month INT, partition_day INT
            df.filter(boundary.spark_filter(date_parts={
                "year": "partition_year",
                "month": "partition_month",
                "day": "partition_day",
            }))

        **Mixed: static + temporal partitions**::

            # source.partition_filters: {country: GB}
            boundary = IncrementalBoundary.from_lookback(
                "7 days",
                partition_filters={"country": "GB"},
            )
            df.filter(boundary.spark_filter("_snapshot_date"))
            # â†’ "country = 'GB' AND _snapshot_date >= '2024-...' AND ..."

        Parameters
        ----------
        field : str, optional
            Single date/timestamp column name.
        date_parts : list of str or dict, optional
            Split date columns.  List â†’ ``[year_col, month_col, day_col]``.
            Dict â†’ ``{"year": col, "month": col, "day": col}``.
        """
        parts: List[str] = []

        # â”€â”€ Static partition filters (non-temporal) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        for col, val in self.partition_filters.items():
            if isinstance(val, str):
                parts.append(f"{col} = '{val}'")
            else:
                parts.append(f"{col} = {val}")

        # â”€â”€ Temporal filter â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        if field is not None:
            parts.append(f"{field} >= '{self.from_iso}'")
            parts.append(f"{field} <= '{self.to_iso}'")

        elif date_parts is not None:
            # Normalise to dict
            if isinstance(date_parts, list):
                if len(date_parts) == 3:
                    dp = {
                        "year": date_parts[0],
                        "month": date_parts[1],
                        "day": date_parts[2],
                    }
                elif len(date_parts) == 2:
                    dp = {"year": date_parts[0], "month": date_parts[1]}
                else:
                    raise ValueError(
                        f"date_parts list must have 2 or 3 elements [year, month, day], "
                        f"got {len(date_parts)}: {date_parts}"
                    )
            else:
                dp = date_parts

            if "day" in dp:
                make_date = f"MAKE_DATE({dp['year']}, {dp['month']}, {dp['day']})"
                parts.append(f"{make_date} >= '{self.from_date}'")
                parts.append(f"{make_date} <= '{self.to_date}'")
            elif "month" in dp:
                # Year+month only â€” match whole months in range
                y_col, m_col = dp["year"], dp["month"]
                parts.append(
                    f"({y_col} > {self.from_date.year} OR "
                    f"({y_col} = {self.from_date.year} AND {m_col} >= {self.from_date.month}))"
                )
                parts.append(
                    f"({y_col} < {self.to_date.year} OR "
                    f"({y_col} = {self.to_date.year} AND {m_col} <= {self.to_date.month}))"
                )
            else:
                raise ValueError("date_parts must include at least 'year' and 'month' keys")

        else:
            raise ValueError("Provide either field='col_name' or date_parts=['year','month','day']")

        return " AND ".join(parts)

    # ------------------------------------------------------------------
    # Polars filter helpers
    # ------------------------------------------------------------------

    def polars_filter(
        self,
        field: Optional[str] = None,
        *,
        date_parts: Optional[Union[List[str], Dict[str, str]]] = None,
    ):
        """
        Return a Polars boolean expression covering the resolved time window.

        Mirrors :meth:`spark_filter` but returns a Polars expression rather than
        a SQL string.

        Examples::

            # Single date column
            df.filter(boundary.polars_filter("_snapshot_date"))

            # Split date parts
            df.filter(boundary.polars_filter(date_parts=["year", "month", "day"]))

            # Custom column names
            df.filter(boundary.polars_filter(date_parts={
                "year": "partition_year", "month": "partition_month", "day": "partition_day"
            }))
        """
        import polars as pl

        expr = pl.lit(True)

        # â”€â”€ Static partition filters â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        for col, val in self.partition_filters.items():
            expr = expr & (pl.col(col) == val)

        # â”€â”€ Temporal filter â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        if field is not None:
            # Through text, so a date, a timestamp and an ISO date in a text column all work.
            day = pl.col(field).cast(pl.Utf8).str.slice(0, 10).str.to_date("%Y-%m-%d")
            expr = expr & (day >= self.from_date) & (day <= self.to_date)

        elif date_parts is not None:
            if isinstance(date_parts, list):
                if len(date_parts) == 3:
                    dp = {
                        "year": date_parts[0],
                        "month": date_parts[1],
                        "day": date_parts[2],
                    }
                elif len(date_parts) == 2:
                    dp = {"year": date_parts[0], "month": date_parts[1]}
                else:
                    raise ValueError(f"date_parts list must have 2 or 3 elements, got {len(date_parts)}")
            else:
                dp = date_parts

            if "day" in dp:
                # Reconstruct date: year*10000 + month*100 + day as integer key
                # Polars doesn't have MAKE_DATE directly â€” use date arithmetic
                y, m, d = pl.col(dp["year"]), pl.col(dp["month"]), pl.col(dp["day"])
                # Integer key: YYYYMMDD â€” faithful date ordering without MAKE_DATE
                date_key = y * 10_000 + m * 100 + d
                from_key = self.from_date.year * 10_000 + self.from_date.month * 100 + self.from_date.day
                to_key = self.to_date.year * 10_000 + self.to_date.month * 100 + self.to_date.day
                expr = expr & (date_key >= from_key) & (date_key <= to_key)
            elif "month" in dp:
                y_col, m_col = pl.col(dp["year"]), pl.col(dp["month"])
                ym_key = y_col * 100 + m_col
                from_ym = self.from_date.year * 100 + self.from_date.month
                to_ym = self.to_date.year * 100 + self.to_date.month
                expr = expr & (ym_key >= from_ym) & (ym_key <= to_ym)
            else:
                raise ValueError("date_parts must include at least 'year' and 'month' keys")

        else:
            raise ValueError("Provide either field='col_name' or date_parts=['year','month','day']")

        return expr

    def __repr__(self) -> str:
        pf = f", partition_filters={self.partition_filters}" if self.partition_filters else ""
        return f"Boundary(strategy={self.strategy!r}, from={self.from_date}, to={self.to_date}{pf})"


# ---------------------------------------------------------------------------
# Lookback parser
# ---------------------------------------------------------------------------

_LOOKBACK_UNITS = {
    "second": 1,
    "seconds": 1,
    "sec": 1,
    "secs": 1,
    "minute": 60,
    "minutes": 60,
    "min": 60,
    "mins": 60,
    "h": 3600,
    "hour": 3600,
    "hours": 3600,
    "hr": 3600,
    "hrs": 3600,
    "d": 86400,
    "day": 86400,
    "days": 86400,
    "w": 604800,
    "week": 604800,
    "weeks": 604800,
    # Months and years are approximate
    "month": 86400 * 30,
    "months": 86400 * 30,
    "year": 86400 * 365,
    "years": 86400 * 365,
}


def _parse_lookback(lookback: str) -> timedelta:
    """
    Parse a human-readable lookback string into a ``timedelta``.

    Supported formats::

        "15 minutes"  "3 hours"  "7 days"  "2 weeks"  "1 month"  "1 year"
        "30mins"      "6hrs"     "90"      (bare integer â†’ seconds)

    Parameters
    ----------
    lookback : str
        Human-readable duration string.

    Returns
    -------
    timedelta
    """
    lookback = lookback.strip().lower()

    # Bare integer â†’ seconds
    if lookback.isdigit():
        return timedelta(seconds=int(lookback))

    m = re.match(r"^(\d+(?:\.\d+)?)\s*([a-z]+)$", lookback)
    if not m:
        raise ValueError(
            f"Cannot parse lookback string: {lookback!r}. Expected e.g. '7 days', '3 hours', '30 mins', '1 month'."
        )
    amount = float(m.group(1))
    unit = m.group(2)

    if unit not in _LOOKBACK_UNITS:
        raise ValueError(
            f"Unknown time unit {unit!r} in lookback {lookback!r}. Supported: {sorted(set(_LOOKBACK_UNITS.values()))}."
        )
    return timedelta(seconds=amount * _LOOKBACK_UNITS[unit])


# ---------------------------------------------------------------------------
# IncrementalBoundary â€” factory class for all 4 strategies
# ---------------------------------------------------------------------------


def _resolve_log_table(spark: Any, log_table: Optional[str]) -> str:
    """A configured ``log_table`` is used verbatim. Unset: the standard
    ``lakelogic_pipeline_runs``, unless a legacy table (``pipeline_runs``) already
    exists — existing estates keep reading their history."""
    if log_table:
        return log_table
    from lakelogic.core.metadata_names import legacy_table_names, metadata_table_name, resolve_existing

    return resolve_existing(
        "pipeline_runs",
        [metadata_table_name("pipeline_runs"), *legacy_table_names("pipeline_runs")],
        lambda t: spark.catalog.tableExists(t),
    )


class IncrementalBoundary:
    """
    Factory class that resolves incremental processing windows.

    All ``from_*`` class methods return a :class:`Boundary` object.

    Design decision â€” why a single ``Boundary`` output?
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    Every strategy answers the same question: "process source data where
    ``watermark_field`` is between X and Y".  By normalising to a ``Boundary``
    dataclass, the pipeline code stays the same regardless of strategy:

    ::

        boundary  = IncrementalBoundary.from_max_target(...)   # or any other
        source_df = spark.read.format("delta").load(BRONZE_PATH) \\
                         .filter(boundary.spark_filter("_snapshot_date"))
    """

    # â”€â”€ Strategy 1: Max watermark on the target table â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â

    @classmethod
    def from_max_target(
        cls,
        target_path: str,
        watermark_field: str,
        *,
        to_dt: Optional[datetime] = None,
        default_from: Optional[Union[datetime, str]] = None,
        date_parts: Optional[List[str]] = None,
    ) -> Boundary:
        """
        Strategy: query ``MAX(watermark_field)`` from the target Delta table.

        Processes source data where ``watermark_field > max_value_in_target``.
        If the target table is empty or doesn't exist, uses ``default_from``
        (or 90 days ago as a safe fallback).

        Parameters
        ----------
        target_path : str
            Delta table path (ADLS / local).
        watermark_field : str
            Column name to take MAX of (e.g. ``_snapshot_date``).
        to_dt : datetime, optional
            Upper bound â€” defaults to NOW (UTC).
        default_from : datetime or ISO string, optional
            Fallback lower bound when target is empty. Default: 90 days ago.

        Example
        -------
        ::

            boundary = IncrementalBoundary.from_max_target(
                target_path="abfss://silver@acct.dfs.core.windows.net/zoopla/listings",
                watermark_field="_snapshot_date",
            )
            # If Silver has data up to 2024-03-05 â†’
            # boundary.from_date == date(2024, 3, 6)
            # boundary.to_date   == date.today()
        """
        try:
            from pyspark.sql import SparkSession
            import pyspark.sql.functions as F

            # getActiveSession() is THREAD-LOCAL: the pipeline runs entities on worker
            # threads, where it returns None although the driver has a session - so every
            # watermark lookup failed and silver re-read all of bronze. The builder returns the
            # existing session from any thread.
            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            if spark is None:
                raise RuntimeError("No active Spark session")

            # Check the target exists before reading it: a first run, or a run after
            # reset_layers dropped the table, is expected - not an error worth a JVM trace.
            if not _target_exists(spark, str(target_path)):
                raise _TargetNotReady("no target table yet (first run or reset)")

            if str(target_path).startswith("table:"):
                df = spark.table(target_path[6:])
            else:
                df = spark.read.format("delta").load(target_path)
            columns = getattr(df, "columns", None)
            if date_parts and columns is not None and set(date_parts) <= set(columns):
                df = df.withColumn(DATE_PARTS_COLUMN, F.expr(parts_day_sql(date_parts)))
                watermark_field, columns = DATE_PARTS_COLUMN, df.columns
            if columns is not None and watermark_field not in columns:
                if not df.limit(1).count():
                    raise _TargetNotReady("target table is empty")
                raise _NoWatermarkColumn(f"the target has no column '{watermark_field}'")
            if columns is None:
                max_val = df.agg(F.max(watermark_field)).collect()[0][0]
            else:
                max_val = spark_newest(df, watermark_field)

            if max_val is None:
                raise _TargetNotReady("target table is empty")

            # Convert to datetime
            if isinstance(max_val, datetime):
                from_dt = max_val + timedelta(seconds=1)
            elif isinstance(max_val, date):
                from_dt = datetime(max_val.year, max_val.month, max_val.day) + timedelta(days=1)
            elif isinstance(max_val, str) and _parse_time(max_val) is not None:
                # A string watermark (e.g. `_lakelogic_processed_at` stored as ISO text) that
                # carries a time is a TIMESTAMP: step one second, as for datetime above. Only a
                # bare date steps a day - stepping a day on a timestamp skipped up to 24h of data.
                _txt = str(max_val).strip()
                _parsed = datetime.fromisoformat(_txt.replace("Z", "+00:00"))
                if "T" in _txt or " " in _txt or ":" in _txt:
                    from_dt = _parsed + timedelta(seconds=1)
                else:
                    from_dt = datetime(_parsed.year, _parsed.month, _parsed.day) + timedelta(days=1)

            else:
                from_dt = datetime(1970, 1, 1)
            after = max_val
            meta = {"watermark_value": str(max_val), "target_path": target_path}

        except Exception as exc:
            after = None
            # Target missing / empty â€” use default_from
            if default_from is not None:
                from_dt = datetime.fromisoformat(default_from) if isinstance(default_from, str) else default_from
            else:
                from_dt = datetime.now(timezone.utc) - timedelta(days=90)
            if isinstance(exc, (_TargetNotReady, _NoWatermarkColumn)):
                # Expected (first run / after a reset): one plain line, no stack trace.
                logger.info(f"max_target: {exc} at {target_path!r}; reading from {from_dt.isoformat()}")
            else:
                # Loud, not silent: a wrong target path looked exactly like a first run and
                # turned every incremental read into a 90-day re-read. First line of the
                # error only - the JVM trace buried the message.
                logger.warning(
                    f"max_target: could not read the watermark from {target_path!r} "
                    f"({str(exc).splitlines()[0] if str(exc) else type(exc).__name__}); "
                    f"reading from {from_dt.isoformat()} instead"
                )
            meta = {"fallback_reason": str(exc), "target_path": target_path}
            if isinstance(exc, _TargetNotReady) and default_from is None:
                # Nothing is loaded yet, so the caller reads ALL of the source: by a business date
                # the 90-day window dropped every older row, for good, with no error.
                meta["first_load"] = True
            elif isinstance(exc, _NoWatermarkColumn):
                meta["use_run_log"] = True  # the run log knows how far the source was read

        _to = to_dt or datetime.now(timezone.utc)
        return Boundary(from_dt=from_dt, to_dt=_to, strategy="max_target", metadata=meta, after=after)

    # â”€â”€ Strategy 1b: Delta Table Version (Snapshot) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    @classmethod
    def from_delta_version(
        cls,
        source_path: str,
        target_path: str,
        *,
        to_version: Optional[int] = None,
        default_version: int = 0,
        dataset: Optional[str] = None,
        data_layer: Optional[str] = None,
        domain: Optional[str] = None,
        system: Optional[str] = None,
        log_table: Optional[str] = None,
    ) -> Boundary:
        """
        Strategy: query processing window based on Delta table versions.

        Retrieves the 'lakelogic.last_source_version' from the target Delta
        table's properties.  If not found, starts from `default_version`.

        Parameters
        ----------
        source_path : str
            Source Delta table path.
        target_path : str
            Target Delta table path (where we store the state).
        to_version : int, optional
            Upper bound â€” defaults to the current source version.
        default_version : int, optional
            Fallback version if no state is found. Default: 0.
        """
        try:
            from pyspark.sql import SparkSession

            # getActiveSession() is THREAD-LOCAL: the pipeline runs entities on worker
            # threads, where it returns None although the driver has a session - so every
            # watermark lookup failed and silver re-read all of bronze. The builder returns the
            # existing session from any thread.
            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            if spark is None:
                raise RuntimeError("No active Spark session")

            # 1. Resolve starting version from target properties
            try:
                # We use SHOW TBLPROPERTIES which is standard in Spark/Databricks
                target_name = target_path[6:] if target_path.startswith("table:") else f"delta.`{target_path}`"
                props_df = spark.sql(f"SHOW TBLPROPERTIES {target_name}")
                props = {row["key"]: row["value"] for row in props_df.collect()}
                last_ver_str = props.get("lakelogic.last_source_version")
                last_version = int(last_ver_str) if last_ver_str else None
            except Exception as e:
                logger.debug(f"Failed to read Delta property for target {target_name}: {e}")
                last_version = None

            if last_version is None and dataset is not None:
                logger.debug(f"No target property found for {target_name}. Attempting fallback to {log_table}...")
                try:
                    import pyspark.sql.functions as F

                    filt = (
                        (F.col("dataset") == dataset)
                        & (F.col("stage") != "no_new_data")
                        & (F.col("stage") != "reprocess")
                    )
                    if data_layer:
                        filt = filt & (F.col("data_layer") == data_layer)
                    if domain:
                        filt = filt & (F.col("domain") == domain)
                    if system:
                        filt = filt & (F.col("system") == system)

                    row = (
                        spark.table(log_table := _resolve_log_table(spark, log_table))
                        .filter(filt)
                        .agg(
                            F.max("max_watermark_value").alias("last_watermark"),
                            F.max(
                                F.get_json_object("report_json", "$.incremental_metadata.to_version").cast("int")
                            ).alias("last_json_version"),
                        )
                        .collect()[0]
                    )

                    _wm_val = row["last_watermark"]
                    _json_val = row["last_json_version"]

                    if _wm_val is not None:
                        last_version = int(_wm_val)
                        logger.info(
                            f"Healed missing Delta property from "
                            f"{log_table}.max_watermark_value. Resuming from {last_version}."
                        )
                    elif _json_val is not None:
                        last_version = int(_json_val)
                        logger.info(
                            f"Healed missing Delta property from {log_table}.report_json. Resuming from {last_version}."
                        )
                except Exception as log_exc:
                    logger.debug(f"Fallback to {log_table} failed for {dataset}: {log_exc}")

            if last_version is None:
                logger.warning(
                    f"INCREMENTAL RESET: No Delta version state for [{dataset}]. Full load from v{default_version}."
                )
                logger.warning(
                    f"INCREMENTAL RESET context: domain={domain}, "
                    f"system={system}, data_layer={data_layer}, log_table={log_table}"
                )

            # 2. Resolve target version from source history
            source_name = source_path[6:] if source_path.startswith("table:") else f"delta.`{source_path}`"
            curr_version = spark.sql(f"DESCRIBE HISTORY {source_name} LIMIT 1").collect()[0]["version"]

            to_v = to_version if to_version is not None else curr_version

            skip_sync = False
            if last_version == curr_version:
                logger.info(
                    f"Target version ({last_version}) matches source version ({curr_version}). No sync required."
                )
                from_v = curr_version
                to_v = curr_version
                skip_sync = True
            else:
                from_v = (last_version + 1) if last_version is not None else default_version
                # Handle source rollback / drop-recreate (target claims to be ahead of source)
                if from_v > to_v:
                    logger.warning(
                        f"Target version ({last_version}) > current source version ({curr_version}). "
                        f"Source table may have been dropped or re-created. "
                        f"Resetting to FULL reload from version {default_version}."
                    )
                    from_v = default_version
                    to_v = curr_version

            meta = {
                "from_version": from_v,
                "to_version": to_v,
                "source_path": source_path,
                "target_path": target_path,
                "skip_sync": skip_sync,
            }

            # Map version numbers to dummy datetimes (Boundary requires datetimes)
            # We use the epoch + version-seconds as a stable-ish representation
            return Boundary(
                from_dt=datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=from_v),
                to_dt=datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=to_v),
                strategy="delta_version",
                metadata=meta,
            )

        except Exception as exc:
            # Fallback to full load if Spark/Delta check fails
            logger.warning(f"Delta version resolution failed for {source_path}: {exc}")
            return Boundary(
                from_dt=datetime(1900, 1, 1, tzinfo=timezone.utc),
                to_dt=datetime.now(timezone.utc),
                strategy="delta_version",
                metadata={"error": str(exc), "from_version": 0},
            )

    # â”€â”€ Strategy 2: Pipeline log / audit table â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”

    @classmethod
    def from_pipeline_log(
        cls,
        pipeline_name: str,
        *,
        log_table: Optional[str] = None,
        dataset: Optional[str] = None,
        data_layer: Optional[str] = None,
        domain: Optional[str] = None,
        system: Optional[str] = None,
        to_dt: Optional[datetime] = None,
        default_from: Optional[Union[datetime, str]] = None,
    ) -> Boundary:
        """
        Strategy: query the LakeLogic ``_run_logs`` table for the last
        successful run of a specific contract/dataset.

        When ``dataset`` is provided (recommended), the method queries the
        ``_run_logs`` table written by ``run_log.py`` using the ``dataset``
        column (which holds the actual target table name, e.g.
        ``bronze_google_analytics_events``).  Additional precision filters
        (``data_layer``, ``domain``, ``system``) are applied when available.

        Falls back to the legacy ``pipeline_runs`` table query (using
        ``pipeline_name`` + ``processed_through``) when ``dataset`` is not
        provided, for backward compatibility.

        Parameters
        ----------
        pipeline_name : str
            Registered name of the pipeline â€” used only in legacy fallback.
        log_table : str
            Spark/Databricks table name for the run log (e.g.
            ``"`catalog`.domain._run_logs"``).
        dataset : str, optional
            Target table name stored in the ``dataset`` column of
            ``_run_logs`` (e.g. ``"bronze_google_analytics_events"``).
        data_layer : str, optional
            Layer filter (``bronze``, ``silver``, ``gold``).
        domain : str, optional
            Domain filter (e.g. ``"marketing"``).
        system : str, optional
            System filter (e.g. ``"google_analytics"``).
        to_dt : datetime, optional
            Upper bound â€” defaults to NOW (UTC).
        default_from : datetime or ISO string, optional
            Fallback when no successful run exists.

        Example
        -------
        ::

            boundary = IncrementalBoundary.from_pipeline_log(
                pipeline_name="bronze_google_analytics_events",
                log_table="`lakelogic-lakehouse-dev-001`.marketing._run_logs",
                dataset="bronze_google_analytics_events",
                data_layer="bronze",
                domain="marketing",
                system="google_analytics",
            )
        """
        try:
            from pyspark.sql import SparkSession
            import pyspark.sql.functions as F

            # getActiveSession() is THREAD-LOCAL: the pipeline runs entities on worker
            # threads, where it returns None although the driver has a session - so every
            # watermark lookup failed and silver re-read all of bronze. The builder returns the
            # existing session from any thread.
            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            if spark is None:
                raise RuntimeError("No active Spark session")

            if dataset:
                # â”€â”€ Modern path: query _run_logs by dataset column â”€â”€â”€â”€â”€â”€â”€â”€
                log_df = spark.table(log_table := _resolve_log_table(spark, log_table))
                filt = (
                    (F.col("dataset") == dataset) & (F.col("stage") != "no_new_data") & (F.col("stage") != "reprocess")
                )
                if "status" in (getattr(log_df, "columns", None) or []):
                    # A failed run wrote nothing: starting after it lost its rows.
                    filt = filt & (F.coalesce(F.col("status"), F.lit("")) != "failed")
                if data_layer:
                    filt = filt & (F.col("data_layer") == data_layer)
                if domain:
                    filt = filt & (F.col("domain") == domain)
                if system:
                    filt = filt & (F.col("system") == system)

                row = (
                    log_df.filter(filt)
                    .agg(
                        F.max("max_source_mtime").alias("last_source_mtime"),
                        F.max("max_watermark_value").alias("last_watermark"),
                        F.max("timestamp").alias("last_success"),
                    )
                    .collect()[0]
                )

                # Priority: max_source_mtime (epoch of upstream table's last processed row)
                #         â†’ max_watermark_value (explicit watermark from prior run)
                #         â†’ timestamp (fallback to run timestamp)
                _src_mtime = row["last_source_mtime"]
                if _src_mtime is not None:
                    # max_source_mtime is stored as epoch seconds (float/int)
                    last_success = datetime.fromtimestamp(float(_src_mtime), tz=timezone.utc)
                    logger.info(f"Pipeline log boundary from max_source_mtime: {last_success.isoformat()}")
                else:
                    last_success_str = row["last_watermark"] or row["last_success"]
                    if last_success_str is None:
                        raise ValueError(
                            f"No successful run found in {log_table} for dataset={dataset!r} data_layer={data_layer!r}"
                        )

                    # timestamp is stored as ISO string in _run_logs
                    if isinstance(last_success_str, str):
                        last_success = datetime.fromisoformat(last_success_str.replace("Z", "+00:00"))
                    elif isinstance(last_success_str, datetime):
                        last_success = last_success_str
                    else:
                        last_success = datetime.fromisoformat(str(last_success_str))

                from_dt = last_success + timedelta(seconds=1)
                after = float(_src_mtime) if _src_mtime is not None else last_success
                meta = {
                    "last_success": str(last_success),
                    "source": "max_source_mtime" if _src_mtime is not None else "max_watermark_value",
                    "dataset": dataset,
                    "data_layer": data_layer or "",
                    "domain": domain or "",
                    "system": system or "",
                    "log_table": log_table,
                }
            else:
                # â”€â”€ Legacy path: query pipeline_runs by pipeline_name â”€â”€â”€â”€â”€
                row = (
                    spark.table(log_table := _resolve_log_table(spark, log_table))
                    .filter((F.col("pipeline_name") == pipeline_name) & (F.col("status") == "success"))
                    .agg(F.max("processed_through").alias("last_success"))
                    .collect()[0]
                )
                last_success = row["last_success"]
                if last_success is None:
                    raise ValueError(f"No successful run found for {pipeline_name!r}")

                from_dt = (
                    last_success + timedelta(seconds=1)
                    if isinstance(last_success, datetime)
                    else datetime(last_success.year, last_success.month, last_success.day) + timedelta(days=1)
                )
                after = last_success
                meta = {
                    "last_success": str(last_success),
                    "pipeline_name": pipeline_name,
                }

        except Exception as exc:
            after = None
            if default_from is not None:
                from_dt = datetime.fromisoformat(default_from) if isinstance(default_from, str) else default_from
            else:
                from_dt = datetime.now(timezone.utc) - timedelta(days=90)
            meta = {"fallback_reason": str(exc), "pipeline_name": pipeline_name}
            if default_from is None:
                meta["first_load"] = True  # no run recorded yet: all of the source, not a guessed window

        _to = to_dt or datetime.now(timezone.utc)
        return Boundary(from_dt=from_dt, to_dt=_to, strategy="pipeline_log", metadata=meta, after=after)

    # â”€â”€ Strategy 3: Manifest file â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    @classmethod
    def from_manifest(
        cls,
        manifest_path: str,
        partition_field: str = "_snapshot_date",
        *,
        to_dt: Optional[datetime] = None,
        default_from: Optional[Union[datetime, str]] = None,
    ) -> Boundary:
        """
        Strategy: read a JSON manifest file listing already-processed partition values.

        The manifest is a JSON file with the schema::

            {
              "pipeline": "bronze_to_silver_zoopla_listings",
              "processed_partitions": ["2024-03-01", "2024-03-02", "2024-03-03"],
              "last_updated": "2024-03-03T02:15:00Z"
            }

        The boundary ``from_dt`` is set to the day AFTER the latest processed partition.

        Parameters
        ----------
        manifest_path : str
            Path to the manifest JSON file (local path, ADLS path, or S3 URI).
            For cloud paths: pass a local temp path after downloading with your
            cloud SDK, or use ``dbutils.fs.cp`` on Databricks.
        partition_field : str
            For documentation only â€” not used at runtime (manifest stores the values).
        to_dt : datetime, optional
            Upper bound â€” defaults to NOW (UTC).

        Example manifest file
        ---------------------
        ::

            {
              "pipeline": "bronze_to_silver_zoopla",
              "processed_partitions": ["2024-03-01", "2024-03-02"],
              "last_updated": "2024-03-02T03:00:00Z"
            }

        Example usage
        -------------
        ::

            boundary = IncrementalBoundary.from_manifest(
                manifest_path="/dbfs/mnt/meta/manifests/bronze_to_silver_zoopla.json"
            )
            # Manifest shows last processed = '2024-03-02'
            # boundary.from_date == date(2024, 3, 3)
        """
        try:
            p = Path(manifest_path)
            if not p.exists():
                raise FileNotFoundError(f"Manifest not found: {manifest_path}")

            data = json.loads(p.read_text(encoding="utf-8"))
            partitions: List[str] = data.get("processed_partitions", [])

            if not partitions:
                raise ValueError("Manifest has no processed_partitions")

            last_partition = max(partitions)  # ISO string comparison works for dates
            last_dt = (
                datetime.fromisoformat(last_partition)
                if "T" in last_partition
                else datetime.strptime(last_partition, "%Y-%m-%d")
            )
            from_dt = last_dt + timedelta(days=1)
            after = last_dt + timedelta(days=1) - timedelta(microseconds=1)  # the whole day is done
            meta = {
                "manifest_path": manifest_path,
                "last_partition": last_partition,
                "total_processed": len(partitions),
            }

        except Exception as exc:
            after = None
            if default_from is not None:
                from_dt = datetime.fromisoformat(default_from) if isinstance(default_from, str) else default_from
            else:
                from_dt = datetime.now(timezone.utc) - timedelta(days=90)
            meta = {"fallback_reason": str(exc), "manifest_path": manifest_path}
            if default_from is None:
                meta["first_load"] = True

        _to = to_dt or datetime.now(timezone.utc)
        return Boundary(from_dt=from_dt, to_dt=_to, strategy="manifest", metadata=meta, after=after)

    @classmethod
    def update_manifest(
        cls,
        manifest_path: str,
        pipeline: str,
        new_partitions: List[str],
    ) -> None:
        """
        Append newly-processed partition values to a manifest file.

        Call this AFTER a successful pipeline run to record what was processed.

        Example
        -------
        ::

            IncrementalBoundary.update_manifest(
                manifest_path="/dbfs/mnt/meta/manifests/bronze_to_silver_zoopla.json",
                pipeline="bronze_to_silver_zoopla",
                new_partitions=["2024-03-03", "2024-03-04"],
            )
        """
        p = Path(manifest_path)
        if p.exists():
            data = json.loads(p.read_text(encoding="utf-8"))
        else:
            data = {"pipeline": pipeline, "processed_partitions": []}

        existing = set(data.get("processed_partitions", []))
        existing.update(new_partitions)
        data["processed_partitions"] = sorted(existing)
        data["last_updated"] = datetime.now(timezone.utc).isoformat() + "Z"

        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(data, indent=2), encoding="utf-8")

    # â”€â”€ Strategy 4a: Explicit date range â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”

    @classmethod
    def from_date_range(
        cls,
        from_date: Union[str, date, datetime],
        to_date: Optional[Union[str, date, datetime]] = None,
        *,
        partition_filters: Optional[Dict[str, Any]] = None,
    ) -> Boundary:
        """
        Strategy: explicit from/to date range.

        Ideal for Databricks Widget parameters or ad-hoc backfills.

        Parameters
        ----------
        from_date : str, date, or datetime
            Inclusive start (e.g. ``"2024-03-01"`` or a ``datetime`` object).
        to_date : str, date, or datetime, optional
            Inclusive end. Defaults to NOW (UTC).
        partition_filters : dict, optional
            Static (non-temporal) partition values to AND into every filter.
            Example: ``{"country": "GB"}``

        Example
        -------
        ::

            # Databricks Widget pattern
            from_date = dbutils.widgets.get("from_date")   # "2024-03-01"
            to_date   = dbutils.widgets.get("to_date")     # "2024-03-31"
            boundary  = IncrementalBoundary.from_date_range(from_date, to_date)

            # Backfill March 2024, GB only
            boundary = IncrementalBoundary.from_date_range(
                "2024-03-01", "2024-03-31",
                partition_filters={"country": "GB"},
            )
            df.filter(boundary.spark_filter(date_parts=["year", "month", "day"]))
            # â†’ "country = 'GB' AND MAKE_DATE(year,month,day) BETWEEN ..."
        """

        def _to_dt(v) -> datetime:
            if isinstance(v, datetime):
                return v
            if isinstance(v, date):
                return datetime(v.year, v.month, v.day)
            return datetime.fromisoformat(str(v))

        from_dt = _to_dt(from_date)
        to_dt = _to_dt(to_date) if to_date is not None else datetime.now(timezone.utc)
        if to_date is not None and not isinstance(to_date, datetime) and len(str(to_date).strip()) == 10:
            # A bare date means the whole day: midnight left out all but its first instant.
            to_dt += timedelta(days=1) - timedelta(microseconds=1)
        return Boundary(
            from_dt=from_dt,
            to_dt=to_dt,
            strategy="date_range",
            partition_filters=partition_filters or {},
            metadata={"from_date": str(from_date), "to_date": str(to_date or "now")},
        )

    # â”€â”€ Strategy 4b: Lookback string â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    @classmethod
    def from_lookback(
        cls,
        lookback: str,
        *,
        reference_dt: Optional[datetime] = None,
        partition_filters: Optional[Dict[str, Any]] = None,
    ) -> Boundary:
        """
        Strategy: human-readable lookback from NOW (or a reference point).

        Parameters
        ----------
        lookback : str
            Duration string. Examples:

            ============= ===========
            String        Window
            ============= ===========
            ``"15 mins"`` last 15 minutes
            ``"3 hours"`` last 3 hours
            ``"7 days"``  last 7 days
            ``"2 weeks"`` last 2 weeks
            ``"1 month"`` last ~30 days
            ``"1 year"``  last ~365 days
            ============= ===========

        reference_dt : datetime, optional
            Anchor point. Defaults to ``datetime.now(timezone.utc)``.
        partition_filters : dict, optional
            Static (non-temporal) partition values to AND into every filter.
            Example: ``{"country": "GB", "region": "south"}``

        Examples
        --------
        ::

            # Last 7 days, all partitions
            boundary = IncrementalBoundary.from_lookback("7 days")

            # Last 7 days, GB only (table partitioned by country, year, month, day)
            boundary = IncrementalBoundary.from_lookback(
                "7 days",
                partition_filters={"country": "GB"},
            )
            df.filter(boundary.spark_filter(date_parts=["year", "month", "day"]))
            # â†’ "country = 'GB' AND MAKE_DATE(year, month, day) >= '...' AND ..."

            # Near-real-time micro-batch
            boundary = IncrementalBoundary.from_lookback("30 mins")
        """
        delta = _parse_lookback(lookback)
        to_dt = reference_dt or datetime.now(timezone.utc)
        from_dt = to_dt - delta
        return Boundary(
            from_dt=from_dt,
            to_dt=to_dt,
            strategy="lookback",
            partition_filters=partition_filters or {},
            metadata={"lookback": lookback, "delta_seconds": delta.total_seconds()},
        )

    # â”€â”€ Convenience: resolve from contract SourceConfig â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”

    @classmethod
    def from_contract(
        cls,
        contract_path: str,
        *,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        lookback: Optional[str] = None,
        target_path: Optional[str] = None,
        pipeline_name: Optional[str] = None,
        manifest_path: Optional[str] = None,
        partition_filters: Optional[Dict[str, Any]] = None,
    ) -> Boundary:
        """
        Resolve boundary from a LakeLogic contract ``source`` block.

        Runtime overrides always take precedence, enabling Databricks Widget /
        CLI parameterisation and the **per-partition pipeline pattern**.

        Partition filter merging
        ------------------------
        ``partition_filters`` at runtime is **merged on top of** any
        ``partition_filters`` declared in the contract.  Runtime values win.
        This lets you bake defaults into the contract and add the country/
        region at runtime, OR put nothing in the contract and supply
        everything at runtime.

        Per-country pipeline patterns
        -----------------------------
        ::

            # Pattern A â€” country-specific contract (one YAML per country)
            #   bronze_listings_gb.yaml: partition_filters: {country: GB}
            boundary = IncrementalBoundary.from_contract(
                "contracts/bronze_listings_gb.yaml",
                lookback="7 days",
            )

            # Pattern B â€” generic contract, country at runtime
            for country in ["GB", "DE", "FR", "ES"]:
                boundary = IncrementalBoundary.from_contract(
                    "contracts/bronze_listings.yaml",
                    lookback="7 days",
                    partition_filters={"country": country},
                )
                (bronze_df
                    .filter(boundary.spark_filter(date_parts=["year", "month", "day"]))
                    .write.format("delta")
                    .save(f"{SILVER_ROOT}/{country}")
                )

            # Pattern C â€” Databricks Widgets
            boundary = IncrementalBoundary.from_contract(
                CONTRACT_PATH,
                lookback=dbutils.widgets.get("lookback"),
                partition_filters={"country": dbutils.widgets.get("country")},
            )
        """

        from lakelogic.core.contract_yaml import load_contract_yaml

        data = load_contract_yaml(Path(contract_path).read_text(encoding="utf-8"))
        src = data.get("source") or {}

        strategy = src.get("watermark_strategy", "max_target")
        wm_field = src.get("watermark_field", "_snapshot_date")
        contract_lookback = src.get("lookback")

        # Merge: contract is base, runtime partition_filters wins on conflicts
        merged_pf: Dict[str, Any] = {**src.get("partition_filters", {})}
        if partition_filters:
            merged_pf.update(partition_filters)

        if lookback:
            return cls.from_lookback(lookback, partition_filters=merged_pf or None)

        if from_date:
            return cls.from_date_range(from_date, to_date, partition_filters=merged_pf or None)

        if strategy == "lookback":
            lb = contract_lookback or "7 days"
            return cls.from_lookback(lb, partition_filters=merged_pf or None)

        if strategy == "pipeline_log":
            log_table = src.get("pipeline_log_table")
            p_name = pipeline_name or src.get("pipeline_name", Path(contract_path).stem)
            b = cls.from_pipeline_log(
                p_name,
                log_table=log_table,
                dataset=src.get("dataset"),
                data_layer=src.get("data_layer"),
                domain=src.get("domain"),
                system=src.get("system"),
            )
            b.partition_filters = merged_pf
            return b

        if strategy == "manifest":
            mp = manifest_path or src.get("manifest_path", "")
            b = cls.from_manifest(mp, partition_field=wm_field)
            b.partition_filters = merged_pf
            return b

        if strategy == "date_range":
            fd = from_date or src.get("from_date")
            td = to_date or src.get("to_date")
            return cls.from_date_range(fd, td, partition_filters=merged_pf or None)

        if strategy == "delta_version":
            tp = target_path or src.get("target_path", "")
            sp = src.get("path", "")
            return cls.from_delta_version(
                sp,
                tp,
                dataset=src.get("dataset"),
                data_layer=src.get("data_layer"),
                domain=src.get("domain"),
                system=src.get("system"),
                log_table=src.get("pipeline_log_table"),
            )

        tp = target_path or src.get("target_path", "")
        b = cls.from_max_target(tp, watermark_field=wm_field)
        b.partition_filters = merged_pf
        return b

    # â”€â”€ Convenience: resolve from SourceConfig model â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”

    @classmethod
    def from_source_config(cls, source_config, **overrides) -> Boundary:
        """
        Resolve boundary from a ``SourceConfig`` Pydantic model instance.

        Supports a ``partition_filters`` override kwarg using the same merge
        semantics as :meth:`from_contract` (runtime wins over contract).

        Examples
        --------
        ::

            from lakelogic.core.models import DataContract
            contract = DataContract.from_yaml("bronze_listings.yaml")

            # Per-country pipeline
            for country in ["GB", "DE", "FR"]:
                boundary = IncrementalBoundary.from_source_config(
                    contract.source,
                    lookback="7 days",
                    partition_filters={"country": country},
                )
                bronze_df.filter(
                    boundary.spark_filter(date_parts=["year", "month", "day"])
                ).write.format("delta").save(f"{SILVER_ROOT}/{country}")
        """
        cfg = source_config.model_dump() if hasattr(source_config, "model_dump") else vars(source_config)

        # Extract partition_filters separately â€” needs merge, not plain replace
        runtime_pf: Dict[str, Any] = overrides.pop("partition_filters", None) or {}
        cfg.update({k: v for k, v in overrides.items() if v is not None})

        merged_pf: Dict[str, Any] = {**cfg.get("partition_filters", {})}
        merged_pf.update(runtime_pf)

        lookback = cfg.get("lookback")
        from_date = cfg.get("from_date")
        to_date = cfg.get("to_date")
        strategy = cfg.get("watermark_strategy", "max_target")
        wm_field = cfg.get("target_watermark_field") or cfg.get("watermark_field") or "_snapshot_date"

        if lookback:
            return cls.from_lookback(lookback, partition_filters=merged_pf or None)
        if from_date:
            return cls.from_date_range(from_date, to_date, partition_filters=merged_pf or None)
        if strategy == "lookback":
            return cls.from_lookback(
                cfg.get("lookback_default", "7 days"),
                partition_filters=merged_pf or None,
            )
        if strategy == "pipeline_log":
            b = cls.from_pipeline_log(
                cfg.get("pipeline_name", "unknown"),
                log_table=cfg.get("pipeline_log_table"),
                dataset=cfg.get("dataset"),
                data_layer=cfg.get("data_layer"),
                domain=cfg.get("domain"),
                system=cfg.get("system"),
            )
            b.partition_filters = merged_pf
            return b
        if strategy == "manifest":
            b = cls.from_manifest(cfg.get("manifest_path", ""), partition_field=wm_field)
            b.partition_filters = merged_pf
            return b
        if strategy == "date_range":
            return cls.from_date_range(
                cfg.get("from_date"),
                cfg.get("to_date"),
                partition_filters=merged_pf or None,
            )
        if strategy == "delta_version":
            return cls.from_delta_version(
                cfg.get("path", ""),
                cfg.get("target_path", ""),
                dataset=cfg.get("dataset"),
                data_layer=cfg.get("data_layer"),
                domain=cfg.get("domain"),
                system=cfg.get("system"),
                log_table=cfg.get("pipeline_log_table"),
            )
        parts = date_parts_of(source_config) if not cfg.get("watermark_field") else None
        b = cls.from_max_target(cfg.get("target_path", ""), watermark_field=wm_field, date_parts=parts)
        b.partition_filters = merged_pf
        return b


class _NoWatermarkColumn(Exception):
    """The target does not keep the column that says what is new (a summary by day, for example)."""


class _TargetNotReady(Exception):
    """The max_target watermark target does not exist yet, or holds no rows."""


def _target_exists(spark, target_path: str) -> bool:
    """True when the watermark target exists: a `table:` name via the catalog, a path via
    Delta. An error while checking returns True, so the read runs and reports it."""
    try:
        if target_path.startswith("table:"):
            return bool(spark.catalog.tableExists(target_path[6:]))
        from delta.tables import DeltaTable

        return bool(DeltaTable.isDeltaTable(spark, target_path))
    except Exception:  # noqa: BLE001 - unknown: let the read decide
        return True
