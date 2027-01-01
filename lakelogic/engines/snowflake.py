from __future__ import annotations

import os
import re
import threading
import uuid
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from lakelogic.core.markers import CARRIED_MARKERS
from lakelogic.core.models import runtime_category
from lakelogic.core.plain_values import plain_text
from lakelogic.engines.base import EngineAdapter, dataset_rule_verdict, null_means_no_rows, spark_literal
from ..core import types as _types

_ENV_PATTERN = re.compile(r"^\${ENV:([A-Z0-9_]+)}$")


_PLAIN_LOWER = re.compile(r"^[a-z_][a-z0-9_$]*$")
_PLAIN_UPPER = re.compile(r"^[A-Z_][A-Z0-9_$]*$")


def _preserve_case() -> bool:
    return os.getenv("LAKELOGIC_SNOWFLAKE_PRESERVE_CASE", "").strip().lower() in ("1", "true", "yes")


def _fold(name: str) -> str:
    """A plain lowercase name as Snowflake stores it: UPPER case.

    Snowflake folds an unquoted ``trip_id`` to ``TRIP_ID``; quoting the lowercase spelling
    instead names a different column. Contracts are written in lowercase, and a table created
    the normal way (unquoted DDL, ``COPY``, gold SQL) has UPPER-case columns, so the quoted
    name must be the folded one. ``LAKELOGIC_SNOWFLAKE_PRESERVE_CASE=1`` keeps the old,
    exact spelling for tables whose columns really are lowercase-quoted.
    """
    return name.upper() if not _preserve_case() and _PLAIN_LOWER.match(name) else name


def _unfold(name: str) -> str:
    """The inverse of :func:`_fold` for a name read back from Snowflake, so it compares equal
    to the contract's lowercase field name."""
    return name.lower() if not _preserve_case() and _PLAIN_UPPER.match(name) else name


def _resolve_env_value(value: Optional[str]) -> Optional[str]:
    """
    Resolve simple environment variable placeholders.

    Args:
        value: Raw value or env placeholder (env:VAR or ${ENV:VAR}).

    Returns:
        Resolved value or None.
    """
    if value is None:
        return None
    if value.startswith("env:"):
        return os.getenv(value[4:].strip())
    match = _ENV_PATTERN.match(value)
    if match:
        return os.getenv(match.group(1))
    return value


def _table_name(name: str) -> str:
    """A table reference as Snowflake reads it: Databricks/Spark backtick quoting removed.

    Contracts are shared across platforms, so a cross-domain link reads
    ``table:`rideflow_dev_reference`.gold.gold_dim_city_master``. Snowflake has no backtick
    quoting and failed with "Database '`RIDEFLOW_DEV_REFERENCE`' does not exist" (2026-11-02).
    Unquoted, the name folds to upper case like every other Snowflake name."""
    return str(name).replace("`", "")


def _column_type(desc: Any) -> str:
    """The Snowflake type of a result column, from the connector's cursor description."""
    try:
        from snowflake.connector.constants import FIELD_ID_TO_NAME

        name = FIELD_ID_TO_NAME.get(desc[1], "TEXT")
    except Exception:  # pragma: no cover - connector not importable
        name = "TEXT"
    if name == "FIXED":
        p, sc = desc[4], desc[5]
        return f"NUMBER({p or 38},{sc or 0})"
    return {"TEXT": "VARCHAR", "REAL": "FLOAT"}.get(name, name)


def _as_pandas(df: Any) -> Optional[Any]:
    """A pandas copy of a Polars, pandas or Arrow frame; None for anything else."""
    if df is None:
        return None
    if hasattr(df, "collect") and hasattr(df, "lazy"):  # Polars LazyFrame
        df = df.collect()
    if hasattr(df, "to_pandas") and not hasattr(df, "iloc"):  # Polars / Arrow
        return df.to_pandas()
    return df if hasattr(df, "iloc") else None


class SnowflakeAdapter(EngineAdapter):
    """
    Snowflake execution engine for LakeLogic.

    This adapter executes contracts directly in Snowflake using SQL.
    """

    # Optional connection shared by the caller (e.g. a Snowflake Notebook's active
    # Snowpark session) so the engine runs on an existing session instead of opening a
    # new password-authenticated connection. When set, execute() does NOT close it.
    _shared_connection: Any = None
    #: A connection for the current thread only. Contracts run side by side need a session
    #: each: the engine's temp views (`source`, the dataset's name) are session-wide, and two
    #: contracts on one session overwrote each other's (2026-11-02).
    _thread_connection = threading.local()

    @classmethod
    def set_shared_connection(cls, conn: Any, *, this_thread: bool = False) -> None:
        """Reuse an existing snowflake.connector connection for all runs (Notebook use).

        In a Snowflake Notebook: ``SnowflakeAdapter.set_shared_connection(
        get_active_session().connection)``. Pass ``None`` to clear. With ``this_thread=True``
        the connection applies to the calling thread only, ahead of the process-wide one.
        """
        if this_thread:
            cls._thread_connection.conn = conn
        else:
            cls._shared_connection = conn

    @classmethod
    def shared_connection(cls) -> Any:
        """The connection runs on this thread use: the thread's own, else the shared one."""
        return getattr(cls._thread_connection, "conn", None) or cls._shared_connection

    # Row count above which pulling the result through the driver is called out as
    # the scalability cliff it is. Override with LAKELOGIC_SNOWFLAKE_FETCH_WARN_ROWS.
    FETCH_WARN_ROWS = 1_000_000

    #: Names of the Snowflake tables holding the last run's results.
    #:
    #: Every stage of this engine is pushed down — the accepted and quarantined sets
    #: already exist as tables inside Snowflake. Returning only pandas frames meant
    #: the one door out of the warehouse was ``fetch_pandas_all()``, so a large run
    #: computed correctly in the warehouse and then funnelled through driver RAM,
    #: with no way to opt out: these names were locals and the TEMP tables died with
    #: the session on close.
    #:
    #: Exposing them is purely additive — ``execute()`` still returns the same
    #: frames — but a caller who supplies its own connection via
    #: :meth:`set_shared_connection` can now keep the data server-side::
    #:
    #:     SnowflakeAdapter.set_shared_connection(conn)   # session outlives the run
    #:     good, bad = processor.run("SRC_TABLE")
    #:     conn.cursor().execute(
    #:         f"CREATE TABLE target AS SELECT * FROM {adapter.good_table}"
    #:     )
    #:
    #: Only valid while that session lives. When the engine opens its own connection
    #: it closes it on the way out and these tables are gone — which is why the
    #: handles are useful only in the shared-connection case.
    good_table: Optional[str] = None
    bad_table: Optional[str] = None

    def execute(self, df: Any) -> Tuple[Any, Any]:
        """
        Execute the contract using Snowflake SQL.

        Args:
            df: Source table name (string) or None.

        Returns:
            Tuple of (good_df, bad_df) as pandas DataFrames.
        """
        self.dataset_rule_results = []
        self.schema_drift = {}

        table_name = self._resolve_source_table(df)
        # A frame instead of a table: what external logic hands over (a generated date
        # dimension). Refused before 2026-11-01, so such a contract could not run on Snowflake.
        frame = None if table_name else _as_pandas(df)
        if not table_name and frame is None:
            raise ValueError("Snowflake adapter requires a source table name or a DataFrame.")

        conn = self._connect()
        owns_conn = SnowflakeAdapter.shared_connection() is None
        try:
            if frame is not None:
                table_name = self._upload_frame(conn, frame)
            else:
                table_name = self._incremental_source(conn, table_name)
            self._register_links(conn)

            current = table_name
            current = self._apply_transformations(conn, current, phase="pre")
            current, schema_errors = self._apply_schema(conn, current)

            eval_table = self._apply_row_rules(conn, current, schema_errors)
            good_table, bad_table = self._split_good_bad(conn, eval_table)

            self._run_dataset_rules(conn, good_table)
            good_table = self._apply_transformations(conn, good_table, phase="post")

            # Publish the handles BEFORE fetching: if the fetch is what falls over
            # (the exact case the warning is about), the caller can still see which
            # tables held the answer rather than losing the run entirely.
            self.good_table = good_table
            self.bad_table = bad_table

            if self.defer_fetch:
                # The caller is about to write these rows back into Snowflake, so
                # pulling them home first would be pure waste. Count them in place —
                # the counts must stay REAL, or a run that wrote 500M rows would log
                # "Good: 0" simply because nothing was brought back.
                self.deferred_counts = {
                    "good": self._count_rows(conn, good_table),
                    "bad": self._count_rows(conn, bad_table),
                }
                logger.info(
                    f"Snowflake: results left in the warehouse "
                    f"({self.deferred_counts['good']:,} accepted, "
                    f"{self.deferred_counts['bad']:,} quarantined) — no rows fetched to "
                    f"the driver. The returned frames are EMPTY by design; read the "
                    f"data from {good_table} / {bad_table}, or run without "
                    f"server-side materialization to receive it here."
                )
                good_df = self._empty_frame()
                bad_df = self._empty_frame()
            else:
                good_df = self._fetch_dataframe(conn, good_table)
                bad_df = self._fetch_dataframe(conn, bad_table)

            include_errors = True
            if self.contract.quarantine:
                include_errors = self.contract.quarantine.include_error_reason
            if not include_errors and bad_df is not None:
                bad_df = bad_df.drop(columns=[self.ERROR_COLUMN, self.CATEGORY_COLUMN], errors="ignore")

            return good_df, bad_df
        finally:
            if owns_conn:
                try:
                    conn.close()
                except Exception:
                    pass

    # Set by the processor when the run's output is going straight back into the
    # warehouse, so fetching it to the driver first would be pure waste. Off by
    # default: skipping the fetch means the returned frames are EMPTY, which is only
    # correct when the caller genuinely does not need the rows in-process.
    defer_fetch: bool = False
    #: Set by a caller that writes the results in the warehouse itself: every run then leaves
    #: them there (see DataProcessor._set_defer_fetch) and counts them in place.
    keep_results_in_warehouse: bool = False

    #: Real row counts when ``defer_fetch`` skipped the fetch — ``{"good": n, "bad": m}``.
    #: Without this the run log would derive its counts from the empty frames and
    #: report zero for a run that wrote millions of rows.
    deferred_counts: Optional[Dict[str, int]] = None

    #: The table this run writes to, set by a caller that knows it (the Snowflake runtime). With
    #: it, a ``load_mode: incremental`` table source reads only rows whose ``watermark_field`` is
    #: newer than the target's latest. Without it every run read the whole source, and an
    #: ``append`` fact re-appended all of silver each time (400 rows for 100, 2026-11-02).
    incremental_target: Optional[str] = None

    #: Rows an incremental read takes as well as the new ones, as SQL over the source: the window
    #: of a reprocess request (``core/warehouse_reprocess.py``).
    incremental_or: Optional[str] = None

    def _incremental_source(self, conn, table_name: str) -> str:
        """``table_name``, or a view of its rows newer than the target's latest watermark."""
        src = getattr(self.contract, "source", None)
        mode = str(getattr(src, "load_mode", None) or "full").lower()
        if not self.incremental_target or mode not in ("incremental", "cdc"):
            return table_name
        # Table sources only, as on Spark: a landing source (bronze) has no watermark column, and
        # its files are made incremental by COPY INTO's load history instead.
        is_table = getattr(src, "type", None) == "table" or str(getattr(src, "path", "") or "").startswith("table:")
        if not is_table:
            return table_name
        if os.environ.get("LAKELOGIC_SKIP_INCREMENTAL_CHECK"):
            return table_name
        field = getattr(src, "watermark_field", None) or "_lakelogic_processed_at"
        col = self._quote_ident(_fold(field))
        cur = conn.cursor()
        try:
            cur.execute(f"SELECT MAX({col}) FROM {self.incremental_target}")
            row = cur.fetchone()
            latest = row[0] if row else None
        except Exception as exc:  # noqa: BLE001 - a missing target or column is a first run
            logger.info(f"Incremental: no watermark in {self.incremental_target} ({exc}); reading all rows.")
            return table_name
        finally:
            cur.close()
        if latest is None:
            logger.info("Incremental: target empty; reading all rows.")
            return table_name
        view = self._temp_name("incremental")
        literal = str(latest).replace("'", "''")
        self._execute(
            conn,
            f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {table_name} WHERE TO_VARCHAR({col}) > '{literal}'"
            + (f" OR ({self.incremental_or})" if self.incremental_or else ""),
        )
        logger.info(f"Incremental: {field} > {latest!r} (latest in {self.incremental_target}).")
        return view

    def _count_rows(self, conn, table_name: str) -> int:
        cursor = conn.cursor()
        try:
            return int(cursor.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])
        finally:
            cursor.close()

    @staticmethod
    def _empty_frame():
        """An empty pandas frame — the shape callers expect, with no rows."""
        import pandas as pd

        return pd.DataFrame()

    # Strategies the native writer implements. Anything else is refused rather than
    # quietly downgraded — writing an append where the contract asked for a merge is
    # a data error, not a performance one.
    _NATIVE_WRITE_STRATEGIES = {
        "append",
        "overwrite",
        "replace",
        "merge",
        "upsert",
        "replace_partitions",
        "replace_keys",
    }

    def write_in_place(
        self,
        conn,
        source_sql: str,
        target: str,
        strategy: str,
        merge_keys: Optional[List[str]] = None,
        columns: Optional[List[Tuple[str, str]]] = None,
        scd2: Optional[Dict[str, Any]] = None,
        partition_by: Optional[List[str]] = None,
    ) -> int:
        """Write the rows of ``source_sql`` to ``target`` without leaving Snowflake.

        ``scd2`` (with ``strategy="scd2"``) is the contract's ``materialization.scd2`` block:
        see :meth:`_write_scd2_in_place`. It is not in ``_NATIVE_WRITE_STRATEGIES``, so the
        processor's ``materialize_native`` (which has no scd2 config to hand) still refuses it.

        ``append`` inserts, ``overwrite``/``replace`` rebuilds, ``merge``/``upsert`` updates
        rows whose ``merge_keys`` match and inserts the rest (one row per key from the source).
        ``replace_partitions`` deletes the target's rows whose ``partition_by`` values the source
        holds and inserts the source, in one transaction. ``replace_keys`` is the same with keys in
        ``merge_keys``, where an empty value matches nothing.
        The target is created on first write, and columns the source has but the target lacks
        are added, so a contract that gains a field does not fail its next run. Columns are
        written by name, never by position. Returns the number of rows the source held.

        The Snowflake runtime used to fetch every result to the driver and write it back with
        ``write_pandas(overwrite=True)``: about seven statements per table, and every table
        overwritten whatever its contract's strategy said (2026-11-02).
        """
        strategy = (strategy or "append").lower()
        if strategy == "scd2":
            return self._write_scd2_in_place(conn, source_sql, target, merge_keys, columns, scd2 or {})
        if strategy not in self._NATIVE_WRITE_STRATEGIES:
            raise NotImplementedError(
                f"Snowflake writes in place with {sorted(self._NATIVE_WRITE_STRATEGIES)}, not '{strategy}'."
            )
        cur = conn.cursor()
        try:
            if strategy in ("overwrite", "replace"):
                cur.execute(f"CREATE OR REPLACE TABLE {target} AS {source_sql}")
                return self._count_rows(conn, target)
            # ``columns`` — (name, Snowflake type) of the source, when the caller already has
            # them — saves looking them up again.
            if columns is None:
                cur.execute(f"SELECT * FROM ({source_sql}) LIMIT 0")
                columns = [(d[0], _column_type(d)) for d in cur.description]
            cols = [c for c, _ in columns]
            q = ", ".join(f'"{c}"' for c in cols)
            # One statement when the target exists (its columns); created only when that
            # read says it is missing.
            try:
                cur.execute(f"SELECT * FROM {target} LIMIT 0")
                have = {d[0] for d in cur.description}
            except Exception as exc:  # noqa: BLE001 - only "does not exist" is expected here
                if "does not exist" not in str(exc):
                    raise
                cur.execute(f"CREATE TABLE {target} AS SELECT * FROM ({source_sql}) LIMIT 0")
                have = set(cols)
            for name, sql_type in columns:
                if name not in have:
                    cur.execute(f'ALTER TABLE {target} ADD COLUMN "{name}" {sql_type}')
            if strategy == "append":
                cur.execute(f"INSERT INTO {target} ({q}) SELECT {q} FROM ({source_sql})")
                return int(cur.rowcount or 0)
            if strategy in ("replace_partitions", "replace_keys"):
                by_key = strategy == "replace_keys"
                held = [_fold(c) for c in ((merge_keys if by_key else partition_by) or [])]
                missing = [c for c in held if c not in cols]
                if not held or missing:
                    raise ValueError(
                        f"{strategy} needs {'replace_keys' if by_key else 'partition_by'} column(s) the data has; "
                        f"missing: {missing or 'all'}"
                    )
                equal = "=" if by_key else "IS NOT DISTINCT FROM"
                same = " AND ".join(f't."{c}" {equal} s."{c}"' for c in held)
                names = ", ".join(f'"{c}"' for c in held)
                # Read once: the delete and the insert must see the same rows.
                batch = f"LL_BATCH_{uuid.uuid4().hex[:8].upper()}"
                cur.execute(f"CREATE TEMPORARY TABLE {batch} AS {source_sql}")
                cur.execute("BEGIN")
                try:
                    cur.execute(f"DELETE FROM {target} t USING (SELECT DISTINCT {names} FROM {batch}) s WHERE {same}")
                    cur.execute(f"INSERT INTO {target} ({q}) SELECT {q} FROM {batch}")
                    rows = int(cur.rowcount or 0)
                    cur.execute("COMMIT")
                except Exception:
                    cur.execute("ROLLBACK")
                    raise
                cur.execute(f"DROP TABLE IF EXISTS {batch}")
                return rows
            keys = [_fold(k) for k in (merge_keys or [])]
            if not keys:
                raise ValueError("merge needs the contract's primary_key.")
            part = ", ".join(f'"{k}"' for k in keys)
            on = " AND ".join(f't."{k}" = s."{k}"' for k in keys)
            sets = ", ".join(f't."{c}" = s."{c}"' for c in cols if c not in keys)
            # A matched row is updated only when a business column changed. Updating every match
            # restamped _lakelogic_processed_at on rows that had not changed, so an incremental
            # reader downstream saw the whole table as new on every run (2026-11-02).
            business = [c for c in cols if c not in keys and not c.upper().startswith("_LAKELOGIC_")]
            changed = " OR ".join(f't."{c}" IS DISTINCT FROM s."{c}"' for c in business)
            cur.execute(
                f"MERGE INTO {target} t USING (SELECT * FROM ({source_sql}) "
                f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY {part}) = 1) s ON {on} "
                + (f"WHEN MATCHED AND ({changed}) THEN UPDATE SET {sets} " if sets and changed else "")
                + f"WHEN NOT MATCHED THEN INSERT ({q}) VALUES ({', '.join(f's.{chr(34)}{c}{chr(34)}' for c in cols)})"
            )
            row = cur.fetchone() or ()
            return int(sum(int(v or 0) for v in row))
        finally:
            cur.close()

    def _write_scd2_in_place(
        self,
        conn,
        source_sql: str,
        target: str,
        merge_keys: Optional[List[str]],
        columns: Optional[List[Tuple[str, str]]],
        cfg: Dict[str, Any],
    ) -> int:
        """SCD2 inside Snowflake: close each changed current version, insert the new one.

        Same meaning as the polars/delta path (``_scd2_frames``): a key seen for the first time
        gets version 1 from ``effective_from_default`` (1900-01-01); a key whose tracked columns
        changed has its current row closed (``effective_to`` = the change date, ``is_current``
        false) and a new version inserted from that date; a key re-sent unchanged writes
        nothing. The change date is ``timestamp_field`` / ``change_date_field`` when the source
        has it and it is not null, else this run's time. The Snowflake runtime used to
        write_pandas(overwrite=True) every scd2 run, so the dimension was rebuilt from the
        latest batch and never held a second version (LakeConform on Snowflake, 2026-12-10).
        Returns the number of versions inserted.
        """
        from datetime import datetime, timezone

        keys = [_fold(k) for k in (merge_keys or [])]
        if not keys:
            raise ValueError("scd2 needs the contract's primary_key.")
        ef = _fold(cfg.get("effective_from_field") or "effective_from")
        et = _fold(cfg.get("effective_to_field") or "effective_to")
        cf = _fold(cfg.get("current_flag_field") or "is_current")
        ver = _fold(cfg.get("version_column", "_version") or "") or None
        reason = _fold(cfg.get("change_reason_column", "_change_reason") or "") or None
        sk = _fold(cfg.get("surrogate_key", "_sk") or "") or None
        sk_uuid = str(cfg.get("surrogate_key_strategy", "hash")).lower() == "uuid"
        to_default = (
            cfg.get("end_date_default") if "end_date_default" in cfg else cfg.get("effective_to_default", "9999-12-31")
        )
        from_default = (
            cfg.get("start_date_default")
            if "start_date_default" in cfg
            else cfg.get("effective_from_default", "1900-01-01")
        )
        now = cfg.get("default_effective_from") or datetime.now(timezone.utc).replace(
            microsecond=0, tzinfo=None
        ).isoformat(sep=" ")

        def lit_ts(v):
            return "NULL::TIMESTAMP_NTZ" if v is None else "'" + str(v).replace("'", "''") + "'::TIMESTAMP_NTZ"

        control = {c for c in (ef, et, cf, ver, reason, sk) if c}
        cur = conn.cursor()
        try:
            if columns is None:
                cur.execute(f"SELECT * FROM ({source_sql}) LIMIT 0")
                columns = [(d[0], _column_type(d)) for d in cur.description]
            # Schema alignment can hand the control columns over as NULLs: the writer owns them.
            biz = [(c, t) for c, t in columns if c not in control]
            cols = [c for c, _ in biz]
            missing_keys = [k for k in keys if k not in cols]
            if missing_keys:
                raise ValueError(f"scd2 primary key column(s) missing from the source: {missing_keys}")
            control_types = [(ef, "TIMESTAMP_NTZ"), (et, "TIMESTAMP_NTZ"), (cf, "BOOLEAN")]
            control_types += [(c, t) for c, t in ((ver, "NUMBER(38,0)"), (reason, "VARCHAR"), (sk, "VARCHAR")) if c]
            try:
                cur.execute(f"SELECT * FROM {target} LIMIT 0")
                have = {d[0] for d in cur.description}
            except Exception as exc:  # noqa: BLE001 - only "does not exist" is expected here
                if "does not exist" not in str(exc):
                    raise
                typed = ", ".join(f'NULL::{t} AS "{c}"' for c, t in control_types)
                q_biz = ", ".join(f'"{c}"' for c in cols)
                cur.execute(f"CREATE TABLE {target} AS SELECT {q_biz}, {typed} FROM ({source_sql}) LIMIT 0")
                have = set(cols) | {c for c, _ in control_types}
            for name, sql_type in biz + control_types:
                if name not in have:
                    cur.execute(f'ALTER TABLE {target} ADD COLUMN "{name}" {sql_type}')

            part = ", ".join(f'"{k}"' for k in keys)
            ts_field = cfg.get("timestamp_field") or cfg.get("change_date_field")
            ts_col = _fold(ts_field) if ts_field else None
            if ts_col and ts_col in cols:
                order = f'"{ts_col}" DESC NULLS LAST'
                change = f'COALESCE(TRY_CAST(TO_VARCHAR(s."{ts_col}") AS TIMESTAMP_NTZ), {lit_ts(now)})'
            else:
                order = part
                change = lit_ts(now)
            src = (
                f"SELECT {', '.join(chr(34) + c + chr(34) for c in cols)} FROM ({source_sql}) "
                f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY {order}) = 1"
            )
            track = [_fold(c) for c in (cfg.get("track_columns") or [])]
            track = [c for c in track if c in cols] or [
                c for c in cols if c not in keys and not c.upper().startswith("_LAKELOGIC_")
            ]
            changed = " OR ".join(f't."{c}" IS DISTINCT FROM s."{c}"' for c in track) or "FALSE"
            on_t = " AND ".join(f't."{k}" = s."{k}"' for k in keys)

            # 1. Close the current version of every key whose tracked columns changed.
            cur.execute(
                f'UPDATE {target} t SET "{et}" = {change}, "{cf}" = FALSE FROM ({src}) s '
                f'WHERE {on_t} AND t."{cf}" = TRUE AND ({changed})'
            )
            # 2. Insert a version for every key left with no current row: new keys, and the
            #    keys just closed. A key re-sent unchanged still has its current row: nothing.
            prev_ver = f'MAX(t."{ver}")' if ver else "NULL"
            prev = (
                f"SELECT {', '.join(f't.{chr(34)}{k}{chr(34)}' for k in keys)}, COUNT(*) AS n, "
                f'COALESCE({prev_ver}, COUNT(*)) AS v, MAX(IFF(t."{cf}", 1, 0)) AS live '
                f"FROM {target} t GROUP BY {', '.join(f't.{chr(34)}{k}{chr(34)}' for k in keys)}"
            )
            on_p = " AND ".join(f'p."{k}" = s."{k}"' for k in keys)
            # An explicit null default means a new key starts on its own change date.
            ef_expr = change if from_default is None else f"IFF(p.n IS NULL, {lit_ts(from_default)}, {change})"
            out_cols = cols + [ef, et, cf]
            out_vals = [f's."{c}"' for c in cols] + [ef_expr, lit_ts(to_default), "TRUE"]
            if ver:
                out_cols.append(ver)
                out_vals.append("COALESCE(p.v, 0) + 1")
            if reason:
                out_cols.append(reason)
                out_vals.append("IFF(p.n IS NULL, 'initial_load', 'changed')")
            if sk:
                out_cols.append(sk)
                if sk_uuid:
                    out_vals.append("SUBSTR(REPLACE(UUID_STRING(), '-', ''), 1, 16)")
                else:
                    sk_parts = ", ".join(f'TO_VARCHAR(s."{k}")' for k in keys)
                    out_vals.append(f"SUBSTR(SHA2(CONCAT_WS('|', {sk_parts}, TO_VARCHAR({ef_expr})), 256), 1, 16)")
            cur.execute(
                f"INSERT INTO {target} ({', '.join(chr(34) + c + chr(34) for c in out_cols)}) "
                f"SELECT {', '.join(out_vals)} FROM ({src}) s LEFT JOIN ({prev}) p ON {on_p} "
                f"WHERE p.n IS NULL OR p.live = 0"
            )
            return int(cur.rowcount or 0)
        finally:
            cur.close()

    def materialize_native(self, target_table: str, strategy: str = "overwrite") -> Dict[str, Any]:
        """Write this run's accepted rows to ``target_table`` INSIDE Snowflake.

        The default write path goes warehouse -> fetch_pandas_all() -> pandas -> dlt
        -> warehouse: the result is dragged through the driver and pushed straight
        back to where it came from. The accepted set is already a Snowflake table
        (:attr:`good_table`), so a CTAS/INSERT keeps it server-side and the data
        never leaves the warehouse.

        Requires the run's session to still be open — i.e. a shared connection (see
        :meth:`set_shared_connection`). With an engine-owned connection the TEMP
        tables are dropped when ``execute()`` returns, so there would be nothing left
        to copy; this raises rather than silently writing an empty table.
        """
        if not self.good_table:
            raise RuntimeError(
                "materialize_native() needs the results of a completed run: "
                "good_table is unset. Call it after execute(), in the same session."
            )
        if strategy not in self._NATIVE_WRITE_STRATEGIES:
            raise NotImplementedError(
                f"Snowflake native materialization supports "
                f"{sorted(self._NATIVE_WRITE_STRATEGIES)}, not '{strategy}'. Refusing "
                "rather than writing a different strategy than the contract asked for."
            )
        if SnowflakeAdapter.shared_connection() is None:
            raise RuntimeError(
                "materialize_native() requires a shared connection — the engine closes "
                "its own connection at the end of execute(), which drops the TEMP "
                "result tables. Call SnowflakeAdapter.set_shared_connection(conn) "
                "before running so the session (and its results) survive."
            )

        conn = SnowflakeAdapter.shared_connection()
        target = self._quote_qualified(target_table)
        rows = self.write_in_place(
            conn,
            f"SELECT * FROM {self.good_table}",
            target,
            strategy,
            merge_keys=list(
                getattr(getattr(self.contract, "materialization", None), "replace_keys", None) or []
                if strategy == "replace_keys"
                else getattr(self.contract, "primary_key", None) or []
            ),
            partition_by=list(getattr(getattr(self.contract, "materialization", None), "partition_by", None) or []),
        )

        logger.info(
            f"Snowflake native materialization: {self.good_table} -> {target} "
            f"({strategy}, {rows:,} rows) — server-side, no driver round trip."
        )
        return {
            "target": target_table,
            "rows_written": rows,
            "strategy": strategy,
            "server_side": True,
        }

    def _connect(self):
        """
        Create a Snowflake connector connection.

        Returns:
            Snowflake connection.
        """
        if SnowflakeAdapter.shared_connection() is not None:
            return SnowflakeAdapter.shared_connection()

        from lakelogic.core.deps import require

        require("snowflake.connector", extra="cloud")

        metadata = self.contract.metadata or {}
        params = {
            "account": _resolve_env_value(metadata.get("snowflake_account") or os.getenv("SNOWFLAKE_ACCOUNT")),
            "user": _resolve_env_value(metadata.get("snowflake_user") or os.getenv("SNOWFLAKE_USER")),
            "password": _resolve_env_value(metadata.get("snowflake_password") or os.getenv("SNOWFLAKE_PASSWORD")),
            "warehouse": _resolve_env_value(metadata.get("snowflake_warehouse") or os.getenv("SNOWFLAKE_WAREHOUSE")),
            "database": _resolve_env_value(metadata.get("snowflake_database") or os.getenv("SNOWFLAKE_DATABASE")),
            "schema": _resolve_env_value(metadata.get("snowflake_schema") or os.getenv("SNOWFLAKE_SCHEMA")),
            "role": _resolve_env_value(metadata.get("snowflake_role") or os.getenv("SNOWFLAKE_ROLE")),
        }

        missing = [k for k, v in params.items() if k in ["account", "user", "password"] and not v]
        if missing:
            raise ValueError(f"Snowflake connection missing required fields: {', '.join(missing)}")

        import snowflake.connector

        return snowflake.connector.connect(**{k: v for k, v in params.items() if v})

    def _resolve_source_table(self, df: Any) -> Optional[str]:
        """
        Resolve the source table name.

        Args:
            df: Input object.

        Returns:
            Table name string.
        """
        if isinstance(df, str):
            return _table_name(df[6:] if df.startswith("table:") else df)
        metadata = self.contract.metadata or {}
        return metadata.get("snowflake_source_table") or metadata.get("source_table")

    def _register_links(self, conn) -> None:
        """
        Register link tables as temp views in Snowflake.

        Args:
            conn: Snowflake connection.
        """
        from lakelogic.engines.base import assert_link_subset_supported

        assert_link_subset_supported(self.contract.links, "snowflake")
        cursor = conn.cursor()
        try:
            for link in self.contract.links:
                table_name = None
                if link.table:
                    table_name = link.table
                elif link.path and link.path.startswith("table:"):
                    table_name = link.path[6:]
                elif link.type and link.type.lower() == "table" and link.path:
                    table_name = link.path

                if not table_name:
                    if link.path:
                        logger.warning(f"Snowflake link '{link.name}' uses file path '{link.path}'. Table links only.")
                    continue

                cols = ", ".join(link.columns) if link.columns else "*"
                cursor.execute(
                    f"CREATE OR REPLACE TEMP VIEW {link.name} AS SELECT {cols} FROM {_table_name(table_name)}"
                )
        finally:
            cursor.close()

    def _upload_frame(self, conn, frame: Any) -> str:
        """Load a pandas frame into a temporary table and return its name.

        Identifiers unquoted, so columns resolve the way every other Snowflake table here does
        (case-insensitively, stored upper case)."""
        from snowflake.connector.pandas_tools import write_pandas

        name = self._temp_name("SRC")
        ok, _, rows, _ = write_pandas(
            conn,
            frame,
            name,
            auto_create_table=True,
            table_type="temporary",
            quote_identifiers=False,
            use_logical_type=True,
        )
        if not ok:
            raise RuntimeError(f"Snowflake: could not load the source frame into {name}.")
        logger.info(f"Snowflake: loaded {rows:,} source rows from a frame into {name}.")
        return name

    def _temp_name(self, label: str) -> str:
        """
        Create a unique temp table name.

        Args:
            label: Label suffix.

        Returns:
            Temp table name.
        """
        token = uuid.uuid4().hex[:8]
        return f"LG_{label}_{token}".upper()

    def _execute(self, conn, sql: str) -> None:
        """
        Execute a SQL statement.

        Args:
            conn: Snowflake connection.
            sql: SQL to execute.
        """
        cursor = conn.cursor()
        try:
            cursor.execute(sql)
        finally:
            cursor.close()

    def _to_snowflake(self, sql: str, *, fragment: bool = False) -> str:
        """Contract SQL (Spark's dialect) as Snowflake SQL (``snowflake_sql``). SQL that does not
        read as Spark, or holds a construct the translator cannot express, is sent as written:
        it may already be Snowflake SQL. Call once, where the SQL is sent: never on its output."""
        if not sql:
            return sql
        from lakelogic.engines.snowflake_sql import to_snowflake

        out = to_snowflake(sql, fragment=fragment, upper_quoted=not _preserve_case())
        return sql if out is None else out

    def _rule_as_snowflake(self, rule: Any, *, fragment: bool = False) -> str:
        """A rule's SQL as Snowflake runs it. A rule Core built is already Snowflake SQL. Read as
        Spark, its ``"NAME"`` is a piece of text and not a column, so "must not be empty" always
        passed and "allowed values" refused every row (found 2026-12-30)."""
        return rule.sql if self._is_built_rule(rule) else self._to_snowflake(rule.sql, fragment=fragment)

    def _regex_sql(self, field: str, pattern: str) -> str:
        """As a written ``RLIKE``: found anywhere in the text. ``REGEXP_LIKE`` needs the whole text."""
        return f"REGEXP_INSTR({self._quote_ident(field)}, {spark_literal(pattern)}) > 0"

    def _quote_ident(self, name: str) -> str:
        """
        Quote an identifier for Snowflake SQL.

        Args:
            name: Raw identifier.

        Returns:
            Quoted identifier.
        """
        text = str(name)
        if text.startswith('"') and text.endswith('"'):
            return text
        text = _fold(text)
        escaped = text.replace('"', '""')
        return '"' + escaped + '"'

    def _quote_qualified(self, name: str) -> str:
        """
        Quote a dotted identifier (schema.table) for Snowflake.
        """
        text = str(name)
        if '"' in text:
            return text
        return ".".join(self._quote_ident(part) for part in text.split("."))

    def _qualify(self, alias: str, name: str) -> str:
        """Build a qualified identifier (alias + column)."""
        return f"{alias}.{self._quote_ident(name)}"

    def _sql_mentions(self, name: str) -> bool:
        """Whether any SQL the contract carries (a ``sql`` or ``query`` value anywhere in it,
        e.g. transformations and rules) refers to ``name``. When in doubt: yes."""
        try:
            doc = self.contract.model_dump()
        except Exception:  # noqa: BLE001
            return True
        pattern = re.compile("\\b" + re.escape(name) + "\\b", re.IGNORECASE)

        def walk(node: Any) -> bool:
            if isinstance(node, dict):
                return any(
                    (k in ("sql", "query") and isinstance(v, str) and pattern.search(v)) or walk(v)
                    for k, v in node.items()
                )
            if isinstance(node, list):
                return any(walk(v) for v in node)
            return False

        return walk(doc)

    def _create_source_alias(self, conn, table_name: str) -> None:
        """
        Create/replace the source view for SQL transformations.

        Args:
            conn: Snowflake connection.
            table_name: Table to expose as `source`.
        """
        self._execute(conn, f"CREATE OR REPLACE TEMP VIEW source AS SELECT * FROM {table_name}")
        # The dataset-named view only when the contract's SQL names the dataset: otherwise it
        # was a statement per contract spent on a view nothing read (2026-11-02).
        if self.contract.dataset and self._sql_mentions(self.contract.dataset):
            self._execute(
                conn,
                f"CREATE OR REPLACE TEMP VIEW {self.contract.dataset} AS SELECT * FROM {table_name}",
            )

    def _apply_transformations(self, conn, table_name: str, phase: str) -> str:
        """
        Apply contract transformations for the given phase.

        Args:
            conn: Snowflake connection.
            table_name: Current table name.
            phase: "pre" or "post".

        Returns:
            New table name after transformations.
        """
        current = table_name
        idx = 0
        for trans in self.contract.transformations:
            trans_phase = (trans.phase or "post").lower()
            if phase == "pre" and trans_phase != "pre":
                continue
            if phase == "post" and trans_phase == "pre":
                continue

            if trans.sql:
                self._create_source_alias(conn, current)
                step = self._temp_name(f"{phase}_sql_{idx}")
                self._execute(conn, f"CREATE OR REPLACE TEMP TABLE {step} AS {self._to_snowflake(trans.sql)}")
                current = step
                idx += 1
                continue

            columns = self._get_columns(conn, current)
            sql = self._structured_to_sql(trans, columns)
            if sql:
                self._create_source_alias(conn, current)
                step = self._temp_name(f"{phase}_struct_{idx}")
                self._execute(conn, f"CREATE OR REPLACE TEMP TABLE {step} AS {sql}")
                current = step
                idx += 1

        return current

    def _structured_to_sql(self, trans, columns: Optional[List[str]] = None) -> Optional[str]:
        """
        Convert a structured transformation into SQL.

        Args:
            trans: Transformation object.
            columns: Current column names.

        Returns:
            SQL string or None.
        """
        columns = columns or []

        def select_with_replacements(replacements: Dict[str, str], extra_exprs: Optional[List[str]] = None) -> str:
            exprs: List[str] = []
            for col in columns:
                qcol = self._quote_ident(col)
                if col in replacements:
                    exprs.append(f"{replacements[col]} AS {qcol}")
                else:
                    exprs.append(qcol)
            if extra_exprs:
                exprs.extend(extra_exprs)
            return f"SELECT {', '.join(exprs)} FROM source"

        if trans.rename:
            if not columns and self.contract.model:
                columns = [f.name for f in self.contract.model.fields]
            if not columns:
                logger.warning("Rename transformation skipped; could not resolve columns.")
                return None
            rename_pairs = trans.rename.iter_pairs()
            if not rename_pairs:
                return None
            rename_map = dict(rename_pairs)
            for src in rename_map:
                if src not in columns:
                    logger.warning(f"Rename transformation skipped; column not found: {src}")
            dest_set = set(rename_map.values())
            select_exprs: List[str] = []
            for col in columns:
                if col in rename_map:
                    select_exprs.append(f"{self._quote_ident(col)} AS {self._quote_ident(rename_map[col])}")
                elif col in dest_set and col not in rename_map:
                    continue
                else:
                    select_exprs.append(self._quote_ident(col))
            return f"SELECT {', '.join(select_exprs)} FROM source"

        if trans.select:
            return f"SELECT {', '.join(self._quote_ident(col) for col in trans.select.columns)} FROM source"

        if trans.drop:
            if not columns:
                logger.warning("Drop transformation skipped; could not resolve columns.")
                return None
            keep = [col for col in columns if col not in set(trans.drop.columns)]
            if not keep:
                logger.warning("Drop transformation skipped; empty column set.")
                return None
            return f"SELECT {', '.join(self._quote_ident(col) for col in keep)} FROM source"

        if trans.cast:
            replacements: Dict[str, str] = {}
            for col, dtype in trans.cast.columns.items():
                target_type = self._to_snowflake_type(dtype)
                # Route through TO_VARCHAR — Snowflake TRY_CAST rejects non-string sources.
                replacements[col] = f"TRY_CAST(TO_VARCHAR({self._quote_ident(col)}) AS {target_type})"
            return select_with_replacements(replacements)

        if trans.trim:
            replacements = {}
            for field in trans.trim.fields:
                qfield = self._quote_ident(field)
                if trans.trim.side == "left":
                    replacements[field] = f"LTRIM({qfield})"
                elif trans.trim.side == "right":
                    replacements[field] = f"RTRIM({qfield})"
                else:
                    replacements[field] = f"TRIM({qfield})"
            return select_with_replacements(replacements)

        if trans.lower:
            replacements = {field: f"LOWER({self._quote_ident(field)})" for field in trans.lower.fields}
            return select_with_replacements(replacements)

        if trans.upper:
            replacements = {field: f"UPPER({self._quote_ident(field)})" for field in trans.upper.fields}
            return select_with_replacements(replacements)

        if trans.coalesce:
            sources = trans.coalesce.sources or []
            if not sources:
                sources = [trans.coalesce.field]
            parts = ", ".join(self._quote_ident(part) for part in sources)
            default_part = ""
            if trans.coalesce.default is not None:
                default_part = ", " + self._format_literal(trans.coalesce.default)
            expr = f"COALESCE({parts}{default_part})"
            output = trans.coalesce.output or trans.coalesce.field
            extra_exprs = [f"{expr} AS {self._quote_ident(output)}"]
            replacements: Dict[str, str] = {}
            if output in columns:
                replacements[output] = expr
                extra_exprs = None
            return select_with_replacements(replacements, extra_exprs)

        if trans.split:
            output = trans.split.output or trans.split.field
            expr = f"SPLIT({self._quote_ident(trans.split.field)}, {self._format_literal(trans.split.delimiter)})"
            replacements: Dict[str, str] = {}
            extra_exprs = [f"{expr} AS {self._quote_ident(output)}"]
            if output in columns:
                replacements[output] = expr
                extra_exprs = None
            return select_with_replacements(replacements, extra_exprs)

        if trans.explode:
            output = trans.explode.output or trans.explode.field
            if not columns:
                logger.warning("Explode transformation skipped; could not resolve columns.")
                return None
            select_cols = [f"src.{self._quote_ident(col)}" for col in columns if col != output]
            if output == trans.explode.field:
                select_cols = [f"src.{self._quote_ident(col)}" for col in columns if col != trans.explode.field]
            select_exprs = select_cols + [f"f.value AS {self._quote_ident(output)}"]
            return (
                f"SELECT {', '.join(select_exprs)} "
                f"FROM source src, LATERAL FLATTEN(input => src.{self._quote_ident(trans.explode.field)}) f"
            )

        if trans.map_values:
            field = trans.map_values.field
            qfield = self._quote_ident(field)
            mapping = trans.map_values.mapping or {}
            if not mapping:
                return None
            cases = []
            for key, value in mapping.items():
                cases.append(f"WHEN {qfield} = {self._format_literal(key)} THEN {self._format_literal(value)}")
            default_expr = (
                self._format_literal(trans.map_values.default) if trans.map_values.default is not None else qfield
            )
            case_expr = f"CASE {' '.join(cases)} ELSE {default_expr} END"
            output = trans.map_values.output or field
            replacements = {}
            extra_exprs = [f"{case_expr} AS {self._quote_ident(output)}"]
            if output in columns:
                replacements[output] = case_expr
                extra_exprs = None
            return select_with_replacements(replacements, extra_exprs)

        if trans.pivot:
            return self._build_pivot_sql(trans.pivot, source_table="source")

        if trans.unpivot:
            return self._build_unpivot_sql(trans.unpivot, source_table="source")

        if trans.filter:
            return f"SELECT * FROM source WHERE {self._to_snowflake(trans.filter.sql, fragment=True)}"

        if trans.deduplicate:
            on_cols = ", ".join(self._quote_ident(col) for col in trans.deduplicate.on)
            # A blank key (any key column null) is never a duplicate of another blank
            # key: rank 1 for every such row, so none is collapsed. `blank_keys`
            # decides their fate as a row rule (base._blank_dedup_key_rules).
            blank = self._blank_key_predicate_sql(list(trans.deduplicate.on))
            order_clause = ""
            if trans.deduplicate.sort_by:
                cols = ", ".join(self._quote_ident(col) for col in trans.deduplicate.sort_by)
                order_clause = f"ORDER BY {cols} {trans.deduplicate.order}"
            return f"""
            SELECT * FROM (
              SELECT *, CASE WHEN {blank} THEN 1
                ELSE ROW_NUMBER() OVER(PARTITION BY {on_cols} {order_clause}) END AS _rn
              FROM source
            ) WHERE _rn = 1
            """

        if trans.derive:
            expr = self._to_snowflake(trans.derive.sql, fragment=True)
            field_q = self._quote_ident(trans.derive.field)
            # Deriving a column that already exists replaces it (Spark's withColumn); a plain
            # "SELECT *, expr AS col" fails on Snowflake with "duplicate column name".
            if any(str(c).lower() == trans.derive.field.lower() for c in columns):
                return f"SELECT * REPLACE (({expr}) AS {field_q}) FROM source"
            return f"SELECT *, ({expr}) AS {field_q} FROM source"

        if trans.lookup:
            value_expr = f"ref.{self._quote_ident(trans.lookup.value)}"
            if trans.lookup.default_value is not None:
                default_val = self._format_literal(trans.lookup.default_value)
                value_expr = f"COALESCE(ref.{self._quote_ident(trans.lookup.value)}, {default_val})"
            ref_q = self._quote_qualified(trans.lookup.reference)
            on_q = self._quote_ident(trans.lookup.on)
            key_q = self._quote_ident(trans.lookup.key)
            return f"""
            SELECT src.*, {value_expr} AS {self._quote_ident(trans.lookup.field)}
            FROM source src
            LEFT JOIN {ref_q} ref ON src.{on_q} = ref.{key_q}
            """

        if trans.join:
            join_type = (trans.join.type or "left").upper()
            if join_type == "FULL":
                join_type = "FULL OUTER"
            select_fields = ["src.*"]
            for field in trans.join.fields:
                alias = f"{trans.join.prefix}{field}" if trans.join.prefix else field
                default = trans.join.defaults.get(field) if trans.join.defaults else None
                if default is not None:
                    coalesce_val = self._format_literal(default)
                    expr = f"COALESCE(ref.{self._quote_ident(field)}, {coalesce_val}) AS {self._quote_ident(alias)}"
                else:
                    expr = f"ref.{self._quote_ident(field)} AS {self._quote_ident(alias)}"
                select_fields.append(expr)
            ref_q = self._quote_qualified(trans.join.reference)
            on_q = self._quote_ident(trans.join.on)
            key_q = self._quote_ident(trans.join.key)
            return f"""
            SELECT {", ".join(select_fields)}
            FROM source src
            {join_type} JOIN {ref_q} ref ON src.{on_q} = ref.{key_q}
            """

        return None

    def _get_columns(self, conn, table_name: str) -> List[str]:
        """
        Fetch column names for a table.

        Args:
            conn: Snowflake connection.
            table_name: Table name.

        Returns:
            List of column names.
        """
        cursor = conn.cursor()
        try:
            cursor.execute(f"SELECT * FROM {table_name} LIMIT 0")
            return [_unfold(desc[0]) for desc in cursor.description] if cursor.description else []
        finally:
            cursor.close()

    def _to_snowflake_type(self, type_name: str) -> str:
        """
        Map contract types to Snowflake SQL types.

        Args:
            type_name: Logical type name.

        Returns:
            Snowflake SQL type.
        """
        type_name = (type_name or "").lower().strip()
        # One registry (lakelogic.core.types), shared with the DDL that CREATEs
        # the column, so this cast cannot disagree with it about the stored type.
        mapping = _types.as_cast_map("snowflake")
        return mapping.get(type_name, "VARCHAR")

    def _apply_schema(self, conn, table_name: str) -> Tuple[str, List[str]]:
        """
        Apply schema casts and drift handling.

        Args:
            conn: Snowflake connection.
            table_name: Current table.

        Returns:
            Tuple of (schema_table, schema_errors).
        """
        if not self.contract.model or not self.contract.model.fields:
            return table_name, []

        existing_cols = set(self._get_columns(conn, table_name))
        expected_fields = [f.name for f in self.contract.model.fields]
        expected = set(expected_fields)

        missing = expected - existing_cols
        unknown = existing_cols - expected
        system_cols = {c for c in unknown if c.startswith("_lakelogic_") or c in CARRIED_MARKERS}
        unknown = unknown - system_cols - self._lineage_columns()

        server = self.contract.server
        from lakelogic.core.models import SchemaPolicy as _SP

        _sp_defaults = _SP()
        evolution = _sp_defaults.evolution
        policy = _sp_defaults.unknown_fields
        cast_to_string = False

        if server and server.mode == "ingest":
            cast_to_string = bool(server.cast_to_string)
            if server.schema_policy:
                evolution = (server.schema_policy.evolution or _sp_defaults.evolution).lower()
                policy = (server.schema_policy.unknown_fields or _sp_defaults.unknown_fields).lower()

        select_exprs = []
        for field in self.contract.model.fields:
            target_type = "VARCHAR" if cast_to_string else self._to_snowflake_type(field.type)
            if field.name in existing_cols:
                qfield = self._quote_ident(field.name)
                # Snowflake's TRY_CAST only accepts VARCHAR/VARIANT sources — a numeric
                # or datetime source (e.g. an aggregated Gold column) raises "TRY_CAST
                # cannot be used with arguments of types ...". Route through TO_VARCHAR so
                # any source type is valid; null-on-failure (quarantine) semantics are kept.
                select_exprs.append(f"TRY_CAST(TO_VARCHAR({qfield}) AS {target_type}) AS {qfield}")
            else:
                qfield = self._quote_ident(field.name)
                select_exprs.append(f"CAST(NULL AS {target_type}) AS {qfield}")

        if policy in ["allow", "quarantine"] and unknown:
            if cast_to_string:
                select_exprs.extend(
                    [
                        f"TRY_CAST({self._quote_ident(col)} AS VARCHAR) AS {self._quote_ident(col)}"
                        for col in sorted(unknown)
                    ]
                )
            else:
                select_exprs.extend([self._quote_ident(col) for col in sorted(unknown)])

        # The engine's own columns (`_lakelogic_processed_at`, run id, ...) are not the contract's
        # to declare, and not drift — but they ride through, as on Spark. Dropping them here broke
        # every deduplicate that sorts by the load time (Snowflake live run, 2026-10-18).
        select_exprs.extend(self._quote_ident(col) for col in sorted(system_cols))

        schema_table = self._temp_name("schema")
        self._execute(
            conn,
            f"CREATE OR REPLACE TEMP TABLE {schema_table} AS SELECT {', '.join(select_exprs)} FROM {table_name}",
        )

        # ── Detect post-phase SQL transforms that reshape columns ────────────
        _has_post_sql = False
        if self.contract.transformations:
            for _t in self.contract.transformations:
                _phase = (getattr(_t, "phase", None) or "post").lower()
                if _phase == "post" and getattr(_t, "sql", None):
                    _has_post_sql = True
                    break

        schema_errors = []
        # Materializer-injected columns (SCD2 mechanics, SCD1 surrogate key) are not missing.
        missing = set(missing) - self._scd2_injected_columns()
        if evolution == "strict" and missing and not _has_post_sql:
            schema_errors.append(f"Missing fields: {', '.join(sorted(missing))}")
        if policy == "quarantine" and unknown and not _has_post_sql:
            schema_errors.append(f"Unknown fields present: {', '.join(sorted(unknown))}")

        self.schema_drift = {
            "missing_fields": sorted(missing),
            "unknown_fields": sorted(unknown),
            "policy": policy,
            "evolution": evolution or "",
        }

        return schema_table, schema_errors

    def _apply_row_rules(self, conn, table_name: str, schema_errors: List[str]) -> str:
        """
        Apply row-level rules and produce error arrays.

        Args:
            conn: Snowflake connection.
            table_name: Current table.
            schema_errors: Schema error messages.

        Returns:
            Eval table name.
        """
        row_rules = self.get_row_rules()
        error_exprs = []
        category_exprs = []

        for err in schema_errors:
            safe = err.replace("'", "''")
            error_exprs.append(f"IFF(TRUE, '{safe}', NULL)")
            category_exprs.append("IFF(TRUE, 'schema', NULL)")

        for rule in row_rules:
            # Snowflake reads a backslash in text as an escape, as Spark does.
            err = f"Rule failed: {plain_text(rule.name)} ({rule.sql})".replace("\\", "\\\\").replace("'", "''")
            cond = f"NOT COALESCE(({self._rule_as_snowflake(rule, fragment=True)}), FALSE)"
            error_exprs.append(f"IFF({cond}, '{err}', NULL)")
            cat = runtime_category(rule).replace("'", "''")
            category_exprs.append(f"IFF({cond}, '{cat}', NULL)")

        error_expr = "ARRAY_CONSTRUCT_COMPACT(" + ", ".join(error_exprs) + ")" if error_exprs else "ARRAY_CONSTRUCT()"
        category_expr = (
            "ARRAY_CONSTRUCT_COMPACT(" + ", ".join(category_exprs) + ")" if category_exprs else "ARRAY_CONSTRUCT()"
        )

        eval_table = self._temp_name("eval")
        self._execute(
            conn,
            f"""
            CREATE OR REPLACE TEMP TABLE {eval_table} AS
            SELECT *, {error_expr} AS {self.ERROR_COLUMN}, {category_expr} AS {self.CATEGORY_COLUMN}
            FROM {table_name}
            """,
        )
        return eval_table

    def _split_good_bad(self, conn, eval_table: str) -> Tuple[str, str]:
        """
        Split eval table into good and bad tables.

        Args:
            conn: Snowflake connection.
            eval_table: Eval table name.

        Returns:
            Tuple of (good_table, bad_table).
        """
        good_table = self._temp_name("good")
        bad_table = self._temp_name("bad")

        self._execute(
            conn,
            f"""
            CREATE OR REPLACE TEMP TABLE {bad_table} AS
            SELECT *, 'active' AS quarantine_state, FALSE AS quarantine_reprocessed
            FROM {eval_table}
            WHERE ARRAY_SIZE({self.ERROR_COLUMN}) > 0
            """,
        )
        self._execute(
            conn,
            f"""
            CREATE OR REPLACE TEMP TABLE {good_table} AS
            SELECT * EXCLUDE ({self.ERROR_COLUMN}, {self.CATEGORY_COLUMN})
            FROM {eval_table}
            WHERE ARRAY_SIZE({self.ERROR_COLUMN}) = 0
            """,
        )
        return good_table, bad_table

    def _run_dataset_rules(self, conn, table_name: str) -> None:
        """
        Execute dataset-level quality rules.

        Args:
            conn: Snowflake connection.
            table_name: Good table name.
        """
        rules = self.get_dataset_rules()
        if not rules:
            return

        view = self.contract.dataset or "source"
        self._execute(conn, f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {table_name}")
        cursor = conn.cursor()
        try:
            for rule in rules:
                # `{dataset}` / `{source}` name the table under test, as on every other engine;
                # unreplaced, Snowflake fails at the brace (live run 2026-10-18: "unexpected
                # 'dataset'" on every fact with an orphan-key rule).
                _rule_sql = rule.sql.replace("{dataset}", view).replace("{source}", view)
                if not self._is_built_rule(rule):
                    _rule_sql = self._to_snowflake(_rule_sql)
                cursor.execute(_rule_sql)
                val = cursor.fetchone()[0] if cursor.rowcount != 0 else None

                passed, expected = dataset_rule_verdict(
                    rule,
                    val,
                    lambda: null_means_no_rows(
                        _rule_sql, lambda q: (cursor.execute(q), cursor.fetchone()[0])[1], dialect="snowflake"
                    ),
                )

                self.dataset_rule_results.append(
                    {
                        "name": rule.name,
                        "value": f"{val} {expected}".strip(),
                        "passed": passed,
                        "description": rule.description,
                    }
                )
        finally:
            cursor.close()

    def _fetch_dataframe(self, conn, table_name: str):
        """
        Fetch a table into a pandas DataFrame.

        Args:
            conn: Snowflake connection.
            table_name: Table name.

        Returns:
            pandas.DataFrame
        """
        cursor = conn.cursor()
        try:
            # Count first. Every stage before this ran inside Snowflake; this line is
            # where the result leaves the warehouse and becomes bounded by driver RAM.
            # Counting first means the warning arrives BEFORE the fetch that would
            # fail, not after — a warning printed only on success would be silent in
            # exactly the case it exists for.
            try:
                rows = cursor.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            except Exception:  # never let the advisory break a working run
                rows = None

            threshold = int(os.getenv("LAKELOGIC_SNOWFLAKE_FETCH_WARN_ROWS", self.FETCH_WARN_ROWS))
            if rows is not None and rows > threshold:
                logger.warning(
                    f"Snowflake: pulling {rows:,} rows from {table_name} into pandas "
                    f"(fetch_pandas_all) — the whole result crosses the network and must "
                    f"fit in this process's memory. The contract itself ran entirely in "
                    f"Snowflake; only this fetch is client-side. To keep the data in the "
                    f"warehouse, share your connection "
                    f"(SnowflakeAdapter.set_shared_connection(conn)) and read the result "
                    f"server-side from adapter.good_table / adapter.bad_table, e.g. "
                    f"CREATE TABLE <target> AS SELECT * FROM {table_name}. "
                    f"Threshold: LAKELOGIC_SNOWFLAKE_FETCH_WARN_ROWS (currently {threshold:,})."
                )

            cursor.execute(f"SELECT * FROM {table_name}")
            df = cursor.fetch_pandas_all()
            # Back to the contract's spelling (see `_fold`); write it back UNQUOTED so it folds again.
            df.columns = [_unfold(str(c)) for c in df.columns]
            return df
        finally:
            cursor.close()
