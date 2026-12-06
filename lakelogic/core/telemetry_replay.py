"""Replay run telemetry from the run-log table to the LakeLogic platform.

Every run writes one row per contract to the run-log table (``metadata.run_log_table``). The send
to the platform is separate and can fail: the platform was down, telemetry was misconfigured, or
the platform was connected after months of runs. The table is the record, so the platform is
filled from it:

1. list the run ids in the table within the history window (default 30 days) for this
   environment, applying the same environment / layer / status filters as a live send;
2. ask the platform which of them it lacks (``POST /run-logs/missing``);
3. send the missing runs (``POST /run-logs/ingest/batch``), built by the same
   :func:`~lakelogic.core.run_log.build_observatory_payload` as a live send.

Two entry points:

* :func:`catch_up_once` runs after a run's own send, once per process, bounded by a row and time
  budget, so it never adds more than a few seconds to a pipeline;
* :func:`backfill` imports a whole window on demand (first connection, long outage). Also
  ``lakelogic observatory backfill``.

The platform stores imported runs as history: they never open incidents or notify, except a
contract's newest run, which is its current state. Never raises: telemetry must never break a run.

Config, all optional, under ``observatory.replay``::

    observatory:
      replay:
        enabled: true      # default true
        window_days: 30
        max_rows: 200      # per catch-up
        max_seconds: 10    # per catch-up

Readers: Spark (Databricks, Fabric, Dataproc, Glue), DuckDB, SQLite and Delta (deltalake). Other
run-log backends skip the replay and say so once.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from loguru import logger

DEFAULT_WINDOW_DAYS = 30
#: The automatic catch-up only covers recent outages, so it reads 2 days, not 30: a smaller query
#: on every run. First connection and long outages use ``backfill`` with the full window.
CATCH_UP_WINDOW_DAYS = 2
CATCH_UP_MAX_ROWS = 200
CATCH_UP_MAX_SECONDS = 10.0
BATCH_SIZE = 200  # the platform's per-batch cap
MISSING_CHUNK = 1000  # the platform's per-question cap
HTTP_TIMEOUT = 5.0

#: (endpoint, environment, table) already caught up in this process.
_done: set = set()

#: The run-log table columns a replay reads (the rest of the report lives in report_json).
_COLUMNS = (
    "run_id",
    "pipeline_run_id",
    "timestamp",
    "start_time",
    "end_time",
    "run_duration_seconds",
    "engine",
    "contract",
    "contract_version",
    "stage",
    "dataset",
    "domain",
    "system",
    "environment",
    "data_layer",
    "status",
    "error_message",
    "error_traceback",
    "lakelogic_version",
    "source_path",
    "counts_source",
    "counts_total",
    "counts_good",
    "counts_quarantined",
    "counts_dropped",
    "counts_deduplicated",
    "counts_filtered",
    "estimated_cost",
    "cost_currency",
    "cost_confidence",
    "slo_json",
    "report_json",
)

_STATUS_ALIASES = {"succeeded": "success", "succeed": "success"}


# ── endpoints ────────────────────────────────────────────────────────────────


def _base(endpoint: Optional[str]) -> Optional[str]:
    """``…/operations/run-logs`` from the ingest endpoint, or None when it is not the platform's."""
    if not endpoint:
        return None
    ep = endpoint.rstrip("/")
    return ep[: -len("/ingest")] if ep.endswith("/run-logs/ingest") else None


# ── rows → reports ───────────────────────────────────────────────────────────


def report_from_row(row: Dict[str, Any]) -> Dict[str, Any]:
    """The run report a run-log row was written from: its columns plus ``report_json``."""
    report: Dict[str, Any] = {}
    extra = row.get("report_json")
    if isinstance(extra, str) and extra:
        try:
            extra = json.loads(extra)
        except ValueError:
            extra = None
    if isinstance(extra, dict):
        report.update(extra)
    report.update({k: v for k, v in row.items() if k != "report_json" and v is not None})
    counts = dict(report.get("counts") or {}) if isinstance(report.get("counts"), dict) else {}
    for col, key in (
        ("counts_source", "source"),
        ("counts_total", "total"),
        ("counts_good", "good"),
        ("counts_quarantined", "quarantined"),
        ("counts_deduplicated", "deduplicated"),
        ("counts_filtered", "filtered"),
        ("counts_dropped", "pre_transform_dropped"),
    ):
        if row.get(col) is not None:
            counts.setdefault(key, int(row[col]))
    report["counts"] = counts
    return report


def _status(row: Dict[str, Any]) -> str:
    s = str(row.get("status") or "unknown").lower()
    return _STATUS_ALIASES.get(s, s)


def eligible(row: Dict[str, Any], cfg: Dict[str, Any]) -> bool:
    """The live send's filters: environments, layers, emit_on."""
    envs = cfg.get("environments") or []
    layers = cfg.get("layers") or []
    emit_on = [e.lower() for e in cfg.get("emit_on", ["success", "partial", "failed"])]
    return (
        (not envs or row.get("environment") in envs)
        and (not layers or row.get("data_layer") in layers)
        and _status(row) in emit_on
    )


# ── reading the run-log table ────────────────────────────────────────────────


def _since(days: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S")


def _rows_spark(table: str, environment: str, since: str) -> List[Dict[str, Any]]:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.getOrCreate()
    df = spark.table(table)
    cols = [c for c in _COLUMNS if c in df.columns]
    df = df.where((F.col("environment") == environment) & (F.coalesce(F.col("end_time"), F.col("start_time")) >= since))
    return [r.asDict() for r in df.select(*cols).collect()]


def _rows_sql(con: Any, table: str, environment: str, since: str, cols: Iterable[str]) -> List[Dict[str, Any]]:
    cols = list(cols)
    cur = con.execute(
        f"SELECT {', '.join(cols)} FROM {table} WHERE environment = ? AND COALESCE(end_time, start_time) >= ?",
        [environment, since],
    )
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _rows_duckdb(table: str, db_path: str, environment: str, since: str) -> List[Dict[str, Any]]:
    import duckdb

    if not Path(db_path).exists():
        return []
    con = duckdb.connect(database=str(db_path), read_only=True)
    try:
        present = {r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()}
        return _rows_sql(con, table, environment, since, [c for c in _COLUMNS if c in present])
    finally:
        con.close()


def _rows_sqlite(table: str, db_path: str, environment: str, since: str) -> List[Dict[str, Any]]:
    import sqlite3

    if not Path(db_path).exists():
        return []
    con = sqlite3.connect(str(db_path))
    try:
        present = {r[1] for r in con.execute(f"PRAGMA table_info({table})").fetchall()}
        return _rows_sql(con, table, environment, since, [c for c in _COLUMNS if c in present])
    finally:
        con.close()


def _rows_delta(path: str, environment: str, since: str) -> List[Dict[str, Any]]:
    from deltalake import DeltaTable

    from lakelogic.core.run_log import _build_cloud_opts, _is_cloud_path

    opts = _build_cloud_opts(path) if _is_cloud_path(path) else None
    data = DeltaTable(path, storage_options=opts).to_pyarrow_table().to_pylist()
    return [
        {k: r.get(k) for k in _COLUMNS if k in r}
        for r in data
        if r.get("environment") == environment and str(r.get("end_time") or r.get("start_time") or "") >= since
    ]


def run_log_source(contract: Any, engine_name: Optional[str]) -> Optional[Tuple[str, str, Optional[str]]]:
    """``(backend, table, database)`` of a contract's run-log table, as the writer resolves it."""
    from lakelogic.core.run_log import _mn_db, _prepare_table_name, _resolve_path

    meta = getattr(contract, "metadata", None) or {}
    table = meta.get("run_log_table")
    if not table:
        return None
    backend = (meta.get("run_log_backend") or "").lower() or ("spark" if engine_name == "spark" else "delta")
    db = None
    if backend in ("duckdb", "sqlite"):
        db = str(_resolve_path(str(meta.get("run_log_database") or _mn_db("run_log", backend)), None))
    if backend != "delta":
        table = _prepare_table_name(table, backend)
    return backend, table, db


def read_rows(
    backend: str, table: str, environment: str, *, since_days: int = DEFAULT_WINDOW_DAYS, database: Optional[str] = None
) -> Optional[List[Dict[str, Any]]]:
    """Run-log rows for ``environment`` within the window, or None when the backend has no reader."""
    since = _since(since_days)
    if backend == "spark":
        return _rows_spark(table, environment, since)
    if backend == "duckdb":
        return _rows_duckdb(table, database or "", environment, since)
    if backend == "sqlite":
        return _rows_sqlite(table, database or "", environment, since)
    if backend == "delta":
        return _rows_delta(table, environment, since)
    return None


# ── talking to the platform ──────────────────────────────────────────────────


def _post(url: str, body: Dict[str, Any], headers: Dict[str, str], timeout: float) -> Optional[Dict[str, Any]]:
    import requests

    resp = requests.post(url, json=body, headers=headers, timeout=timeout)
    if resp.status_code >= 300:
        logger.warning(f"📡 Replay: {url.rsplit('/', 1)[-1]} returned HTTP {resp.status_code}: {resp.text[:200]}")
        return None
    return resp.json()


def replay_rows(
    rows: List[Dict[str, Any]],
    cfg: Dict[str, Any],
    endpoint: str,
    headers: Dict[str, str],
    environment: str,
    *,
    max_rows: Optional[int] = None,
    max_seconds: Optional[float] = None,
    post: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    history_only: bool = False,
) -> Dict[str, int]:
    """Send the rows the platform lacks, oldest first. Returns what happened."""
    from lakelogic.core.run_log import build_observatory_payload

    post = post or _post
    base = _base(endpoint)
    result = {"listed": 0, "missing": 0, "sent": 0, "current": 0, "duplicates": 0, "left": 0}
    if not base:
        return result
    started = time.monotonic()

    def over_time() -> bool:
        return max_seconds is not None and time.monotonic() - started > max_seconds

    by_id = {str(r["run_id"]): r for r in rows if r.get("run_id") and eligible(r, cfg)}
    result["listed"] = len(by_id)
    ids = list(by_id)
    missing: List[str] = []
    for i in range(0, len(ids), MISSING_CHUNK):
        if over_time():
            break
        answer = post(
            f"{base}/missing",
            {"environment": environment, "run_ids": ids[i : i + MISSING_CHUNK]},
            headers,
            HTTP_TIMEOUT,
        )
        if answer is None:
            return result
        missing.extend(answer.get("missing") or [])
    result["missing"] = len(missing)

    todo = sorted(
        (by_id[i] for i in missing if i in by_id), key=lambda r: str(r.get("end_time") or r.get("start_time") or "")
    )
    if max_rows is not None:
        result["left"] = max(0, len(todo) - max_rows)
        todo = todo[:max_rows]
    for i in range(0, len(todo), BATCH_SIZE):
        if over_time():
            result["left"] += len(todo) - i
            break
        chunk = todo[i : i + BATCH_SIZE]
        payloads = [build_observatory_payload(report_from_row(r), None, _status(r), cfg) for r in chunk]
        answer = post(
            f"{base}/ingest/batch", {"runs": payloads, "history_only": history_only}, headers, HTTP_TIMEOUT * 3
        )
        if answer is None:
            result["left"] += len(todo) - i
            break
        result["sent"] += answer.get("imported", 0) + answer.get("current", 0)
        result["current"] += answer.get("current", 0)
        result["duplicates"] += answer.get("duplicates", 0)
    return result


def _replay_cfg(cfg: Dict[str, Any]) -> Dict[str, Any]:
    r = cfg.get("replay")
    return r if isinstance(r, dict) else {}


def catch_up_once(
    contract: Any,
    engine_name: Optional[str],
    cfg: Dict[str, Any],
    endpoint: str,
    headers: Dict[str, str],
    environment: str,
) -> None:
    """After a run's own send: send what the platform lacks, once per process, within budget."""
    try:
        rc = _replay_cfg(cfg)
        if rc.get("enabled") is False or not _base(endpoint):
            return
        started = time.monotonic()
        source = run_log_source(contract, engine_name)
        if not source:
            return
        backend, table, db = source
        key = (endpoint, environment, table)
        if key in _done:
            return
        _done.add(key)
        rows = read_rows(
            backend, table, environment, since_days=int(rc.get("window_days", CATCH_UP_WINDOW_DAYS)), database=db
        )
        if rows is None:
            logger.info(f"📡 Replay: no reader for run-log backend '{backend}'; skipped.")
            return
        r = replay_rows(
            rows,
            cfg,
            endpoint,
            headers,
            environment,
            max_rows=int(rc.get("max_rows", CATCH_UP_MAX_ROWS)),
            max_seconds=float(rc.get("max_seconds", CATCH_UP_MAX_SECONDS)),
            # This run is reporting the current state of every contract it runs, a moment from
            # now. Anything caught up here is therefore history: treating it as current opened a
            # second incident for the same rule beside the live run's (LakeRide, 2026-12-05).
            history_only=True,
        )
        logger.info(
            f"📡 Replay: checked {r['listed']} runs, sent {r['sent']} of {r['missing']} missing"
            + (f", {r['left']} left for the next run" if r["left"] else "")
            + f" ({time.monotonic() - started:.1f}s)."
        )
    except Exception as exc:  # never break a run over telemetry
        logger.warning(f"📡 Replay skipped: {exc}")


def backfill(
    *,
    backend: str,
    table: str,
    environment: str,
    endpoint: Optional[str] = None,
    api_key: Optional[str] = None,
    since_days: int = DEFAULT_WINDOW_DAYS,
    database: Optional[str] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> Dict[str, int]:
    """Import every run in the window the platform lacks. Endpoint and key default to
    ``LAKELOGIC_CLOUD_ENDPOINT`` / ``LAKELOGIC_CLOUD_API_KEY``."""
    from lakelogic.core.observatory_spool import DEFAULT_CLOUD_ENDPOINT, ENV_API_KEY, ENV_ENDPOINT, cloud_env

    endpoint = endpoint or cloud_env(ENV_ENDPOINT) or DEFAULT_CLOUD_ENDPOINT
    api_key = api_key or cloud_env(ENV_API_KEY)
    if not api_key:
        raise ValueError("No API key: set LAKELOGIC_CLOUD_API_KEY or pass api_key.")
    rows = read_rows(backend, table, environment, since_days=since_days, database=database)
    if rows is None:
        raise ValueError(f"No run-log reader for backend '{backend}'.")
    headers = {"Content-Type": "application/json", "X-API-Key": api_key}
    return replay_rows(rows, cfg or {}, endpoint, headers, environment)
