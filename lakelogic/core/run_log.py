"""
Run-log persistence for LakeLogic.

Handles writing run reports to JSON files and multi-backend table targets
(Spark, DuckDB, SQLite, Delta, Iceberg), as well as reading watermarks for incremental loads.

Supports cloud storage paths (ADLS, S3, GCS) via fsspec for JSON run logs.

Extracted from materialization.py to keep concerns focused.
"""

from lakelogic.core.metadata_names import default_local_db_path as _mn_db
from lakelogic.core.metadata_names import (
    is_legacy_name as _mn_is_legacy,
    metadata_table_name as _mn_table,
    resolve_local_file as _mn_resolve_local_file,
)
import datetime
import json
import os
from pathlib import Path
import random
import re
import threading
from time import sleep
from typing import Any, Dict, List, Optional, Sequence, Tuple
from uuid import uuid4

from loguru import logger

from lakelogic.core.plain_values import plain_record, plain_text, plain_value
from lakelogic.engines.duckdb_version import first_row


# ── Cloud path helpers ────────────────────────────────────────────────────────

_CLOUD_PREFIXES = ("abfss://", "abfs://", "s3://", "s3a://", "gs://", "gcs://")


#: Version of the per-rule measurement record (`metadata.rule_results`). The platform keeps
#: history from it; a change of shape bumps this so old and new rows are never compared blind.
MEASUREMENT_VERSION = 1


def _coerce_to_schema(record: Dict[str, Any], schema: Any) -> Dict[str, Any]:
    """Each value as its Spark column's Python type.

    Spark's ``createDataFrame`` verifies types strictly: ``DoubleType()`` refuses the int ``0``
    (a clean run's ``quarantine_ratio``), so the WHOLE run-log row was lost on Dataproc — logged
    as a warning, the run itself green (2026-11-29). Strings are left to the schema check.
    """
    out = dict(record)
    for field in getattr(schema, "fields", None) or []:
        if not hasattr(field, "dataType"):
            continue
        value = out.get(field.name)
        if value is None or isinstance(value, bool):
            continue
        kind = type(field.dataType).__name__
        try:
            if kind in ("DoubleType", "FloatType") and isinstance(value, (int, float)):
                out[field.name] = float(value)
            elif kind in ("LongType", "IntegerType") and isinstance(value, float) and value.is_integer():
                out[field.name] = int(value)
            elif kind == "StringType" and not isinstance(value, str):
                out[field.name] = str(value)
        except (TypeError, ValueError):
            continue
    return out


def _rule_attr(rule, key):
    return rule.get(key) if isinstance(rule, dict) else getattr(rule, key, None)


def rules_fingerprint(row_rules, configured_dataset_rules) -> Optional[str]:
    """A short hash of the rules a run evaluated (name + sql, order-free).

    A timeline must show WHERE the rules changed: adding three checks can lower a pass rate
    while the data stays the same. The fingerprint changes exactly when the rule set does,
    however it was edited (a rule-set version, a hand edit, a contract release)."""
    import hashlib

    parts = sorted(
        f"{_rule_attr(r, 'name') or ''}|{_rule_attr(r, 'sql') or ''}"
        for r in list(row_rules or []) + list(configured_dataset_rules or [])
    )
    if not parts:
        return None
    return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()[:16]


def build_rule_results(
    row_rules, configured_dataset_rules, dataset_results, row_failures, rows_checked, run_failed=False
):
    """Every rule the contract declares, with its OWN result for this run (2026-10-20, #570).

    The run payload listed only FAILURES, so a rule that passed was a count and nothing more:
    no per-rule history could say "passed on Monday, failed on Tuesday". Each entry:

        {"name", "kind": "row"|"dataset", "category", "status": "passed"|"failed"|"not_evaluated",
         "failed_rows": int|None, "rows_evaluated": int|None}

    * A row rule FAILED when quarantined rows name it; else it PASSED over ``rows_checked``.
    * ``rows_checked`` is the rows that reached the rule phase (kept + quarantined); None when
      not known — a pass over an unknown denominator still says "passed", with no count.
    * A run that failed before its rules ran evaluated nothing: every rule NOT_EVALUATED,
      never passed (missing evidence is never green).
    * A dataset rule takes its own verdict; ``passed: None`` / ``deferred`` is NOT_EVALUATED.
    Counts and names only — no values travel.
    """
    failed_by_name: Dict[str, int] = {}
    for f in row_failures or []:
        if isinstance(f, dict) and str(f.get("name") or "").strip():
            n = str(f["name"]).strip()
            try:
                failed_by_name[n] = failed_by_name.get(n, 0) + int(f.get("count") or 0)
            except (TypeError, ValueError):
                failed_by_name[n] = failed_by_name.get(n, 0)
    out: List[Dict[str, Any]] = []
    for r in row_rules or []:
        name = str(_rule_attr(r, "name") or "").strip()
        if not name:
            continue
        entry: Dict[str, Any] = {"name": name, "kind": "row", "category": _rule_attr(r, "category")}
        if name in failed_by_name:
            entry.update(status="failed", failed_rows=failed_by_name[name], rows_evaluated=rows_checked)
        elif run_failed:
            entry.update(status="not_evaluated", failed_rows=None, rows_evaluated=None)
        else:
            entry.update(status="passed", failed_rows=0, rows_evaluated=rows_checked)
        out.append(entry)
    results_by_name = {
        str(d.get("name") or ""): d for d in (dataset_results or []) if isinstance(d, dict) and d.get("name")
    }
    names = [str(_rule_attr(r, "name") or "") for r in configured_dataset_rules or []]
    names += [n for n in results_by_name if n not in names]
    for name in [n for n in names if n]:
        d = results_by_name.get(name)
        if d is None or d.get("deferred") is True or d.get("passed") is None:
            status = "not_evaluated"
        else:
            status = "passed" if d.get("passed") is True else "failed"
        out.append(
            {
                "name": name,
                "kind": "dataset",
                "category": (d or {}).get("category"),
                "status": status,
                "failed_rows": None,
                "rows_evaluated": None,
            }
        )
    return out


def compute_rule_counts(row_rules, configured_dataset_rules, dataset_results, row_failures):
    """(evaluated, passed, failed) for a run, or (None, None, None) when nothing is countable.

    Named and lifted out of `write_run_log` so it can be tested. It was six inline lines in a
    900-line function, which is how it came to disagree with the payload it sits beside.

    A DEFERRED dataset rule (``passed: None``, ``deferred: True``) counts as NEITHER passed
    nor failed, and is removed from `evaluated` as well: it was not evaluated, so counting it
    would understate `passed` by exactly the deferred count.

    The failure test is ``is False``, not ``not passed``. Under a falsy test ``not None`` is
    True, so a rule that explicitly could not be evaluated was counted as a failure — and
    ``rules_failed > 0`` is what pins a data product to Degraded. That produced runs whose
    ``dataset_rules`` said "not evaluated … deferred: true" while ``rules_failed`` beside it
    said 1, and the product stayed Degraded on the evidence of a rule that never ran.

    An absent count stays absent rather than becoming a confident 0 — the Observatory used to
    render "0 evaluated, 0 passed, 0 failed" for runs that did evaluate rules.

    ONLY A RULE CAN FAIL A RULE COUNT. `row_failures` is the quarantine breakdown, and not
    every quarantine reason is a rule — a value that cannot be cast to its declared type is
    a SCHEMA failure with no rule behind it:

        {"message": "Type Mismatch: fare_amount cannot be cast to float", "count": 21,
         "category": "schema"}                                     <- no `name`
        {"name": "positive_spend", "sql": "fare_amount >= 0", "count": 173,
         "category": "correctness"}                                <- a rule

    Counting both gave `silver_rideflow_trips` **2 rules evaluated, 11 failed** on a real run:
    2 configured row rules, 1 of which failed, plus 10 type-cast failures across 10 different
    columns. `failed > evaluated` is not a number anyone can act on, and `passed` was driven
    to 0 by the subtraction below, so a contract with a passing rule reported none.

    The cast failures are not being hidden — they are already carried as quarantine signals
    under `category: "schema"`, which is where a type mismatch belongs. They are simply not
    rules, so they are not counted as rules.
    """
    row_rules = list(row_rules or [])
    configured_dataset_rules = list(configured_dataset_rules or [])
    dataset_results = list(dataset_results or [])
    row_failures = list(row_failures or [])

    if not (row_rules or configured_dataset_rules or dataset_results):
        return None, None, None

    deferred = [r for r in dataset_results if isinstance(r, dict) and r.get("deferred") is True]
    dataset_failed = [r for r in dataset_results if isinstance(r, dict) and r.get("passed") is False]

    evaluated = len(row_rules) + max(len(configured_dataset_rules), len(dataset_results))
    evaluated = max(0, evaluated - len(deferred))
    named_row_failures = [f for f in row_failures if isinstance(f, dict) and str(f.get("name") or "").strip()]
    failed = len(named_row_failures) + len(dataset_failed)
    passed = max(0, evaluated - failed)
    return evaluated, passed, failed


def _is_cloud_path(path: str) -> bool:
    """Return True if the path is a cloud storage URI (ADLS, S3, GCS)."""
    return any(str(path).startswith(prefix) for prefix in _CLOUD_PREFIXES)


def _build_cloud_opts(path: str) -> Dict[str, str]:
    """Build fsspec storage_options from environment variables for a cloud path.

    For Azure ``abfss://container@account.dfs.core.windows.net/...`` URIs,
    adlfs automatically extracts ``account_name`` from the URL.  We only
    inject ``account_name`` when it cannot be inferred from the URI, and
    always pass ``account_key`` when available.
    """
    import os

    opts: Dict[str, str] = {}
    p = str(path).lower()
    if p.startswith(("abfss://", "abfs://")):
        # Detect whether account_name is embedded in the URL
        uri_has_account = "@" in p.split("//", 1)[-1].split("/", 1)[0]

        acct = os.getenv("AZURE_STORAGE_ACCOUNT_NAME") or os.getenv("AZURE_STORAGE_ACCOUNT")
        if acct and not uri_has_account:
            opts["account_name"] = acct

        acct_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
        if acct_key:
            opts["account_key"] = acct_key

        for env_key, opt_key in [
            ("AZURE_TENANT_ID", "tenant_id"),
            ("AZURE_CLIENT_ID", "client_id"),
            ("AZURE_CLIENT_SECRET", "client_secret"),
        ]:
            val = os.getenv(env_key)
            if val:
                opts[opt_key] = val
    elif p.startswith(("s3://", "s3a://")):
        for env_key, opt_key in [
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ]:
            val = os.getenv(env_key)
            if val:
                opts[opt_key] = val
    return opts


def _cloud_write_json(cloud_path: str, data: Dict[str, Any]) -> None:
    """
    Write a JSON dict to a cloud storage path using fsspec.

    Args:
        cloud_path: Cloud URI (abfss://, s3://, gs://).
        data: Dict to serialize as JSON.

    Raises:
        ImportError: If fsspec is not installed.
    """
    import fsspec

    opts = _build_cloud_opts(cloud_path)
    with fsspec.open(cloud_path, "w", encoding="utf-8", **opts) as f:
        json.dump(data, f, indent=2, default=str)


def _cloud_read_json(cloud_path: str) -> Optional[Dict[str, Any]]:
    """
    Read a JSON file from cloud storage using fsspec.

    Args:
        cloud_path: Cloud URI (abfss://, s3://, gs://).

    Returns:
        Parsed dict or None on failure.
    """
    try:
        import fsspec

        opts = _build_cloud_opts(cloud_path)
        with fsspec.open(cloud_path, "r", encoding="utf-8", **opts) as f:
            return json.load(f)
    except Exception:
        return None


def _cloud_list_json(cloud_dir: str, pattern: str = "run_*.json") -> List[str]:
    """
    List JSON files in a cloud directory matching a glob pattern.

    Args:
        cloud_dir: Cloud directory URI.
        pattern: Glob pattern for filenames.

    Returns:
        List of full cloud paths, sorted newest first (by name, descending).
    """
    try:
        import fsspec

        # Normalize trailing slash
        cloud_dir = cloud_dir.rstrip("/") + "/"
        opts = _build_cloud_opts(cloud_dir)
        fs, fs_path = fsspec.core.url_to_fs(cloud_dir, **opts)

        fs_path = fs_path.rstrip("/")
        matches = fs.glob(f"{fs_path}/{pattern}")

        def get_mtime(m):
            try:
                info = fs.info(m)
                dt = (
                    info.get("last_modified")
                    or info.get("LastModified")
                    or info.get("updated")
                    or info.get("mtime")
                    or 0
                )
                if hasattr(dt, "timestamp"):
                    return dt.timestamp()
                return float(dt)
            except Exception:
                return 0

        sorted_matches = sorted(matches, key=get_mtime, reverse=True)
        # Reconstruct full URI. We know each match is just a file in cloud_dir.
        return [f"{cloud_dir}{m.split('/')[-1]}" for m in sorted_matches]
    except Exception:
        return []


def _cloud_install_hint(path: str) -> str:
    """Return the specific pip install command for a cloud path's provider."""
    p = str(path).lower()
    if p.startswith(("abfss://", "abfs://")):
        return "fsspec adlfs"
    if p.startswith(("s3://", "s3a://")):
        return "fsspec s3fs"
    if p.startswith(("gs://", "gcs://")):
        return "fsspec gcsfs"
    return "fsspec"


# ── Shared helpers (duplicated intentionally to keep run_log self-contained) ──


def _resolve_path(raw_path: str, base_path: Optional[Path]) -> Path:
    """Resolve a path, honoring the contract base path for relative values."""
    path = Path(raw_path)
    if not path.is_absolute() and base_path:
        path = base_path / path
    return path


#: Snowflake log tables already created and widened in this process. Checking every column
#: before every insert cost ~36 statements per contract: 936 of a 26-contract run's 1,600
#: statements and over a minute of it (2026-11-01).
_SNOWFLAKE_TABLES_READY: set = set()
_SNOWFLAKE_TABLES_LOCK = threading.Lock()

#: One Spark run log write at a time in this process, and the tries one gets against other jobs.
_SPARK_RUN_LOG_LOCK = threading.Lock()
_SPARK_RUN_LOG_ATTEMPTS = 8


def _wait_after_conflict(attempt: int) -> None:
    """Back off longer each time, by a random amount, so two jobs do not collide in step."""
    sleep(min(8.0, 0.5 * 2**attempt) * (0.5 + random.random()))


def _ensure_snowflake_table(cur: Any, table_name: str, cols: Sequence[Tuple[str, str]]) -> None:
    """Create ``table_name`` with ``cols`` and add any it lacks, once per process."""
    key = table_name.lower()
    if key in _SNOWFLAKE_TABLES_READY:
        return
    # One thread widens; contracts running side by side wait for it rather than all
    # running the same 36 checks at once (288 in a parallel run, 2026-11-02).
    with _SNOWFLAKE_TABLES_LOCK:
        if key in _SNOWFLAKE_TABLES_READY:
            return
        cur.execute(f"CREATE TABLE IF NOT EXISTS {table_name} (" + ", ".join(f"{n} {t}" for n, t in cols) + ")")
        for name, sql_type in cols:
            cur.execute(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {name} {sql_type}")
        _SNOWFLAKE_TABLES_READY.add(key)


def _snowflake_log_connection(metadata: Dict[str, Any]) -> Optional[Any]:
    """The connection to write log tables through, or None if we cannot get one.

    PREFER THE SESSION THE PIPELINE IS ALREADY USING. `SnowflakeAdapter` holds a shared
    connection when the caller set one (a Snowflake Notebook, or the mesh's own driver),
    and reusing it means the log rows land in the same session, same role and same
    transaction context as the data they describe. Opening a second connection here would
    both cost a warehouse resume and risk writing under a different role.

    Falls back to the same metadata/env parameters `SnowflakeAdapter._connect` uses, so a
    caller that never set a shared connection still works.
    """
    try:
        from lakelogic.engines.snowflake import SnowflakeAdapter
    except Exception:  # pragma: no cover - engine extra not installed
        SnowflakeAdapter = None  # type: ignore[assignment]

    if SnowflakeAdapter is not None and SnowflakeAdapter.shared_connection() is not None:
        return SnowflakeAdapter.shared_connection()

    try:
        import snowflake.connector
    except Exception as exc:
        logger.warning(f"Snowflake log backend unavailable: {exc}")
        return None

    params = {
        "account": metadata.get("snowflake_account") or os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": metadata.get("snowflake_user") or os.getenv("SNOWFLAKE_USER"),
        "password": metadata.get("snowflake_password") or os.getenv("SNOWFLAKE_PASSWORD"),
        "warehouse": metadata.get("snowflake_warehouse") or os.getenv("SNOWFLAKE_WAREHOUSE"),
        "database": metadata.get("snowflake_database") or os.getenv("SNOWFLAKE_DATABASE"),
        "schema": metadata.get("snowflake_schema") or os.getenv("SNOWFLAKE_SCHEMA"),
        "role": metadata.get("snowflake_role") or os.getenv("SNOWFLAKE_ROLE"),
    }
    if not all(params.get(k) for k in ("account", "user", "password")):
        logger.warning(
            "Snowflake log backend needs account/user/password (metadata or "
            "SNOWFLAKE_* env), or a connection via SnowflakeAdapter.set_shared_connection."
        )
        return None
    return snowflake.connector.connect(**{k: v for k, v in params.items() if v})


def _snowflake_insert(conn, table: str, columns: List[str], records: List[Dict[str, Any]]) -> None:
    """Append rows with one parameterised multi-row INSERT.

    `executemany` on the Snowflake connector rewrites a VALUES insert into a single
    statement anyway; doing it explicitly keeps one round trip per batch rather than one
    per row, which matters when a check run posts 60+ objectives.
    """
    # The connection's own bind style: a connector connection defaults to `pyformat` (%s), but a
    # Snowflake Notebook's Snowpark session connection binds server-side with `qmark` (?) and
    # rejects %s (live run 2026-10-18: "unexpected '%'" — the run log was never written there).
    style = str(getattr(conn, "_paramstyle", None) or "pyformat").lower()
    mark = "?" if style in ("qmark", "numeric") else "%s"
    placeholders = ", ".join([mark] * len(columns))
    sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
    rows = [tuple(rec.get(c) for c in columns) for rec in records]
    cur = conn.cursor()
    try:
        cur.executemany(sql, rows)
    finally:
        cur.close()


def _prepare_table_name(name: str, backend: str) -> str:
    """Normalize table names for backend constraints (e.g., SQLite schemas)."""
    if backend == "sqlite":
        if "." in name:
            cleaned = name.replace(".", "_")
            logger.warning(f"SQLite does not support schemas. Using table name '{cleaned}' instead of '{name}'.")
            return cleaned
    return name


# ── Report flattening ──

#: The documented shape of ``report_json``. Only keys that are NOT already a
#: run-log column and that a reader needs (or that are genuinely diagnostic).
#: Everything else in the in-memory run report — identity, status, counts,
#: cost, timestamps, watermark, errors, SLO values — has its own column and is
#: deliberately NOT repeated here. Readers:
#:
#: * ``incremental_metadata``  — engine: ``core/incremental.py`` heals the Delta
#:   version from ``$.incremental_metadata.to_version``.
#: * ``row_rule_failures``, ``dataset_rules``, ``schema_drift``, ``source_files``
#:   — SaaS CSV ingest (``csv_run_log_ingest.py``), rule-failure rollups
#:   (``operations.py``, ``telemetry/domain/rollups.py``).
#: * ``rule_failures_by_severity`` — engine: ``core/slo.py`` judges ``slo.quality.by_severity``
#:   from it. Absent when the run could not count them.
#: * ``partition_presence``    — SaaS partition-completeness monitor.
#: * ``counts``                — only count keys with no column (e.g.
#:   ``pre_transform_added``); the column-backed counts are omitted.
#: * ``execution_context``     — diagnostic runtime facts (engine_version,
#:   python_version, os_platform, peak_memory_mb, error_type/stage, engine
#:   sub-block); ``engine`` and ``wall_clock_seconds`` duplicate columns.
#: * ``reprocess_files``       - engine: files a reprocess read before any ordinary run did, with its
#:   window, so the next ordinary run does not append those rows again.
#: * ``contract_file_name``, ``pre_transform_filter``, ``all_rows_quarantined``,
#:   ``no_source_rows`` — diagnostic, no column.
#:
#: Stack traces never go here: ``error_traceback`` is its own column, capped.
#: Null values and empty containers are dropped.
#: ``source_files`` keeps at most this many entries; ``source_file_count`` carries the total
#: when the list was cut (absent when it was not).
SOURCE_FILES_KEPT = 20

REPORT_JSON_KEYS: tuple = (
    "contract_file_name",
    "counts",
    "source_files",
    "dataset_rules",
    "row_rule_failures",
    "rule_failures_by_severity",
    "schema_drift",
    "partition_presence",
    "incremental_metadata",
    "execution_context",
    "pre_transform_filter",
    "all_rows_quarantined",
    "no_source_rows",
    "documents",
    "reprocess_files",
    "contract_warnings",
)

# Count keys that already have a run-log column (see ``_flatten_report``).
_COUNT_KEYS_WITH_COLUMNS = frozenset(
    {
        "source",
        "total",
        "good",
        "quarantined",
        "quarantine_ratio",
        "aggregated_rows",
        "pre_transform_dropped",
        "deduplicated",
        "filtered",
    }
)
# execution_context keys that duplicate a column or never vary.
_EXEC_CONTEXT_DROP = frozenset({"engine", "wall_clock_seconds", "predicate_pushdown", "projection_pushdown"})


def _prune(value: Any) -> Any:
    """Drop None values and empty dicts/lists, recursively."""
    if isinstance(value, dict):
        out = {k: _prune(v) for k, v in value.items()}
        return {k: v for k, v in out.items() if v is not None and v != {} and v != []}
    if isinstance(value, list):
        return [_prune(v) for v in value if v is not None]
    return value


def report_json_payload(report: Dict[str, Any]) -> Dict[str, Any]:
    """The slim ``report_json`` payload for a run report (see :data:`REPORT_JSON_KEYS`)."""
    payload: Dict[str, Any] = {}
    for key in REPORT_JSON_KEYS:
        value = report.get(key)
        if key == "counts" and isinstance(value, dict):
            value = {k: v for k, v in value.items() if k not in _COUNT_KEYS_WITH_COLUMNS}
        elif key == "execution_context" and isinstance(value, dict):
            value = {
                k: ({ik: iv for ik, iv in v.items() if ik not in _EXEC_CONTEXT_DROP} if isinstance(v, dict) else v)
                for k, v in value.items()
                if k not in _EXEC_CONTEXT_DROP
            }
        elif key in ("all_rows_quarantined", "no_source_rows") and not value:
            value = None
        elif key == "source_files" and isinstance(value, list) and len(value) > SOURCE_FILES_KEPT:
            # A partitioned bronze read lists every landing file: 720 files made report_json
            # 120 KB on the RideFlow demo (2026-09-27). Keep a sample and the total.
            payload["source_file_count"] = len(value)
            value = value[:SOURCE_FILES_KEPT]
        payload[key] = value
    return plain_value(_prune(payload))


def _cost_is_measured(report: Dict[str, Any]) -> bool:
    """True when the run carries a real cost measurement.

    ``NoneCostProvider`` returns ``0.0`` at confidence ``"none"``; that is
    "not measured", and must persist as NULL — never a confident 0.0 USD.
    """
    if report.get("estimated_cost") is None:
        return False
    confidence = str(report.get("cost_confidence") or "none").strip().lower()
    return confidence != "none"


def _duckdb_schema_ref(con, schema: str) -> str:
    """A DuckDB file's stem names its catalog: ``ws.duckdb`` with schema ``ws`` made ``ws.t``
    ambiguous and every run-log read and write failed. Qualify with the catalog then."""
    try:
        catalog = first_row(con.execute("SELECT current_database()"))[0]
    except Exception:  # noqa: BLE001
        return schema
    return f'"{catalog}".{schema}' if str(catalog).lower() == str(schema).lower() else schema


def _cap_error_message(value: Any) -> Optional[str]:
    """One concise line: the first line of the message, capped."""
    if value is None:
        return None
    lines = str(value).strip().splitlines()
    first = lines[0].strip() if lines else ""
    return first[:_MESSAGE_LIMIT] or None


def _cap_traceback(value: Any) -> Optional[str]:
    """At most the last ``_TRACEBACK_LIMIT`` characters — the raising frames."""
    if value is None:
        return None
    text = str(value)
    return text if len(text) <= _TRACEBACK_LIMIT else text[-_TRACEBACK_LIMIT:]


def _flatten_report(report: Dict[str, Any]) -> Dict[str, Any]:
    """
    Flatten a run report into a row-oriented structure for table logging.

    The schema is intentionally compact (~22 top-level columns).  SLO
    metrics are consolidated into a single ``slo_json`` column, and
    rarely-queried detail fields are folded into ``report_json``.

    Top-level columns are reserved for fields that are frequently
    filtered, grouped, or joined on (identity, status, counts,
    watermark).  Everything else lives in JSON for drill-down.

    Args:
        report: Run report dict.

    Returns:
        Flat dict of run log fields.
    """
    counts = report.get("counts") or {}
    slos = report.get("slos") or {}
    row_count = (slos.get("row_count") or {}) if isinstance(slos, dict) else {}
    freshness = slos.get("freshness") or {}
    availability = slos.get("availability") or {}

    def _num(value):
        """Coerce a value to float when possible."""
        try:
            return float(value) if value is not None else None
        except Exception:
            return None

    def _int(value):
        """Coerce a value to int when possible."""
        try:
            return int(value) if value is not None else None
        except Exception:
            return None

    _cost_measured = _cost_is_measured(report)

    # ── SLO metrics → single JSON column ──────────────────────────────
    slo_obj = {
        "freshness": {
            # compute_slos() reports `delay_seconds`; older reports `age_seconds`.
            # With `slos` no longer copied into report_json, this column is the
            # only place the measured delay lands, so read both.
            "seconds": _num(
                freshness.get("age_seconds")
                if freshness.get("age_seconds") is not None
                else freshness.get("delay_seconds")
            ),
            "pass": freshness.get("passed"),
            "threshold_seconds": _num(freshness.get("threshold_seconds")),
            "source_seconds": _num(freshness.get("source_age_seconds")),
            "source_pass": freshness.get("source_passed"),
        },
        "availability": {
            "ratio": _num(availability.get("ratio")),
            "pass": availability.get("passed"),
            "threshold": _num(availability.get("threshold")),
        },
        "row_count": {
            "min": _int(report.get("slo_row_count_min") or row_count.get("min_rows")),
            "max": _int(report.get("slo_row_count_max") or row_count.get("max_rows")),
            "rows": _int(row_count.get("rows")),
            "pass": row_count.get("passed"),
            "anomaly_pass": report.get("slo_row_count_anomaly_pass"),
            "anomaly_ratio": _num(report.get("slo_row_count_anomaly_ratio")),
        },
        "quality": {
            "pass": report.get("slo_quality_pass"),
            "ratio": _num(report.get("slo_quality_ratio")),
            "severity": report.get("slo_quality_severity"),
        },
    }

    row = {
        # ── Identity ──────────────────────────────────────────────────
        "pipeline_run_id": report.get("pipeline_run_id"),
        "run_id": report.get("run_id"),
        "timestamp": report.get("timestamp"),
        "start_time": report.get("start_time"),
        "end_time": report.get("end_time"),
        "run_duration_seconds": _num(report.get("run_duration_seconds")),
        # ── Context ───────────────────────────────────────────────────
        "engine": report.get("engine"),
        "contract": report.get("contract"),
        "contract_version": report.get("contract_version"),
        "stage": report.get("stage"),
        "dataset": report.get("dataset"),
        "domain": report.get("domain"),
        "system": report.get("system"),
        "environment": report.get("environment"),
        "data_layer": report.get("data_layer"),
        "status": report.get("status"),
        "error_message": _cap_error_message(report.get("error_message")),
        "error_traceback": _cap_traceback(report.get("error_traceback")),
        # Why groups were set aside (quality.quarantine_scope) on a `success_with_rejects` run.
        "rejects_reason": _cap_error_message(report.get("groups_quarantined_reason")),
        # Stamped on EVERY run, not just failures. It was previously set only by
        # capture_failure(), so the column was null for every successful run —
        # exactly backwards: "which build is actually running in production" is a
        # question you ask about green runs, and "did this regress after an
        # upgrade?" needs the version on the runs BEFORE the failure too.
        "lakelogic_version": report.get("lakelogic_version") or _lakelogic_version(),
        "source_path": report.get("source_path"),
        # ── Counts (high-frequency dashboard metrics) ─────────────────
        "counts_source": counts.get("source"),
        "counts_total": counts.get("total"),
        "counts_good": counts.get("good"),
        "counts_quarantined": counts.get("quarantined"),
        "counts_aggregated": _int(counts.get("aggregated_rows")),
        "counts_dropped": _int(counts.get("pre_transform_dropped")),
        # WHY rows were dropped, not just how many. `counts_dropped` is the total
        # (source - total); these attribute it to the declared operation that did
        # it, so "1,406 rows vanished" becomes "1,406 removed by deduplicate".
        # Named for what the pipeline DID: a row removed by `deduplicate:` is not
        # necessarily a duplicate, only one the dedup key ranked lower.
        "counts_deduplicated": _int(counts.get("deduplicated")),
        "counts_filtered": _int(counts.get("filtered")),
        "quarantine_ratio": _num(counts.get("quarantine_ratio")),
        # ── Cost observability ────────────────────────────────────────
        # Unmeasured is not zero: with no cost provider the estimate is 0.0 at
        # confidence "none", and a 0.0 USD column reads as "this run was free".
        "estimated_cost": _num(report.get("estimated_cost")) if _cost_measured else None,
        "cost_currency": report.get("cost_currency") if _cost_measured else None,
        "cost_confidence": report.get("cost_confidence") or "none",
        # ── Watermark (critical for incremental loads) ────────────────
        "max_source_mtime": report.get("max_source_mtime"),
        "max_watermark_value": report.get("max_watermark_value"),
        # ── Consolidated JSON columns ─────────────────────────────────
        "dlt_state_json": report.get("dlt_state_json"),
        "slo_json": json.dumps(slo_obj, default=str),
        "report_json": json.dumps(report_json_payload(report), default=str),
    }
    return plain_record(row)


# ── Table write ──


#: The run-log table's columns and declared types, for the warehouse backends (Snowflake,
#: BigQuery). One list, so a row means the same thing on every warehouse.
_RUN_LOG_TABLE_COLUMNS = [
    ("pipeline_run_id", "VARCHAR"),
    ("run_id", "VARCHAR"),
    ("timestamp", "VARCHAR"),
    ("start_time", "VARCHAR"),
    ("end_time", "VARCHAR"),
    ("run_duration_seconds", "FLOAT"),
    ("engine", "VARCHAR"),
    ("contract", "VARCHAR"),
    ("stage", "VARCHAR"),
    ("dataset", "VARCHAR"),
    ("domain", "VARCHAR"),
    ("system", "VARCHAR"),
    ("environment", "VARCHAR"),
    ("data_layer", "VARCHAR"),
    ("status", "VARCHAR"),
    ("error_message", "VARCHAR"),
    ("error_traceback", "VARCHAR"),
    ("rejects_reason", "VARCHAR"),
    ("lakelogic_version", "VARCHAR"),
    ("source_path", "VARCHAR"),
    ("counts_source", "INTEGER"),
    ("counts_total", "INTEGER"),
    ("counts_good", "INTEGER"),
    ("counts_quarantined", "INTEGER"),
    ("counts_aggregated", "INTEGER"),
    ("counts_dropped", "INTEGER"),
    ("counts_deduplicated", "INTEGER"),
    ("counts_filtered", "INTEGER"),
    ("quarantine_ratio", "FLOAT"),
    ("estimated_cost", "FLOAT"),
    ("cost_currency", "VARCHAR"),
    ("cost_confidence", "VARCHAR"),
    ("max_source_mtime", "FLOAT"),
    ("max_watermark_value", "VARCHAR"),
    ("dlt_state_json", "VARCHAR"),
    ("slo_json", "VARCHAR"),
    ("report_json", "VARCHAR"),
]


def _delta_run_log_location(table_name: Any) -> Any:
    """Where a delta-backend run log lives: the one function the writer and the
    watermark reader both call, so they cannot resolve different places.

    A catalog-style name (`cat`.schema.table) on a local run maps to its Delta folder
    under LAKELOGIC_TABLE_ROOT (the same place the run's tables go); a path or a name
    with no local root is returned unchanged (POSIX separators).
    """
    if not table_name:
        return table_name
    table_name = str(table_name).replace("\\", "/")
    if "/" not in table_name and "{" not in table_name:
        from lakelogic.engines.catalog_resolver import local_table_path

        table_name = local_table_path("table:" + table_name) or table_name
    return table_name


def _write_run_log_table(report: Dict[str, Any], contract, engine_name: Optional[str] = None) -> Optional[str]:
    """
    Append a run report into a table backend (Spark/DuckDB/SQLite).

    Args:
        report: Run report dict.
        contract: DataContract with metadata.
        engine_name: Engine name for backend defaults.

    Returns:
        Identifier of the table target written to, if any.
    """
    metadata = contract.metadata or {}
    table_name = metadata.get("run_log_table")
    if not table_name:
        return None

    backend = (metadata.get("run_log_backend") or "").lower()
    if not backend:
        backend = "spark" if engine_name == "spark" else "delta"

    # When running on Spark, write an Iceberg run-log table THROUGH Spark's own
    # Iceberg support (the SparkSession's already-configured catalog) rather than
    # pyiceberg — which needs a separately-provided catalog URI
    # (PYICEBERG_CATALOG__DEFAULT__URI) and otherwise fails. This mirrors the
    # medallion and quarantine writers so all three land in the same catalog.
    if backend == "iceberg" and engine_name == "spark":
        metadata = {**metadata, "run_log_table_format": metadata.get("run_log_table_format") or "iceberg"}
        backend = "spark"

    record = _flatten_report(report)

    if backend == "database":
        # Native writer (db_writer): one row appended in one transaction. The connection is
        # metadata.run_log_connection, else the output's own (materialization.connection).
        import json as _json

        import polars as pl

        from lakelogic.core.db_writer import database_config, writer_for

        connection = metadata.get("run_log_connection")
        if not connection:
            connection = database_config(getattr(contract, "materialization", None)).get("connection")
        row = {k: (_json.dumps(v, default=str) if isinstance(v, (dict, list, tuple)) else v) for k, v in record.items()}
        frame = pl.DataFrame([row], infer_schema_length=1)
        frame = frame.with_columns([pl.col(c).cast(pl.String) for c, t in frame.schema.items() if t == pl.Null])
        written = writer_for(connection).write(frame, table=table_name, strategy="append")
        return written["target"]

    if backend == "spark":
        try:
            from pyspark.sql import SparkSession
        except Exception as exc:
            logger.warning(f"Run log table backend 'spark' unavailable: {exc}")
            return None

        from lakelogic.core.evidence_tables import _is_concurrency_conflict

        spark = SparkSession.builder.getOrCreate()
        parts = table_name.split(".")
        if len(parts) == 2:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {parts[0]}")
        elif len(parts) >= 3:
            schema = ".".join(parts[:-1])
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

        # Build explicit schema to avoid CANNOT_DETERMINE_TYPE when
        # record values are None (Spark cannot infer type from null).
        from pyspark.sql.types import (
            StructType,
            StructField,
            StringType,
            LongType,
            DoubleType,
        )

        _run_log_schema = StructType(
            [
                StructField("pipeline_run_id", StringType(), True),
                StructField("run_id", StringType(), True),
                StructField("timestamp", StringType(), True),
                StructField("start_time", StringType(), True),
                StructField("end_time", StringType(), True),
                StructField("run_duration_seconds", DoubleType(), True),
                StructField("engine", StringType(), True),
                StructField("contract", StringType(), True),
                StructField("contract_version", StringType(), True),
                StructField("stage", StringType(), True),
                StructField("dataset", StringType(), True),
                StructField("domain", StringType(), True),
                StructField("system", StringType(), True),
                StructField("environment", StringType(), True),
                StructField("data_layer", StringType(), True),
                StructField("status", StringType(), True),
                StructField("error_message", StringType(), True),
                StructField("error_traceback", StringType(), True),
                StructField("rejects_reason", StringType(), True),
                StructField("lakelogic_version", StringType(), True),
                StructField("source_path", StringType(), True),
                StructField("counts_source", LongType(), True),
                StructField("counts_total", LongType(), True),
                StructField("counts_good", LongType(), True),
                StructField("counts_quarantined", LongType(), True),
                StructField("counts_aggregated", LongType(), True),
                StructField("counts_dropped", LongType(), True),
                StructField("counts_deduplicated", LongType(), True),
                StructField("counts_filtered", LongType(), True),
                StructField("quarantine_ratio", DoubleType(), True),
                StructField("estimated_cost", DoubleType(), True),
                StructField("cost_currency", StringType(), True),
                StructField("cost_confidence", StringType(), True),
                StructField("max_source_mtime", DoubleType(), True),
                StructField("max_watermark_value", StringType(), True),
                StructField("dlt_state_json", StringType(), True),
                StructField("slo_json", StringType(), True),
                StructField("report_json", StringType(), True),
            ]
        )
        # Only include fields that are defined in the schema
        _schema_fields = {f.name for f in _run_log_schema.fields}
        _typed_record = {k: v for k, v in record.items() if k in _schema_fields}
        # Add any extra record keys not in schema as StringType
        _extra_fields = []
        for k, v in record.items():
            if k not in _schema_fields:
                _extra_fields.append(StructField(k, StringType(), True))
                _typed_record[k] = str(v) if v is not None else None
        if _extra_fields:
            _run_log_schema = StructType(_run_log_schema.fields + _extra_fields)

        # Pass dict directly so createDataFrame maps by key name,
        # avoiding positional mapping errors that occur with Row(**kwargs).
        df = spark.createDataFrame([_coerce_to_schema(_typed_record, _run_log_schema)], schema=_run_log_schema)
        merge_on_run_id = metadata.get("run_log_merge_on_run_id", True)
        table_format = metadata.get("run_log_table_format") or "delta"

        # run_log_table_partition_by: list of column names to partition the table.
        # Applied only on first-write (CREATE); existing tables inherit their
        # existing partition spec and the MERGE / append writes honour it automatically.
        # Useful columns: domain, system, data_layer, contract, stage
        partition_by: list = metadata.get("run_log_table_partition_by") or []
        if isinstance(partition_by, str):
            partition_by = [c.strip() for c in partition_by.split(",") if c.strip()]

        # Validate that requested partition columns exist in the record
        unknown_parts = [c for c in partition_by if c not in record]
        if unknown_parts:
            logger.warning(
                f"run_log_table_partition_by references unknown columns {unknown_parts}. "
                f"Available: {sorted(record.keys())}"
            )
            partition_by = [c for c in partition_by if c in record]

        def _write_once() -> None:
            if spark.catalog.tableExists(table_name):
                try:
                    existing_cols = set(spark.table(table_name).columns)
                    missing_cols = []
                    for col_name, col_type in [
                        ("pipeline_run_id", "STRING"),
                        ("start_time", "STRING"),
                        ("end_time", "STRING"),
                        ("run_duration_seconds", "DOUBLE"),
                        ("stage", "STRING"),
                        ("dataset", "STRING"),
                        ("domain", "STRING"),
                        ("system", "STRING"),
                        ("environment", "STRING"),
                        ("data_layer", "STRING"),
                        ("counts_source", "BIGINT"),
                        ("counts_good", "BIGINT"),
                        ("counts_total", "BIGINT"),
                        ("counts_quarantined", "BIGINT"),
                        ("counts_aggregated", "BIGINT"),
                        ("counts_dropped", "BIGINT"),
                        ("counts_deduplicated", "BIGINT"),
                        ("counts_filtered", "BIGINT"),
                        ("quarantine_ratio", "DOUBLE"),
                        ("estimated_cost", "DOUBLE"),
                        ("cost_currency", "STRING"),
                        ("cost_confidence", "STRING"),
                        ("max_source_mtime", "DOUBLE"),
                        ("max_watermark_value", "STRING"),
                        ("status", "STRING"),
                        ("error_message", "STRING"),
                        ("error_traceback", "STRING"),
                        ("rejects_reason", "STRING"),
                        ("lakelogic_version", "STRING"),
                        ("dlt_state_json", "STRING"),
                        ("slo_json", "STRING"),
                        ("source_path", "STRING"),
                        ("report_json", "STRING"),
                    ]:
                        if col_name not in existing_cols:
                            missing_cols.append(f"{col_name} {col_type}")
                    if missing_cols:
                        spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({', '.join(missing_cols)})")
                except Exception as exc:
                    logger.warning(f"Failed to align run log table schema for {table_name}: {exc}")
                if merge_on_run_id:
                    view_name = f"lakelogic_run_log_updates_{uuid4().hex}"
                    df.createOrReplaceTempView(view_name)
                    try:
                        spark.sql(f"""
                            MERGE INTO {table_name} AS target
                            USING {view_name} AS source
                            ON target.run_id = source.run_id
                            WHEN MATCHED THEN UPDATE SET *
                            WHEN NOT MATCHED THEN INSERT *
                        """)
                    finally:
                        try:
                            spark.catalog.dropTempView(view_name)
                        except Exception:
                            pass
                else:
                    # Table already exists — append without re-partitioning
                    df.write.mode("append").format(table_format).saveAsTable(table_name)
            else:
                # First write: apply format + partition spec
                # errorifexists, never overwrite: another system's job may have created the table since
                # the check above, and replacing it would delete that job's rows. Losing is retried.
                writer = df.write.mode("errorifexists").format(table_format)
                if partition_by:
                    writer = writer.partitionBy(*partition_by)
                writer.saveAsTable(table_name)
                if partition_by:
                    logger.info(
                        f"Created run log table {table_name} partitioned by {partition_by} (format={table_format})"
                    )

        # One row per table, and a layer's tables finish together: their writes to this one table
        # collided and the losers' rows were dropped with a warning (53 of ~137 rows on AWS Glue,
        # 2026-12-12). Writes in this process take turns; a race with another job is retried.
        with _SPARK_RUN_LOG_LOCK:
            for attempt in range(_SPARK_RUN_LOG_ATTEMPTS):
                try:
                    _write_once()
                    break
                except Exception as exc:
                    last = attempt == _SPARK_RUN_LOG_ATTEMPTS - 1
                    if last or not _is_concurrency_conflict(exc):
                        if not (merge_on_run_id and spark.catalog.tableExists(table_name)):
                            raise
                        logger.warning(f"Run log merge failed for {table_name}: {exc}")
                        return None
                    _wait_after_conflict(attempt)
                    try:
                        spark.catalog.refreshTable(table_name)
                    except Exception:
                        pass  # the table may not exist yet: the next attempt decides
        logger.info(f"Wrote run log to Spark table {table_name}")
        return table_name

    if backend == "duckdb":
        try:
            from lakelogic.engines.duckdb_version import open_file
        except Exception as exc:
            logger.warning(f"Run log table backend 'duckdb' unavailable: {exc}")
            return None

        # Storage path — resolved by registry placeholders, not by the contract YAML dir.

        base_path = None  # see materialization.py and quarantine.py for rationale

        # When `run_log_table` is a filesystem-style path (e.g. resolved from
        # `{log_path}` → `./lakehouse_polars/marketplace/_logs`), treat the path
        # as the directory for the .duckdb file and use a default `run_logs`
        # table inside it. This lets users keep one set of storage variables
        # in _system.yaml whether they pick delta or duckdb as the backend.
        _looks_like_path = "/" in table_name or "\\" in table_name or table_name.startswith(".") or "://" in table_name

        if _looks_like_path:
            dir_path = _resolve_path(str(table_name), base_path)
            dir_path.mkdir(parents=True, exist_ok=True)
            db_path = _mn_resolve_local_file("run_log", dir_path, "duckdb")
            schema_name = None
            # Legacy file keeps its legacy table so history is not split.
            table_only = "run_logs" if _mn_is_legacy("run_log", db_path) else _mn_table("run_log")
        else:
            db_path = metadata.get("run_log_database") or _mn_db("run_log", "duckdb")
            db_path = _resolve_path(str(db_path), base_path)
            db_path.parent.mkdir(parents=True, exist_ok=True)

            table_name = _prepare_table_name(table_name, backend)
            schema_name = None
            table_only = table_name
            parts = table_name.split(".")
            if len(parts) >= 2:
                schema_name = parts[-2]
                table_only = parts[-1]
                logger.warning(
                    f"DuckDB backend uses schema '{schema_name}' and table "
                    f"'{table_only}' (ignoring catalog parts if provided)."
                )
        con = open_file(db_path)
        if schema_name:
            schema_ref = _duckdb_schema_ref(con, schema_name)
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_ref}")
            full_table = f"{schema_ref}.{table_only}"
        else:
            full_table = table_only
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {full_table} (
                pipeline_run_id VARCHAR,
                run_id VARCHAR,
                timestamp VARCHAR,
                start_time VARCHAR,
                end_time VARCHAR,
                run_duration_seconds DOUBLE,
                engine VARCHAR,
                contract VARCHAR,
                stage VARCHAR,
                dataset VARCHAR,
                domain VARCHAR,
                system VARCHAR,
                environment VARCHAR,
                data_layer VARCHAR,
                status VARCHAR,
                error_message VARCHAR,
                error_traceback VARCHAR,
                rejects_reason VARCHAR,
                lakelogic_version VARCHAR,
                source_path VARCHAR,
                counts_source BIGINT,
                counts_total BIGINT,
                counts_good BIGINT,
                counts_quarantined BIGINT,
                counts_aggregated BIGINT,
                counts_dropped BIGINT,
                counts_deduplicated BIGINT,
                counts_filtered BIGINT,
                quarantine_ratio DOUBLE,
                estimated_cost DOUBLE,
                cost_currency VARCHAR,
                cost_confidence VARCHAR,
                max_source_mtime DOUBLE,
                max_watermark_value VARCHAR,
                dlt_state_json VARCHAR,
                slo_json VARCHAR,
                report_json VARCHAR
            )
        """)
        try:
            for col_name, col_type in _RUN_LOG_TABLE_COLUMNS:
                con.execute(f"ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS {col_name} {col_type}")
        except Exception:
            pass
        columns = [
            "pipeline_run_id",
            "run_id",
            "timestamp",
            "start_time",
            "end_time",
            "run_duration_seconds",
            "engine",
            "contract",
            "stage",
            "dataset",
            "domain",
            "system",
            "environment",
            "data_layer",
            "status",
            "error_message",
            "error_traceback",
            "rejects_reason",
            "lakelogic_version",
            "source_path",
            "counts_source",
            "counts_total",
            "counts_good",
            "counts_quarantined",
            "counts_aggregated",
            "counts_dropped",
            "counts_deduplicated",
            "counts_filtered",
            "quarantine_ratio",
            "estimated_cost",
            "cost_currency",
            "cost_confidence",
            "max_source_mtime",
            "max_watermark_value",
            "dlt_state_json",
            "slo_json",
            "report_json",
        ]
        values = [record.get(col) for col in columns]
        placeholders = ", ".join(["?"] * len(columns))
        con.execute(
            f"INSERT INTO {full_table} ({', '.join(columns)}) VALUES ({placeholders})",
            values,
        )
        con.close()
        logger.info(f"Wrote run log to DuckDB table {full_table} ({db_path})")
        return f"{db_path}:{full_table}"

    if backend == "sqlite":
        import sqlite3

        # Storage path — resolved by registry placeholders, not by the contract YAML dir.

        base_path = None  # see materialization.py and quarantine.py for rationale
        db_path = metadata.get("run_log_database") or _mn_db("run_log", "sqlite")
        db_path = _resolve_path(str(db_path), base_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)

        table_name = _prepare_table_name(table_name, backend)
        con = sqlite3.connect(str(db_path))
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                pipeline_run_id TEXT,
                run_id TEXT,
                timestamp TEXT,
                start_time TEXT,
                end_time TEXT,
                run_duration_seconds REAL,
                engine TEXT,
                contract TEXT,
                stage TEXT,
                dataset TEXT,
                domain TEXT,
                system TEXT,
                environment TEXT,
                data_layer TEXT,
                status TEXT,
                error_message TEXT,
                error_traceback TEXT,
                rejects_reason TEXT,
                lakelogic_version TEXT,
                source_path TEXT,
                counts_source INTEGER,
                counts_total INTEGER,
                counts_good INTEGER,
                counts_quarantined INTEGER,
                counts_aggregated INTEGER,
                counts_dropped INTEGER,
                counts_deduplicated INTEGER,
                counts_filtered INTEGER,
                quarantine_ratio REAL,
                estimated_cost REAL,
                cost_currency TEXT,
                cost_confidence TEXT,
                max_source_mtime REAL,
                max_watermark_value TEXT,
                dlt_state_json TEXT,
                slo_json TEXT,
                report_json TEXT
            )
        """)
        try:
            cols = [row[1] for row in con.execute(f"PRAGMA table_info({table_name})").fetchall()]
            for col_name, col_type in _RUN_LOG_TABLE_COLUMNS:
                if col_name not in cols:
                    con.execute(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_type}")
        except Exception:
            pass
        columns = [
            "pipeline_run_id",
            "run_id",
            "timestamp",
            "start_time",
            "end_time",
            "run_duration_seconds",
            "engine",
            "contract",
            "stage",
            "dataset",
            "domain",
            "system",
            "environment",
            "data_layer",
            "status",
            "error_message",
            "error_traceback",
            "rejects_reason",
            "lakelogic_version",
            "source_path",
            "counts_source",
            "counts_total",
            "counts_good",
            "counts_quarantined",
            "counts_aggregated",
            "counts_dropped",
            "counts_deduplicated",
            "counts_filtered",
            "quarantine_ratio",
            "estimated_cost",
            "cost_currency",
            "cost_confidence",
            "max_source_mtime",
            "max_watermark_value",
            "dlt_state_json",
            "slo_json",
            "report_json",
        ]
        values = [record.get(col) for col in columns]
        placeholders = ", ".join(["?"] * len(columns))
        con.execute(
            f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})",
            values,
        )
        con.commit()
        con.close()
        logger.info(f"Wrote run log to SQLite table {table_name} ({db_path})")
        return f"{db_path}:{table_name}"

    if backend == "delta":
        # Normalize to POSIX separators — table_name is a logical/URI path,
        # not an OS filesystem path, so backslashes from Windows must be fixed.
        table_name = _delta_run_log_location(table_name)

        try:
            import pyarrow as pa
            from deltalake import DeltaTable, write_deltalake
        except ImportError as exc:
            logger.warning(
                f"Run log table backend 'delta' requires 'deltalake' and 'pyarrow'. "
                f"Install with: pip install deltalake pyarrow. Error: {exc}"
            )
            return None

        # Guard: reject unresolved or invalid table paths
        if not table_name or table_name == "None" or "{" in table_name:
            logger.warning(
                f"Run log table path not fully resolved: '{table_name}'. "
                f"Check that metadata.run_log_table template variables (e.g. {{log_path}}) "
                f"are defined in _system.yaml storage and environments."
            )
            return None

        # Build storage options for cloud paths
        storage_options = _build_cloud_opts(table_name) if _is_cloud_path(table_name) else None

        # Convert flat record to Arrow table
        schema = pa.schema(
            [
                ("pipeline_run_id", pa.string()),
                ("run_id", pa.string()),
                ("timestamp", pa.string()),
                ("start_time", pa.string()),
                ("end_time", pa.string()),
                ("run_duration_seconds", pa.float64()),
                ("engine", pa.string()),
                ("contract", pa.string()),
                ("stage", pa.string()),
                ("dataset", pa.string()),
                ("domain", pa.string()),
                ("system", pa.string()),
                ("environment", pa.string()),
                ("data_layer", pa.string()),
                ("status", pa.string()),
                ("error_message", pa.string()),
                ("rejects_reason", pa.string()),
                ("source_path", pa.string()),
                ("counts_source", pa.int64()),
                ("counts_total", pa.int64()),
                ("counts_good", pa.int64()),
                ("counts_quarantined", pa.int64()),
                ("counts_aggregated", pa.int64()),
                ("counts_dropped", pa.int64()),
                ("counts_deduplicated", pa.int64()),
                ("counts_filtered", pa.int64()),
                ("quarantine_ratio", pa.float64()),
                ("estimated_cost", pa.float64()),
                ("cost_currency", pa.string()),
                ("cost_confidence", pa.string()),
                ("max_source_mtime", pa.float64()),
                ("max_watermark_value", pa.string()),
                ("dlt_state_json", pa.string()),
                ("slo_json", pa.string()),
                ("report_json", pa.string()),
            ]
        )

        arrays = []
        for field in schema:
            val = record.get(field.name)
            arrays.append(pa.array([val], type=field.type))
        arrow_table = pa.table(arrays, schema=schema)

        merge_on_run_id = metadata.get("run_log_merge_on_run_id", True)

        try:
            from deltalake import DeltaTable, write_deltalake

            def _safe_write_deltalake(target, data, **kwargs):
                if hasattr(data, "__len__") and len(data) == 0:
                    kwargs.pop("schema_mode", None)
                    kwargs.pop("engine", None)

                import inspect

                sig = inspect.signature(write_deltalake)
                if "engine" in sig.parameters and kwargs.get("schema_mode") == "merge":
                    kwargs["engine"] = "rust"
                elif "engine" not in sig.parameters and "engine" in kwargs:
                    del kwargs["engine"]
                write_deltalake(target, data, **kwargs)

            # Handle different deltalake versions
            def check_is_deltatable(target, storage_options=None):
                try:
                    DeltaTable(target, storage_options=storage_options)
                    return True
                except Exception:
                    return False

            import time
            import random

            max_log_retries = 5
            last_exc = None

            for attempt in range(max_log_retries):
                try:
                    if check_is_deltatable(table_name, storage_options=storage_options):
                        if merge_on_run_id:
                            dt = DeltaTable(table_name, storage_options=storage_options)
                            (
                                dt.merge(
                                    source=arrow_table,
                                    predicate="target.run_id = source.run_id",
                                    source_alias="source",
                                    target_alias="target",
                                )
                                .when_matched_update_all()
                                .when_not_matched_insert_all()
                                .execute()
                            )
                        else:
                            _safe_write_deltalake(
                                table_name,
                                arrow_table,
                                mode="append",
                                storage_options=storage_options,
                                schema_mode="merge",
                            )
                    else:
                        _safe_write_deltalake(
                            table_name,
                            arrow_table,
                            mode="overwrite",
                            storage_options=storage_options,
                        )
                    logger.info(f"Wrote run log to Delta table {table_name}")
                    return table_name
                except Exception as exc:
                    last_exc = exc
                    time.sleep((2**attempt) * 0.1 + random.uniform(0.05, 0.2))

            logger.warning(f"Failed to write run log to Delta table {table_name}: {last_exc}")
            return None
        except Exception as outer_exc:
            logger.warning(f"Failed to write run log to Delta table {table_name}: {outer_exc}")
            return None

    if backend == "iceberg":
        try:
            from pyiceberg.catalog import load_catalog
            import pyarrow as pa
        except ImportError as exc:
            logger.warning(
                f"Run log table backend 'iceberg' requires 'pyiceberg' and 'pyarrow'. "
                f"Install with: pip install pyiceberg pyarrow. Error: {exc}"
            )
            return None

        catalog_name = metadata.get("iceberg_catalog_name") or os.getenv("ICEBERG_CATALOG_NAME", "default")
        catalog_props = {}
        catalog_uri = metadata.get("iceberg_catalog_uri") or os.getenv("ICEBERG_CATALOG_URI")
        if catalog_uri:
            catalog_props["uri"] = catalog_uri
        catalog_warehouse = metadata.get("iceberg_catalog_warehouse") or os.getenv("ICEBERG_CATALOG_WAREHOUSE")
        if catalog_warehouse:
            catalog_props["warehouse"] = catalog_warehouse

        catalog = load_catalog(catalog_name, **catalog_props)

        # Reuse the Arrow schema from the delta backend
        schema = pa.schema(
            [
                ("pipeline_run_id", pa.string()),
                ("run_id", pa.string()),
                ("timestamp", pa.string()),
                ("start_time", pa.string()),
                ("end_time", pa.string()),
                ("run_duration_seconds", pa.float64()),
                ("engine", pa.string()),
                ("contract", pa.string()),
                ("stage", pa.string()),
                ("dataset", pa.string()),
                ("domain", pa.string()),
                ("system", pa.string()),
                ("environment", pa.string()),
                ("data_layer", pa.string()),
                ("status", pa.string()),
                ("error_message", pa.string()),
                ("rejects_reason", pa.string()),
                ("source_path", pa.string()),
                ("counts_source", pa.int64()),
                ("counts_total", pa.int64()),
                ("counts_good", pa.int64()),
                ("counts_quarantined", pa.int64()),
                ("counts_aggregated", pa.int64()),
                ("counts_dropped", pa.int64()),
                ("counts_deduplicated", pa.int64()),
                ("counts_filtered", pa.int64()),
                ("quarantine_ratio", pa.float64()),
                ("estimated_cost", pa.float64()),
                ("cost_currency", pa.string()),
                ("cost_confidence", pa.string()),
                ("max_source_mtime", pa.float64()),
                ("max_watermark_value", pa.string()),
                ("dlt_state_json", pa.string()),
                ("slo_json", pa.string()),
                ("report_json", pa.string()),
            ]
        )

        arrays = []
        for field in schema:
            val = record.get(field.name)
            arrays.append(pa.array([val], type=field.type))
        arrow_table = pa.table(arrays, schema=schema)

        # Parse namespace and table
        parts = table_name.split(".")
        if len(parts) >= 2:
            full_id = table_name
        else:
            full_id = f"default.{table_name}"

        try:
            iceberg_table = catalog.load_table(full_id)
            iceberg_table.append(arrow_table)
        except Exception:
            iceberg_table = catalog.create_table(full_id, schema=arrow_table.schema)
            iceberg_table.append(arrow_table)

        logger.info(f"Wrote run log to Iceberg table {full_id}")
        return full_id

    if backend == "dlt":
        try:
            import dlt as _dlt
            import pyarrow as pa
        except ImportError as exc:
            logger.warning(
                f"Run log table backend 'dlt' requires 'dlt' and 'pyarrow'. "
                f"Install with: pip install dlt pyarrow. Error: {exc}"
            )
            return None

        # Build Arrow schema for run log
        schema = pa.schema(
            [
                ("pipeline_run_id", pa.string()),
                ("run_id", pa.string()),
                ("timestamp", pa.string()),
                ("start_time", pa.string()),
                ("end_time", pa.string()),
                ("run_duration_seconds", pa.float64()),
                ("engine", pa.string()),
                ("contract", pa.string()),
                ("stage", pa.string()),
                ("dataset", pa.string()),
                ("domain", pa.string()),
                ("system", pa.string()),
                ("environment", pa.string()),
                ("data_layer", pa.string()),
                ("status", pa.string()),
                ("error_message", pa.string()),
                ("rejects_reason", pa.string()),
                ("source_path", pa.string()),
                ("counts_source", pa.int64()),
                ("counts_total", pa.int64()),
                ("counts_good", pa.int64()),
                ("counts_quarantined", pa.int64()),
                ("counts_aggregated", pa.int64()),
                ("counts_dropped", pa.int64()),
                ("counts_deduplicated", pa.int64()),
                ("counts_filtered", pa.int64()),
                ("quarantine_ratio", pa.float64()),
                ("estimated_cost", pa.float64()),
                ("cost_currency", pa.string()),
                ("cost_confidence", pa.string()),
                ("max_source_mtime", pa.float64()),
                ("max_watermark_value", pa.string()),
                ("dlt_state_json", pa.string()),
                ("slo_json", pa.string()),
                ("report_json", pa.string()),
            ]
        )

        arrays = []
        for field in schema:
            val = record.get(field.name)
            arrays.append(pa.array([val], type=field.type))
        arrow_table = pa.table(arrays, schema=schema)

        # One dlt writer (dlt_sink): secret references resolved, passwords scrubbed from errors.
        from lakelogic.core.dlt_sink import destination_for, write_dlt

        dlt_config = {k: v for k, v in metadata.items() if k.startswith("dlt_")}
        rl_table_name = table_name

        def _has_dataset(name: str) -> bool:
            probe = _dlt.pipeline(
                pipeline_name=f"lakelogic_{rl_table_name}_run_log_probe",
                destination=destination_for(dlt_config),
                dataset_name=name,
            )
            with probe.sql_client() as client:
                return bool(client.has_dataset())

        # A configured dataset is used verbatim; otherwise keep an existing `run_logs`
        # (metadata_names.resolve_dlt_run_log_dataset) so history is not split.
        from lakelogic.core.metadata_names import resolve_dlt_run_log_dataset

        dataset_name = dlt_config.get("dlt_dataset_name") or resolve_dlt_run_log_dataset(_has_dataset)
        written = write_dlt(
            arrow_table,
            table_name=rl_table_name,
            config={
                **dlt_config,
                "dlt_dataset_name": dataset_name,
                "dlt_pipeline_name": f"lakelogic_{rl_table_name}_run_log",
            },
            strategy="append",
            require_credentials=False,
        )
        logger.info(f"Wrote run log via dlt to {written['target']}")
        return written["target"]

    if backend == "snowflake":
        conn = _snowflake_log_connection(metadata)
        if conn is None:
            return None

        # A warehouse has no filesystem, so the path-style fallbacks the duckdb/delta
        # branches carry do not apply — `run_log_table` here is always a real identifier
        # (`{domain_catalog}._pipeline_run_log` resolves to DB.SCHEMA.TABLE).
        cols = _RUN_LOG_TABLE_COLUMNS
        cur = conn.cursor()
        try:
            # Widen an older table rather than failing the insert. Columns were added to
            # this schema over several releases and a mesh that logged before them has a
            # narrower table; ADD COLUMN IF NOT EXISTS is a no-op when it is already there.
            _ensure_snowflake_table(cur, table_name, cols)
        finally:
            cur.close()

        _snowflake_insert(conn, table_name, [n for n, _ in cols], [record])
        logger.info(f"Wrote run log to Snowflake table {table_name}")
        return table_name

    if backend == "bigquery":
        from lakelogic.core import bigquery_tables as bqt

        bq = bqt.client(metadata)
        if bq is None:
            return None
        # `run_log_table` is `{domain_catalog}.lakelogic_run_log`, i.e. project.dataset.table.
        bqt.ensure_table(bq, table_name, _RUN_LOG_TABLE_COLUMNS)
        bqt.append_rows(bq, table_name, _RUN_LOG_TABLE_COLUMNS, [record])
        logger.info(f"Wrote run log to BigQuery table {table_name}")
        return table_name

    logger.warning(f"Unsupported run_log_backend: {backend}")
    return None


# ── SLO Checks table ──


_SLO_CHECKS_COLUMNS = [
    "check_run_id",
    "pipeline_run_id",
    "checked_at",
    "domain",
    "system",
    "layer",
    "entity",
    "check_type",
    "passed",
    "severity",
    "status",
    "message",
    "delay_minutes",
    "slo_max_minutes",
    "source_delay_minutes",
    "source_slo_max_minutes",
    "source_column_used",
    "row_count",
    "slo_min_rows",
    "slo_max_rows",
    "anomaly_ratio",
    "anomaly_baseline",
    "quality_ratio",
    "quality_severity",
    "duration_seconds",
    "details_json",
]


def _flatten_slo_check(
    result: Any,
    check_run_id: str,
    pipeline_run_id: Optional[str],
    checked_at: str,
    domain: str,
    system: str,
) -> Dict[str, Any]:
    """Flatten one SLOCheckResult into a row dict for _slo_checks."""
    return {
        "check_run_id": check_run_id,
        "pipeline_run_id": pipeline_run_id,
        "checked_at": checked_at,
        "domain": domain,
        "system": system,
        "layer": result.layer,
        "entity": result.entity,
        "check_type": result.check_type,
        "passed": result.passed,
        "severity": result.severity,
        # One plain token (slo.SLO_STATUSES) — no icons; the sentence is `message`.
        "status": result.status,
        "message": getattr(result, "message", None),
        "delay_minutes": result.delay_minutes,
        "slo_max_minutes": result.slo_max_minutes,
        "source_delay_minutes": result.source_delay_minutes,
        "source_slo_max_minutes": result.source_slo_max_minutes,
        "source_column_used": result.source_column_used,
        "row_count": result.row_count,
        "slo_min_rows": result.slo_min_rows,
        "slo_max_rows": result.slo_max_rows,
        "anomaly_ratio": result.anomaly_ratio,
        "anomaly_baseline": result.anomaly_baseline,
        "retention_period": getattr(result, "retention_period", None),
        "retention_age_minutes": getattr(result, "retention_age_minutes", None),
        "retention_limit_minutes": getattr(result, "retention_limit_minutes", None),
        "quality_ratio": result.quality_ratio,
        "quality_severity": result.quality_severity,
        "duration_seconds": result.duration_seconds,
        # WHICH RUN PRODUCED THE DATA — not what triggered the check. `pipeline_run_id` above is the execution
        # that triggered this check — null for the scheduled service-level job,
        # which is downstream of no single run. These two name the run-log row the
        # check READ, so a verdict joins back to the run that produced the data it
        # judged. Null for freshness (reads the table) and anomaly (aggregates a
        # window): neither has one run behind it.
        "produced_by_run_id": getattr(result, "produced_by_run_id", None),
        "produced_by_pipeline_run_id": getattr(result, "produced_by_pipeline_run_id", None),
        "details_json": result.model_dump_json(),
    }


#: The SLO-checks table's columns and declared types, for the warehouse backends.
_SLO_CHECKS_TABLE_COLUMNS = [
    ("check_run_id", "VARCHAR"),
    ("pipeline_run_id", "VARCHAR"),
    ("checked_at", "VARCHAR"),
    ("domain", "VARCHAR"),
    ("system", "VARCHAR"),
    ("layer", "VARCHAR"),
    ("entity", "VARCHAR"),
    ("check_type", "VARCHAR"),
    ("passed", "BOOLEAN"),
    ("severity", "VARCHAR"),
    ("status", "VARCHAR"),
    ("message", "VARCHAR"),
    ("delay_minutes", "FLOAT"),
    ("slo_max_minutes", "INTEGER"),
    ("source_delay_minutes", "FLOAT"),
    ("source_slo_max_minutes", "INTEGER"),
    ("source_column_used", "VARCHAR"),
    ("row_count", "NUMBER"),
    ("slo_min_rows", "NUMBER"),
    ("slo_max_rows", "NUMBER"),
    ("anomaly_ratio", "FLOAT"),
    ("anomaly_baseline", "FLOAT"),
    ("quality_ratio", "FLOAT"),
    ("quality_severity", "VARCHAR"),
    ("duration_seconds", "FLOAT"),
    ("details_json", "VARCHAR"),
]


def _write_slo_checks_table(
    registry: Any,
    records: List[Dict[str, Any]],
) -> Optional[str]:
    """
    Append a batch of SLO check results to the configured _slo_checks table.

    Reads slo_checks_table and slo_checks_backend from registry.storage /
    registry.metadata — mirroring the run_log_table / run_log_backend pattern.
    Pure append — no merge. check_run_id groups results from one invocation.
    """
    if not records:
        return None

    storage = getattr(registry, "storage", None)
    metadata = getattr(registry, "metadata", {}) or {}

    table_name = (getattr(storage, "slo_checks_table", None) if storage else None) or metadata.get("slo_checks_table")
    if not table_name:
        return None

    backend = (metadata.get("slo_checks_backend") or "delta").lower()

    # ── Spark ──────────────────────────────────────────────────────────────
    if backend == "spark":
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql.types import (
                BooleanType,
                DoubleType,
                LongType,
                StringType,
                StructField,
                StructType,
            )
        except Exception as exc:
            logger.warning(f"SLO checks Spark backend unavailable: {exc}")
            return None

        spark = SparkSession.builder.getOrCreate()
        schema = StructType(
            [
                StructField("check_run_id", StringType(), True),
                StructField("pipeline_run_id", StringType(), True),
                StructField("checked_at", StringType(), True),
                StructField("domain", StringType(), True),
                StructField("system", StringType(), True),
                StructField("layer", StringType(), True),
                StructField("entity", StringType(), True),
                StructField("check_type", StringType(), True),
                StructField("passed", BooleanType(), True),
                StructField("severity", StringType(), True),
                StructField("status", StringType(), True),
                StructField("message", StringType(), True),
                StructField("delay_minutes", DoubleType(), True),
                StructField("slo_max_minutes", LongType(), True),
                StructField("source_delay_minutes", DoubleType(), True),
                StructField("source_slo_max_minutes", LongType(), True),
                StructField("source_column_used", StringType(), True),
                StructField("row_count", LongType(), True),
                StructField("slo_min_rows", LongType(), True),
                StructField("slo_max_rows", LongType(), True),
                StructField("anomaly_ratio", DoubleType(), True),
                StructField("anomaly_baseline", DoubleType(), True),
                StructField("retention_period", StringType(), True),
                StructField("retention_age_minutes", DoubleType(), True),
                StructField("retention_limit_minutes", LongType(), True),
                StructField("quality_ratio", DoubleType(), True),
                StructField("quality_severity", StringType(), True),
                StructField("duration_seconds", DoubleType(), True),
                StructField("produced_by_run_id", StringType(), True),
                StructField("produced_by_pipeline_run_id", StringType(), True),
                StructField("details_json", StringType(), True),
            ]
        )
        df = spark.createDataFrame([_coerce_to_schema(r, schema) for r in records], schema=schema)
        # Same format as the run log beside it: Iceberg on Dataproc / Glue, Delta elsewhere.
        table_format = metadata.get("slo_checks_table_format") or metadata.get("run_log_table_format") or "delta"
        if spark.catalog.tableExists(table_name):
            # mergeSchema: this table is APPEND-ONLY and long-lived, so a table
            # created before a column existed is the normal case, not an edge one.
            # Without it, adding `produced_by_run_id` would make every append fail
            # against the 92 rows already written under the older schema — the
            # check would run, produce a correct verdict, and lose it on write.
            (df.write.mode("append").format(table_format).option("mergeSchema", "true").saveAsTable(table_name))
        else:
            df.write.mode("overwrite").format(table_format).saveAsTable(table_name)
        logger.info(f"Wrote {len(records)} SLO check rows to Spark table {table_name}")
        return table_name

    # ── DuckDB ─────────────────────────────────────────────────────────────
    if backend == "duckdb":
        try:
            from lakelogic.engines.duckdb_version import open_file
        except Exception as exc:
            logger.warning(f"SLO checks DuckDB backend unavailable: {exc}")
            return None

        # Same convenience as the run_log path-style fix: when the configured
        # slo_checks_table looks like a filesystem path (e.g. resolved from
        # `{slo_checks_path}` → `./lakehouse_polars/marketplace/_slo_checks`),
        # treat it as the directory for the .duckdb file and use a default
        # `slo_checks` table inside. Avoids `Parser Error: syntax error at "/"`.
        _looks_like_path = "/" in table_name or "\\" in table_name or table_name.startswith(".") or "://" in table_name

        if _looks_like_path:
            dir_path = Path(str(table_name))
            dir_path.mkdir(parents=True, exist_ok=True)
            db_path = _mn_resolve_local_file("slo_checks", dir_path, "duckdb")
            schema_name = None
            table_only = "slo_checks" if _mn_is_legacy("slo_checks", db_path) else _mn_table("slo_checks")
        else:
            db_path = (
                metadata.get("slo_checks_database")
                or metadata.get("run_log_database")
                or _mn_db("slo_checks", "duckdb")
            )
            db_path = Path(db_path)
            db_path.parent.mkdir(parents=True, exist_ok=True)

            tbl = _prepare_table_name(table_name, "duckdb")
            parts = tbl.split(".")
            schema_name = parts[-2] if len(parts) >= 2 else None
            table_only = parts[-1]
        con = open_file(db_path)
        if schema_name:
            schema_ref = _duckdb_schema_ref(con, schema_name)
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_ref}")
            full_table = f"{schema_ref}.{table_only}"
        else:
            full_table = table_only
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {full_table} (
                check_run_id VARCHAR, pipeline_run_id VARCHAR, checked_at VARCHAR,
                domain VARCHAR, system VARCHAR, layer VARCHAR, entity VARCHAR,
                check_type VARCHAR, passed BOOLEAN, severity VARCHAR, status VARCHAR,
                message VARCHAR,
                delay_minutes DOUBLE, slo_max_minutes BIGINT,
                source_delay_minutes DOUBLE, source_slo_max_minutes BIGINT,
                source_column_used VARCHAR, row_count BIGINT,
                slo_min_rows BIGINT, slo_max_rows BIGINT,
                anomaly_ratio DOUBLE, anomaly_baseline DOUBLE,
                quality_ratio DOUBLE, quality_severity VARCHAR,
                duration_seconds DOUBLE, details_json VARCHAR
            )
        """)
        # A table created before `message` existed is the normal case (append-only,
        # long-lived); widen it rather than fail every insert.
        con.execute(f"ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS message VARCHAR")
        placeholders = ", ".join(["?"] * len(_SLO_CHECKS_COLUMNS))
        for rec in records:
            values = [rec.get(c) for c in _SLO_CHECKS_COLUMNS]
            con.execute(
                f"INSERT INTO {full_table} ({', '.join(_SLO_CHECKS_COLUMNS)}) VALUES ({placeholders})",
                values,
            )
        con.close()
        logger.info(f"Wrote {len(records)} SLO check rows to DuckDB {db_path}:{full_table}")
        return f"{db_path}:{full_table}"

    # ── SQLite ─────────────────────────────────────────────────────────────
    if backend == "sqlite":
        import sqlite3

        db_path = metadata.get("slo_checks_database") or _mn_db("slo_checks", "sqlite")
        db_path = Path(db_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)

        tbl = _prepare_table_name(table_name, "sqlite")
        con = sqlite3.connect(str(db_path))
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {tbl} (
                check_run_id TEXT, pipeline_run_id TEXT, checked_at TEXT,
                domain TEXT, system TEXT, layer TEXT, entity TEXT,
                check_type TEXT, passed INTEGER, severity TEXT, status TEXT,
                message TEXT,
                delay_minutes REAL, slo_max_minutes INTEGER,
                source_delay_minutes REAL, source_slo_max_minutes INTEGER,
                source_column_used TEXT, row_count INTEGER,
                slo_min_rows INTEGER, slo_max_rows INTEGER,
                anomaly_ratio REAL, anomaly_baseline REAL,
                quality_ratio REAL, quality_severity TEXT,
                duration_seconds REAL, details_json TEXT
            )
        """)
        # SQLite has no ADD COLUMN IF NOT EXISTS: widen an older table explicitly.
        _existing = {row[1] for row in con.execute(f"PRAGMA table_info({tbl})").fetchall()}
        if "message" not in _existing:
            con.execute(f"ALTER TABLE {tbl} ADD COLUMN message TEXT")
        placeholders = ", ".join(["?"] * len(_SLO_CHECKS_COLUMNS))
        for rec in records:
            values = [
                int(rec[c]) if c == "passed" and rec.get(c) is not None else rec.get(c) for c in _SLO_CHECKS_COLUMNS
            ]
            con.execute(
                f"INSERT INTO {tbl} ({', '.join(_SLO_CHECKS_COLUMNS)}) VALUES ({placeholders})",
                values,
            )
        con.commit()
        con.close()
        logger.info(f"Wrote {len(records)} SLO check rows to SQLite {db_path}:{tbl}")
        return f"{db_path}:{tbl}"

    # ── Delta (default) ────────────────────────────────────────────────────
    if backend == "delta":
        table_name = table_name.replace("\\", "/")

        if not table_name or table_name == "None" or "{" in table_name:
            logger.warning(
                f"SLO checks table path not fully resolved: '{table_name}'. "
                f"Check that metadata.slo_checks_table template variables are defined."
            )
            return None

        try:
            import pyarrow as pa
            from deltalake import DeltaTable, write_deltalake
        except ImportError as exc:
            logger.warning(f"SLO checks Delta backend requires 'deltalake' and 'pyarrow': {exc}")
            return None

        storage_options = _build_cloud_opts(table_name) if _is_cloud_path(table_name) else None

        schema = pa.schema(
            [
                ("check_run_id", pa.string()),
                ("pipeline_run_id", pa.string()),
                ("checked_at", pa.string()),
                ("domain", pa.string()),
                ("system", pa.string()),
                ("layer", pa.string()),
                ("entity", pa.string()),
                ("check_type", pa.string()),
                ("passed", pa.bool_()),
                ("severity", pa.string()),
                ("status", pa.string()),
                ("message", pa.string()),
                ("delay_minutes", pa.float64()),
                ("slo_max_minutes", pa.int64()),
                ("source_delay_minutes", pa.float64()),
                ("source_slo_max_minutes", pa.int64()),
                ("source_column_used", pa.string()),
                ("row_count", pa.int64()),
                ("slo_min_rows", pa.int64()),
                ("slo_max_rows", pa.int64()),
                ("anomaly_ratio", pa.float64()),
                ("anomaly_baseline", pa.float64()),
                ("quality_ratio", pa.float64()),
                ("quality_severity", pa.string()),
                ("duration_seconds", pa.float64()),
                ("details_json", pa.string()),
            ]
        )

        arrays = []
        for field in schema:
            vals = [rec.get(field.name) for rec in records]
            arrays.append(pa.array(vals, type=field.type))
        arrow_table = pa.table(arrays, schema=schema)

        import time
        import random

        for attempt in range(5):
            try:
                try:
                    DeltaTable(table_name, storage_options=storage_options)
                    exists = True
                except Exception:
                    exists = False

                write_deltalake(
                    table_name,
                    arrow_table,
                    mode="append" if exists else "overwrite",
                    storage_options=storage_options,
                    # merge on append: a table written before `message` existed must
                    # widen, not reject the batch.
                    schema_mode="overwrite" if not exists else "merge",
                )
                logger.info(f"Wrote {len(records)} SLO check rows to Delta {table_name}")
                return table_name
            except Exception as exc:
                if attempt == 4:
                    logger.warning(f"Failed to write SLO checks to Delta {table_name}: {exc}")
                    return None
                time.sleep((2**attempt) * 0.1 + random.uniform(0.05, 0.2))

    if backend == "snowflake":
        conn = _snowflake_log_connection(metadata)
        if conn is None:
            return None

        cols = _SLO_CHECKS_TABLE_COLUMNS
        cur = conn.cursor()
        try:
            _ensure_snowflake_table(cur, table_name, cols)
        finally:
            cur.close()

        _snowflake_insert(conn, table_name, _SLO_CHECKS_COLUMNS, records)
        logger.info(f"Wrote {len(records)} SLO check rows to Snowflake table {table_name}")
        return table_name

    if backend == "bigquery":
        from lakelogic.core import bigquery_tables as bqt

        bq = bqt.client(metadata)
        if bq is None:
            return None
        bqt.ensure_table(bq, table_name, _SLO_CHECKS_TABLE_COLUMNS)
        bqt.append_rows(bq, table_name, _SLO_CHECKS_TABLE_COLUMNS, records)
        logger.info(f"Wrote {len(records)} SLO check rows to BigQuery table {table_name}")
        return table_name

    logger.warning(f"Unsupported slo_checks_backend: {backend}")
    return None


def write_slo_checks(
    registry: Any,
    results: List[Any],
    check_run_id: str,
    pipeline_run_id: Optional[str] = None,
) -> Optional[str]:
    """
    Write SLO check results to the configured _slo_checks table.

    Args:
        registry:        DomainRegistry instance.
        results:         List of SLOCheckResult from SLOValidator.run_checks().
        check_run_id:    UUID grouping all results from one run_checks() call.
        pipeline_run_id: Optional FK to run_log — set when triggered post-pipeline,
                         None when running independently on a schedule.

    Returns:
        Table identifier written to, or None if not configured / write failed.
    """
    if not results:
        return None

    checked_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    domain = getattr(registry, "domain", "")
    system = getattr(registry, "system", "")

    records = [
        plain_record(_flatten_slo_check(r, check_run_id, pipeline_run_id, checked_at, domain, system)) for r in results
    ]
    return _write_slo_checks_table(registry, records)


# ── Public API ──


# ── Failure context ──────────────────────────────────────────────────────────

_TRACEBACK_LIMIT = 2000
_MESSAGE_LIMIT = 500


def _sanitise_frame_path(path: str) -> str:
    """Shorten an absolute path to something portable and non-identifying.

    A frame reads `/local_disk0/.ephemeral_nfs/envs/pythonEnv-1929f34d-63a1-4fd1-.../
    site-packages/lakelogic/pipeline/runner.py`, of which only the last part means
    anything — and the rest leaks the host's directory layout into a table that is
    read by people who cannot see that host.
    """
    normalised = str(path).replace(chr(92), "/")
    for marker in ("/site-packages/", "/dist-packages/", "/Workspace/", "/lakelogic/"):
        idx = normalised.rfind(marker)
        if idx != -1:
            keep = normalised[idx + 1 :] if marker != "/lakelogic/" else normalised[idx + 1 :]
            return keep
    return normalised.rsplit("/", 2)[-1] if "/" in normalised else normalised


def capture_failure(exc: BaseException) -> Dict[str, Any]:
    """Split a failure into a groupable message, a locating traceback and a version.

    Three fields rather than one string, because they are read differently:

    * ``error_message`` — the exception's FIRST LINE only. It is the grouping key:
      the same fault across two datasets must produce the same text, and a traceback
      never does (line numbers, temp paths, run ids all vary). It is also what the
      incident card shows as a headline.
    * ``error_traceback`` — where the code actually failed. Its absence is why a
      Python failure recorded 31 characters (``'Column' object is not callable``)
      while a JVM failure recorded 2000 characters of Scala frames: the frames were
      never attached, so the one question worth asking — which line? — was
      unanswerable from the log.
    * ``lakelogic_version`` — which build produced it, as a column rather than prose
      so "failures by version" is a query and not a text search.
    """
    import traceback as _tb

    message = str(exc).strip().splitlines()
    first_line = message[0] if message else exc.__class__.__name__

    frames = []
    for frame in _tb.extract_tb(exc.__traceback__):
        frames.append(f"{_sanitise_frame_path(frame.filename)}:{frame.lineno} in {frame.name}")
    # Keep the DEEPEST frames: the raising site identifies the bug, while the outer
    # ones are the same pipeline scaffolding on every failure.
    # The message line is capped so a multi-kilobyte JVM first line cannot push
    # the frames out of the capped traceback. Icons are display, not data.
    first_line = plain_text(first_line) or exc.__class__.__name__
    rendered = f"{exc.__class__.__name__}: {first_line[:_MESSAGE_LIMIT]}\n" + "\n".join(frames[-12:])

    return {
        "error_message": first_line[:_MESSAGE_LIMIT],
        "error_traceback": rendered[:_TRACEBACK_LIMIT],
        "lakelogic_version": _lakelogic_version(),
    }


def _lakelogic_version() -> Optional[str]:
    try:
        import lakelogic

        return getattr(lakelogic, "__version__", None)
    except Exception:  # pragma: no cover - version is best-effort, never fatal
        return None


def emit_slo_report(
    registry: Any,
    results: Any,
    *,
    environment: str = "dev",
    pipeline_run_id: Optional[str] = None,
    timeout: float = 15.0,
    check_run_id: Optional[str] = None,
    record_type: str = "slo_check",
    engine: str = "slo",
) -> int:
    """Send SLO results to the Observatory through the SAME path the pipeline uses.

    `record_type` / `engine` name WHICH check this is. The Retention Check sends its results
    as `record_type="retention_check", engine="retention"`: retention is a compliance control,
    not a service level, and the platform reads `slo_json.retention` off those rows for the
    Retention page while counting neither kind as a pipeline run.

    WHY NOT `RemoteObserver`
    The standalone SLO notebook reported via `RemoteObserver`, which is a different
    mechanism entirely: off unless `LAKELOGIC_REMOTE_OBSERVER=true`, addressed by
    `LINEAGELOGIC_REPORT_URL` (an env var nothing sets), and posting a
    `{"type": "slo"}` body the platform has no handler for. The notebook even
    checked `registry.cloud.report_url` and then constructed the observer WITHOUT
    passing it. Net effect: 0 of 2,082 recorded runs ever carried an SLO result.

    This uses the pipeline's route instead — `resolve_observatory_config`, the same
    `X-API-Key` header, the same endpoint, the same spool-on-transient behaviour —
    and shapes the body as `RunLogIngest`, writing the result under
    `run_metadata.slo_json` - the key `_metadata_slo()` actually reads. No platform
    change needed.

    ONE ROW PER ENTITY, not one per run: Data Products is keyed by dataset, so a
    single combined row could not say which product met its objective.

    WHICH IS WHY THE ROWS MUST CARRY `check_run_id`
    Splitting by entity is right for the product page and wrong for everything that
    needs to reason about the INVOCATION. `run_checks()` mints a `check_run_id` for
    each pass and it reached the Delta table only, so the platform received N
    independent posts with nothing joining them: it could not say "14 of 51 objectives
    breached" (it never saw the 51) and could not send one notification per run instead
    of one per entity. Stamping the id — and the run's own totals, which are computable
    right here from `results` — closes that without giving up the per-entity row.

    Pass either the results list or the whole ``SLOReport``; the report carries the id,
    so a caller that already has one needs no other change.

    WHY THE BUDGET IS NOT THE PIPELINE'S 3s
    `write_run_log` justifies its 3s as "short timeout to prevent blocking the
    pipeline" — it is a side-effect bolted onto real work, so it must not slow the
    load down. That reasoning does not transfer: REPORTING IS THIS JOB'S ONLY
    PURPOSE. A check that measured everything correctly and then spooled the answer
    because the endpoint took 3.1s has failed at the one thing it was scheduled to
    do. The budget is per row and the breaker below bounds the worst case.

    Returns the number of rows accepted.
    """
    import time as _time

    import requests as _requests

    from .observatory_spool import flush_spool, resolve_observatory_config, spool_payload

    # Duck-typed so `emit_slo_report(registry, report)` and
    # `emit_slo_report(registry, report.results)` both work — the first carries the
    # check_run_id for free, the second keeps every existing caller compiling.
    if check_run_id is None:
        check_run_id = getattr(results, "check_run_id", None) or None
    results = getattr(results, "results", results)

    # The run's own denominator. A notification saying "14 of 51 objectives breached"
    # needs the 51, and only this side of the wire knows it: each posted row sees one
    # entity. Computed, never guessed — an unmeasured denominator is worse than none.
    _all = list(results or [])
    _total_objectives = len(_all)
    # `passed is None` is NOT_SET (no target declared): unmeasured, never a breach.
    _breached_objectives = sum(1 for r in _all if getattr(r, "passed", False) is False)

    observatory_cfg = resolve_observatory_config(getattr(registry, "observatory", None))
    # A local run with no endpoint (LakeLogic's own demo refresh) writes each row the live send
    # would post as `<dir>/ingest_<record_type>_<entity>.json`, as `_write_local_ingest_file` does.
    local_dir = os.environ.get(LOCAL_RUN_LOG_DIR_ENV, "").strip()
    if (observatory_cfg and observatory_cfg.get("enabled")) or not local_dir:
        local_dir = ""
    else:
        observatory_cfg = {"enabled": True, "endpoint": None, "environments": []}
    if not (observatory_cfg and observatory_cfg.get("enabled")):
        logger.info("SLO report not sent: observatory is not enabled for this registry.")
        return 0

    endpoint = observatory_cfg.get("endpoint")
    if not endpoint and not local_dir:
        logger.warning("SLO report not sent: observatory is enabled but has no endpoint.")
        return 0

    # SAME GATING AS THE PIPELINE, SAME DIAGNOSTIC.
    # `write_run_log` honours the block's `environments` filter and prints its
    # resolved config BEFORE dialling, so a failure tells you whether the config
    # even resolved. This path did neither: it pushed from every environment and
    # its first sign of trouble was a timeout, indistinguishable from a bad key.
    #
    # `emit_on` deliberately does NOT transfer. It filters on a pipeline RUN's
    # status, and the analogue here would drop passing SLO rows — but a met
    # objective is exactly the evidence Data Products needs. Only the environment
    # filter has the same meaning on both paths.
    target_envs = observatory_cfg.get("environments", [])
    if target_envs and environment not in target_envs:
        logger.info(f"SLO report not sent: environment={environment} is not in {target_envs}.")
        return 0

    logger.info(
        f"📡 SLO report: config resolved (endpoint={bool(endpoint)}, "
        f"key={bool(observatory_cfg.get('api_key'))}, env={environment})"
    )

    headers = {"Content-Type": "application/json"}
    api_key = observatory_cfg.get("api_key")
    if api_key:
        headers["X-API-Key"] = api_key

    # Group the flat result list by the entity it is about.
    # The SOURCE reading of an entity is its own row (tier "source"): merged with the bronze
    # copy's retention, a source holding old records would read as bronze breaching.
    by_entity: Dict[Any, list] = {}
    for r in results or []:
        name = getattr(r, "entity", "") or "unknown"
        key = (name, "source") if getattr(r, "layer", None) == "source" else name
        by_entity.setdefault(key, []).append(r)

    # ONE POST PER ENTITY IS THE PIPELINE'S SHAPE; THE LOOP IS WHAT'S NEW.
    # `write_run_log` posts once per invocation, so a dead endpoint costs it one
    # 3s timeout and one warning. Here the same code runs 13+ times in a row: the
    # notebook stalled ~40s and printed the identical "unreachable" line for every
    # entity, which reads as 13 problems instead of one. Once the transport has
    # failed, stop dialling — spool the rest with no network call and say it once.
    accepted = 0
    unreachable: Optional[str] = None
    buffered: list = []
    for entity, entity_results in by_entity.items():
        if isinstance(entity, tuple):
            entity = entity[0]
        # Shape the sections `_slo_signal_counts` reads: a section counts as
        # CONFIGURED when it carries a threshold or an explicit pass.
        slo_obj: Dict[str, Any] = {}
        for r in entity_results:
            kind = getattr(r, "check_type", "freshness") or "freshness"
            if getattr(r, "passed", False) is None and getattr(r, "layer", None) == "source":
                # The source could not be measured, and says why. No `pass`: it is neither.
                slo_obj[kind] = {
                    "not_measurable": (getattr(r, "message", "") or "").replace("not measurable: ", ""),
                    "period": getattr(r, "retention_period", None),
                    "limit_minutes": getattr(r, "retention_limit_minutes", None),
                    "source": getattr(r, "retention_source", None),
                }
                continue
            if getattr(r, "passed", False) is None:
                # NOT_SET: no target, so no configured section. Sending `pass: false`
                # would count as a breach; `pass: true` as a met promise nobody made.
                continue
            section: Dict[str, Any] = {"pass": bool(getattr(r, "passed", False))}
            delay = getattr(r, "delay_minutes", None)
            threshold_min = getattr(r, "slo_max_minutes", None)
            if delay is not None:
                section["seconds"] = float(delay) * 60.0
            if threshold_min is not None:
                section["threshold_seconds"] = float(threshold_min) * 60.0
            if getattr(r, "row_count", None) is not None:
                section["rows"] = r.row_count
            if getattr(r, "slo_min_rows", None) is not None:
                section["min"] = r.slo_min_rows
            if getattr(r, "slo_max_rows", None) is not None:
                section["max"] = r.slo_max_rows
            # Retention reached the platform as `{"pass": true}` and nothing else,
            # because the section is built from delay_minutes/slo_max_minutes and
            # retention leaves both null. A bare boolean cannot answer "how close to
            # the limit are we" — the question anyone asks before a breach.
            if getattr(r, "retention_age_minutes", None) is not None:
                section["age_minutes"] = r.retention_age_minutes
                section["limit_minutes"] = r.retention_limit_minutes
                section["period"] = r.retention_period
                # Which column measured age, where the promise came from (contract or
                # layer), and whether that column is a record's age or a load time.
                if getattr(r, "source_column_used", None):
                    section["column"] = r.source_column_used
                if getattr(r, "retention_source", None):
                    section["source"] = r.retention_source
                if getattr(r, "retention_evidence", None):
                    section["evidence"] = r.retention_evidence
                if getattr(r, "layer", None) == "source" and getattr(r, "latest_ts", None):
                    section["oldest"] = r.latest_ts
            # The run this section's verdict is about, carried to the platform so
            # the correlation survives the trip. `_slo_signal_counts` ignores keys
            # it does not know, so adding these cannot change configured/passing.
            if getattr(r, "produced_by_run_id", None):
                section["produced_by_run_id"] = r.produced_by_run_id
            if getattr(r, "produced_by_pipeline_run_id", None):
                section["produced_by_pipeline_run_id"] = r.produced_by_pipeline_run_id
            if getattr(r, "anomaly_ratio", None) is not None:
                section["anomaly_ratio"] = r.anomaly_ratio
                section["anomaly_baseline"] = r.anomaly_baseline
                # The rule the drift verdict was judged against, riding WITH it — so the
                # platform draws the exact line that fired instead of recomputing one, and a
                # config change never re-judges this run (core/volume_baseline.py).
                for _key in (
                    "anomaly_floor",
                    "anomaly_ceiling",
                    "anomaly_method",
                    "anomaly_seasonal",
                    "anomaly_samples",
                    "anomaly_environment",
                    "anomaly_severity",
                ):
                    if getattr(r, _key, None) is not None:
                        section[_key] = getattr(r, _key)
            # Quality reached the platform as `{"pass": true}` and nothing else — the
            # identical shape retention had before the block above was written, and for
            # the identical reason: the section is built from freshness's fields, and
            # quality populates none of them. A bare boolean cannot answer "how far below
            # the floor were we", which is the question asked before and after a breach.
            #
            # The floor rides WITH the verdict rather than being joined from the domain
            # config at read time. Raising a floor from 0.95 to 0.99 must not retroactively
            # fail every evaluation that met the promise in force when it ran.
            if getattr(r, "quality_ratio", None) is not None:
                section["good_ratio"] = r.quality_ratio
                section["min_good_ratio"] = getattr(r, "quality_min_ratio", None)
                if getattr(r, "quality_quarantine_ratio", None) is not None:
                    section["quarantine_ratio"] = r.quality_quarantine_ratio
                    section["max_quarantine_ratio"] = getattr(r, "quality_max_quarantine_ratio", None)
                if getattr(r, "quality_severity", None):
                    section["severity_band"] = r.quality_severity
            if getattr(r, "duration_seconds", None) is not None:
                section["duration_seconds"] = r.duration_seconds

            # SEVERAL RESULTS SHARE A check_type, AND REPLACING LOSES EVIDENCE.
            # Bounds and drift are both `row_count`: one says "915 rows, within
            # 1..500000", the other "0.3x the 14-run median". Wholesale replacement
            # kept only the later one, so a drift breach arrived with no thresholds
            # and a bounds pass erased the drift ratio entirely.
            #
            # Union the evidence, and AND the verdicts so a failure on either side
            # fails the section — a passing sibling must never mask a breach.
            existing = slo_obj.get(kind)
            if existing is None:
                slo_obj[kind] = section
            else:
                merged = dict(existing)
                merged.update({k: v for k, v in section.items() if v is not None})
                merged["pass"] = bool(existing.get("pass", True)) and bool(section.get("pass", True))
                slo_obj[kind] = merged

        layer = next((getattr(r, "layer", None) for r in entity_results), None)
        all_passed = all(getattr(r, "passed", False) is not False for r in entity_results)

        payload = {
            "contract_name": entity,
            "dataset": entity,
            # An SLO check reads tables; it writes none. Counts stay 0 and the status
            # describes the CHECK, so this row is never mistaken for a data load.
            "status": "success" if all_passed else "failed",
            "engine": engine,
            "tier": layer,
            "pipeline_run_id": pipeline_run_id or None,
            "metadata": {
                # `slo_json`, NOT `slo`. The platform's reader is
                #     _metadata_slo(): metadata.get("slo_json") or metadata.get("slos")
                # and every `get("slo")` in the SaaS reads the DECLARED objective from
                # contract config, not a run's result. Emitting `slo` put 36 records in
                # the database that no code path could see: the products drawer kept
                # saying "No objectives configured - not evaluated" while the evidence
                # sat one key away. The section SHAPE below is already what
                # `_slo_signal_counts` reads (pass / threshold_seconds / min / max).
                "slo_json": slo_obj,
                "environment": environment,
                "domain": getattr(registry, "domain", None),
                "system": getattr(registry, "system", None),
                "record_type": record_type,
                # The invocation these rows belong to, so the platform can group them
                # back together — one notification per check run rather than per entity.
                "check_run_id": check_run_id,
                "check_run_objectives": _total_objectives,
                "check_run_breached": _breached_objectives,
                "lakelogic_version": _lakelogic_version(),
            },
        }

        # Endpoint already proven down this run — buffer without re-dialling.
        if local_dir:
            try:
                safe = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{record_type}_{entity}_{layer or ''}")
                target = Path(local_dir) / f"ingest_{safe}.json"
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(json.dumps(plain_value(payload), default=str), encoding="utf-8")
                accepted += 1
            except Exception as exc:  # telemetry must never break a run
                logger.warning(f"Could not write the local SLO file for {entity}: {exc}")
            continue
        if unreachable is not None:
            spool_payload(observatory_cfg, payload)
            buffered.append(entity)
            continue

        try:
            _t0 = _time.monotonic()
            try:
                resp = _requests.post(endpoint, json=payload, headers=headers, timeout=timeout)
            except Exception:
                # ONE RETRY BEFORE CONDEMNING THE ENDPOINT. A first call from a cold
                # cluster pays DNS + TLS + whatever the tunnel needs to wake; the
                # second is warm. Tripping the breaker on a single cold attempt would
                # spool the whole report over a hiccup.
                resp = _requests.post(endpoint, json=payload, headers=headers, timeout=timeout)
            _elapsed_ms = int((_time.monotonic() - _t0) * 1000)
            if resp.status_code < 300:
                accepted += 1
                if accepted == 1:
                    # First success only: the number that says whether the budget is
                    # the problem. Absent this, a timeout is indistinguishable from a
                    # server that is merely slow.
                    logger.info(f"📡 SLO report: first row accepted in {_elapsed_ms}ms.")
            elif resp.status_code in (408, 429) or resp.status_code >= 500:
                # Server-side, not payload-specific: the next entity would hit the
                # same wall, so trip the breaker rather than repeat it per row.
                spool_payload(observatory_cfg, payload)
                buffered.append(entity)
                unreachable = f"HTTP {resp.status_code}"
            else:
                # 4xx is about THIS payload (bad body / auth), so keep going —
                # and retrying wouldn't help, so it is not buffered.
                logger.warning(f"Observatory rejected {entity}: {resp.status_code} {resp.text[:200]}")
        except Exception as exc:
            spool_payload(observatory_cfg, payload)
            buffered.append(entity)
            unreachable = str(exc)

    if unreachable:
        logger.warning(
            f"📡 Observatory unreachable ({unreachable}); "
            f"{len(buffered)} SLO row(s) buffered for retry on a later run: "
            f"{', '.join(buffered[:5])}{'…' if len(buffered) > 5 else ''}"
        )
    if accepted and endpoint:
        flush_spool(observatory_cfg, endpoint, headers)
    logger.info(f"SLO report: {accepted}/{len(by_entity)} entity rows accepted by the Observatory.")
    return accepted


def build_observatory_payload(
    report: Dict[str, Any], contract: Any, status: str, observatory_cfg: Dict[str, Any]
) -> Dict[str, Any]:
    """The ``POST /run-logs/ingest`` payload for one run report.

    One builder for the live send and the replay from the run-log table
    (``telemetry_replay``), so an imported run carries exactly what a live one would.
    ``contract`` may be None on replay: the rule counts, per-rule results and the contract
    fingerprint are then omitted (not reported), never zeroed.
    """
    # ── Map engine report → RunLogIngest schema ──────────────
    _counts = report.get("counts") or {}
    _counts_good = _counts.get("good") or report.get("counts_good", 0) or 0
    _counts_source = _counts.get("source") or report.get("counts_source", 0) or 0
    _counts_quarantined = _counts.get("quarantined") or report.get("counts_quarantined", 0) or 0
    _counts_total = _counts.get("total") or report.get("counts_total", 0) or 0

    _quality_score = float(_counts_good) / float(_counts_source) if _counts_source > 0 else 1.0

    # Rule attribution: which rules failed and how often. Built from the
    # rule-annotation columns only — name, SQL, category, count. Failing
    # source rows are never captured or transmitted. The payload field is
    # named `quarantined_rows` for wire compatibility; it holds no rows.
    #
    # Sent by DEFAULT. It used to be gated behind `include_quarantine_sample`,
    # whose name implied it carried records — so it was defaulted off, and the
    # SaaS's whole failure-attribution path was dead for a default install:
    # a run reported "150 rows quarantined" with nothing saying which rule.
    # An explicit `include_quarantine_sample: false` is still honoured for
    # anyone who set it; the key is deprecated, not removed, because it ships
    # in existing _domain.yaml files.
    _raw_failures = report.get("row_rule_failures") or []
    _opted_out = observatory_cfg.get("include_quarantine_sample") is False
    _rule_failures = None if _opted_out else (_raw_failures[:50] or None)
    _rule_failures_truncated = bool(_rule_failures) and len(_raw_failures) > 50

    # Dataset-level rule outcomes carry their own pass/fail.
    _dataset_rules = report.get("dataset_rules") or []
    _drift = report.get("schema_drift") or {}

    _rules_evaluated = _rules_passed = _rules_failed = None
    try:
        _quality_cfg = getattr(contract, "quality", None)
        _row_rules = list(getattr(_quality_cfg, "row_rules", None) or []) if _quality_cfg else []
        _cfg_dataset_rules = list(getattr(_quality_cfg, "dataset_rules", None) or []) if _quality_cfg else []
        _rules_evaluated, _rules_passed, _rules_failed = compute_rule_counts(
            _row_rules, _cfg_dataset_rules, _dataset_rules, _raw_failures
        )
    except Exception:  # pragma: no cover - counts are best-effort, never fatal
        _rules_evaluated = _rules_passed = _rules_failed = None

    # Per-rule results (#570): every declared rule's own verdict, so the platform
    # can keep a history per rule — the failures list alone made a passing rule
    # invisible. Best-effort: absent rather than wrong.
    _rule_results = _rules_fp = None
    try:
        _q = getattr(contract, "quality", None)
        _rr = list(getattr(_q, "row_rules", None) or []) if _q else []
        _dr = list(getattr(_q, "dataset_rules", None) or []) if _q else []
        _checked = (_counts_good + _counts_quarantined) if (_counts_good or _counts_quarantined) else None
        _rule_results = (
            build_rule_results(
                _rr,
                _dr,
                _dataset_rules,
                _raw_failures,
                _checked,
                run_failed=(status == "failed" and not _raw_failures and not _counts_good),
            )
            or None
        )
        _rules_fp = rules_fingerprint(_rr, _dr)
    except Exception:  # pragma: no cover - never fatal
        _rule_results = _rules_fp = None

    # Contract version + a schema fingerprint, so the SaaS can correlate
    # an incident to the contract revision that shipped it (feeds
    # breaking-change / drift attribution). Fingerprint is best-effort.
    _contract_version = report.get("contract_version")
    _contract_fp = None
    try:
        import hashlib as _hashlib

        _fields = None
        _model = getattr(contract, "model", None)
        if _model is not None:
            _fields = getattr(_model, "fields", None)
        if _fields:
            _sig = ",".join(sorted(f"{getattr(fld, 'name', '')}:{getattr(fld, 'type', '')}" for fld in _fields))
            _contract_fp = _hashlib.sha256(f"{_contract_version or ''}|{_sig}".encode("utf-8")).hexdigest()[:16]
    except Exception:
        _contract_fp = None

    payload = {
        # `contract_name` stays a fallback chain for backward
        # compatibility: receivers built against it must keep working.
        "contract_name": report.get("contract") or report.get("dataset"),
        # ...but the dataset ALSO travels under its own name.
        #
        # Collapsing both into `contract_name` meant the receiver was
        # handed either a display name ("Bronze - RideFlow Rider
        # Profiles") or a table name ("bronze_rideflow_driver_profiles")
        # with no way to tell which. A platform matching that string
        # against its contract catalogue resolved 1 run in 4,219.
        #
        # This is the only contract identity an OSS run can supply: a
        # platform-side contract id cannot cross the boundary, because
        # LakeLogic runs for people who have no platform account. Sent
        # alongside domain/system/data_layer, it identifies the contract
        # by the table the run actually wrote.
        "dataset": report.get("dataset"),
        "status": status,
        "engine": report.get("engine"),
        "tier": report.get("data_layer"),
        "started_at": report.get("start_time"),
        "finished_at": report.get("end_time"),
        "duration_seconds": report.get("run_duration_seconds"),
        "rows_input": _counts_source,
        "rows_valid": _counts_good,
        "rows_quarantined": _counts_quarantined,
        "rows_output": _counts_total,
        "quality_score": round(_quality_score, 6),
        "error_message": report.get("error_message"),
        # The platform has carried an `error_traceback` column since its
        # telemetry carve; nothing ever filled it, because nothing sent it.
        # Without frames the receiving end can only re-print the message it
        # was given, which is why triage there could not name a code location.
        "error_traceback": report.get("error_traceback"),
        # Deliberately NOT populated. The consumer treats a non-empty
        # `quarantined_rows` as "the client enumerated its own signals" and
        # creates one per entry, skipping the aggregate-promotion branch —
        # the branch that actually understands this emitter's field names and
        # attaches the run's rows_quarantined. Sending the list here therefore
        # made attribution WORSE than omitting it. Attribution travels in
        # metadata.row_rule_failures, which that branch reads.
        "quarantined_rows": None,
        "metadata": {
            "domain": report.get("domain"),
            "system": report.get("system"),
            "environment": report.get("environment"),
            "source_path": report.get("source_path"),
            "pipeline_run_id": report.get("pipeline_run_id"),
            "run_id": report.get("run_id"),
            "slo_json": report.get("slo_json"),
            "contract_version": _contract_version,
            "lakelogic_version": report.get("lakelogic_version") or _lakelogic_version(),
            "contract_fingerprint": _contract_fp,
            # A reprocess run: the request and table it carried out, its window and the
            # before/after counts (counts only, never values), so LakeLogic can show where each
            # table stands on a request without reading the platform's run log.
            "stage": report.get("stage"),
            "incremental_metadata": (
                {k: v for k, v in (report.get("incremental_metadata") or {}).items() if str(k).startswith("reprocess_")}
                or None
            )
            if isinstance(report.get("incremental_metadata"), dict)
            else None,
            # Rows that left the pipeline WITHOUT being quarantined, and
            # why. `rows_input` minus `rows_output` was previously an
            # unexplained gap on the platform (4,572 in, 3,166 out, 1,406
            # unaccounted), which reads as data loss even when a declared
            # `deduplicate:` is doing its job. Sent under metadata rather
            # than as top-level fields because the receiver validates and
            # DISCARDS undeclared top-level keys — the same way it silently
            # dropped `error_traceback` until its DTO learned the name.
            # `deduplicated`/`filtered` are None when several declared
            # operations could have removed the rows: not measured, not zero.
            # True when the run succeeded having read nothing. The status
            # stays "success" (closed enum + emit_on filtering), so this
            # is how a consumer tells "processed everything" apart from
            # "there was nothing to process".
            "no_source_rows": bool(report.get("no_source_rows")),
            "rows_dropped": _counts.get("pre_transform_dropped"),
            "rows_deduplicated": _counts.get("deduplicated"),
            "rows_filtered": _counts.get("filtered"),
            # Rows whose dedup key was blank (any key column null). They are
            # never collapsed: kept or quarantined per `blank_keys`, and
            # already counted there. None = no dedup ran / not measured.
            "rows_blank_dedup_key": _counts.get("dedup_blank_keys"),
            # Attribution under its own name — what the SaaS's per-rule
            # strategy actually looks for. Same list as `quarantined_rows`.
            "row_rule_failures": _rule_failures,
            "row_rule_failures_truncated": _rule_failures_truncated,
            # Field NAMES only: {missing_fields, unknown_fields, policy,
            # evolution}. The report has carried this all along and the
            # emitter simply never mapped it, so the SaaS's schema-drift
            # path could never fire.
            "schema_drift": _drift or None,
            # The SAME drift, flattened. The consumer reads it two ways:
            # the run-detail failure list wants schema_drift.{missing,unknown}
            # while the rollups and schema-issue count read these flat keys.
            # Sending one shape leaves half the surfaces blind.
            "missing_fields": (_drift.get("missing_fields") or None) if _drift else None,
            "unknown_fields": (_drift.get("unknown_fields") or None) if _drift else None,
            # Full results, not just the failures: consumers count
            # `passed is False` themselves, so a failures-only list would
            # read as "no dataset rules ran".
            "dataset_rules": _dataset_rules or None,
            # One measurement record per rule (#570), its format version, and a
            # fingerprint of the rules evaluated (a change marks "rules changed").
            "rule_results": _rule_results,
            "rules_fingerprint": _rules_fp,
            "measurement_version": MEASUREMENT_VERSION,
        },
        # Cost observability
        "estimated_cost": report.get("estimated_cost"),
        "cost_currency": report.get("cost_currency"),
        "cost_confidence": report.get("cost_confidence"),
    }

    # Omitted, not zeroed, when the rules could not be counted: the SaaS
    # renders an absent count as "not reported" but a 0 as a measurement. Without the
    # contract (a replay) the declared rules are unknown, so the counts would be partial.
    if contract is None:
        _rules_evaluated = None
        payload["metadata"]["rule_results"] = None
        payload["metadata"]["rules_fingerprint"] = None
    if _rules_evaluated is not None:
        payload["rules_evaluated"] = _rules_evaluated
        payload["rules_passed"] = _rules_passed
        payload["rules_failed"] = _rules_failed

    # The Core run id doubles as the platform's idempotency key, so a run delivered live and
    # later found by the replay is recognised as the same run, never stored twice.
    if report.get("run_id"):
        payload["source_run_id"] = str(report["run_id"])
    return payload


#: A local run that has no endpoint to send to: with this set, each run also writes the payload the
#: live send would post (`build_observatory_payload`) as `<dir>/ingest_<run_id>.json`, for a caller
#: that ingests it itself (LakeLogic's own demo refresh). Unset = nothing written.
LOCAL_RUN_LOG_DIR_ENV = "LAKELOGIC_RUN_LOG_DIR"


def _write_local_ingest_file(report: Dict[str, Any], contract: Any) -> Optional[str]:
    """Write the ingest payload for one run when LAKELOGIC_RUN_LOG_DIR is set. Never raises."""
    folder = os.environ.get(LOCAL_RUN_LOG_DIR_ENV, "").strip()
    if not folder:
        return None
    try:
        status = str(report.get("status", "unknown")).lower()
        status = {"succeeded": "success", "succeed": "success"}.get(status, status)
        payload = build_observatory_payload(report, contract, status, {})
        target = Path(folder) / f"ingest_{report.get('run_id', 'unknown')}.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(plain_value(payload), default=str), encoding="utf-8")
        return str(target)
    except Exception as exc:  # telemetry must never break a run
        logger.warning(f"Could not write the local ingest file: {exc}")
        return None


def write_run_log(
    report: Dict[str, Any],
    contract,
    engine_name: Optional[str] = None,
    run_log_mode: Optional[str] = None,
) -> Optional[str]:
    """
    Write run logs to JSON and/or table backends.

    Args:
        report: Run report dict.
        contract: DataContract with metadata.
        engine_name: Engine name for backend defaults.
        run_log_mode: Runtime override for which backends to use.
            "dir"   — file-based only (run_log_dir / run_log_path)
            "table" — table-based only (run_log_table)
            "all"   — both (default when None)

    Returns:
        Path to the JSON log file if written.
    """
    if not report or not contract:
        return None

    _write_local_ingest_file(report, contract)

    metadata = contract.metadata or {}
    path_value = metadata.get("run_log_path")
    dir_value = metadata.get("run_log_dir")
    table_value = metadata.get("run_log_table")

    if not path_value and not dir_value and not table_value:
        return None

    # Normalise mode
    mode = (run_log_mode or "all").lower().strip()
    _write_file = mode in ("all", "dir", "file")
    _write_table = mode in ("all", "table")

    log_path = None
    if (path_value or dir_value) and _write_file:
        raw = str(path_value or dir_value)

        # Guard: skip if path contains unresolved template vars
        if "{" in raw:
            logger.warning(f"Run log path not fully resolved: '{raw}'. Check _system.yaml storage and environments.")
        elif _is_cloud_path(raw):
            # ── Cloud storage (ADLS / S3 / GCS) via fsspec ──
            if path_value:
                cloud_target = str(path_value)
            else:
                run_id = report.get("run_id", "unknown")
                cloud_target = raw.rstrip("/") + f"/run_{run_id}.json"
            try:
                _cloud_write_json(cloud_target, plain_value(report))
                logger.info(f"Wrote run log to {cloud_target}")
                log_path = cloud_target  # type: ignore[assignment]
            except ImportError:
                _pkg = _cloud_install_hint(cloud_target)
                logger.warning(
                    f"Cloud run log path detected but required packages are not installed. "
                    f"Install with: pip install {_pkg}"
                )
            except Exception as exc:
                logger.warning(f"Failed to write cloud run log to {cloud_target}: {exc}")
        else:
            # ── Local filesystem ──
            # Storage path — resolved by registry placeholders, not by the contract YAML dir.

            base_path = None  # see materialization.py and quarantine.py for rationale
            if path_value:
                log_path = _resolve_path(str(path_value), base_path)
            else:
                run_id = report.get("run_id", "unknown")
                log_path = _resolve_path(str(dir_value), base_path) / f"run_{run_id}.json"

            log_path.parent.mkdir(parents=True, exist_ok=True)
            with open(log_path, "w", encoding="utf-8") as handle:
                json.dump(plain_value(report), handle, indent=2, default=str)

            logger.info(f"Wrote run log to {log_path}")

    table_target = None
    if _write_table:
        table_target = _write_run_log_table(report, contract, engine_name=engine_name)

    # ── Secondary target fan-out for run logs ────────────────────────────────────
    # If the contract inherited global secondary_targets (via materialization._all),
    # also write the run log record there so logs land in the same database.
    try:
        mat_cfg = getattr(contract, "materialization", None)
        sec_targets = getattr(mat_cfg, "secondary_targets", None) if mat_cfg else None
        if sec_targets and isinstance(sec_targets, list):
            import pyarrow as pa
            from lakelogic.core.materialization import write_to_secondary_targets

            # Flatten nested counts → flat columns (same as _write_run_log_table)
            _counts = report.get("counts") or {}
            _flat = dict(report)
            _flat["counts_source"] = _counts.get("source")
            _flat["counts_total"] = _counts.get("total")
            _flat["counts_good"] = _counts.get("good")
            _flat["counts_quarantined"] = _counts.get("quarantined")
            _qr = _counts.get("quarantine_ratio")
            _flat["quarantine_ratio"] = float(_qr) if _qr is not None else None

            # Build a single-row Arrow table from the flattened record
            _rl_cols = [
                ("pipeline_run_id", pa.string()),
                ("run_id", pa.string()),
                ("timestamp", pa.string()),
                ("start_time", pa.string()),
                ("end_time", pa.string()),
                ("run_duration_seconds", pa.float64()),
                ("engine", pa.string()),
                ("contract", pa.string()),
                ("stage", pa.string()),
                ("dataset", pa.string()),
                ("domain", pa.string()),
                ("system", pa.string()),
                ("environment", pa.string()),
                ("data_layer", pa.string()),
                ("status", pa.string()),
                ("error_message", pa.string()),
                ("rejects_reason", pa.string()),
                ("source_path", pa.string()),
                ("counts_source", pa.int64()),
                ("counts_total", pa.int64()),
                ("counts_good", pa.int64()),
                ("counts_quarantined", pa.int64()),
                ("counts_aggregated", pa.int64()),
                ("counts_dropped", pa.int64()),
                ("counts_deduplicated", pa.int64()),
                ("counts_filtered", pa.int64()),
                ("quarantine_ratio", pa.float64()),
            ]
            schema = pa.schema(_rl_cols)
            arrays = [pa.array([_flat.get(f.name)], type=f.type) for f in schema]
            arrow_tbl = pa.table(arrays, schema=schema)

            write_to_secondary_targets(
                sec_targets,
                arrow_tbl,
                _mn_table("run_log"),
                strategy="append",
            )
    except Exception as _sec_exc:
        logger.debug(f"Run log secondary fan-out skipped: {_sec_exc}")

    # ── Observatory Telemetry Push ────────────────────────────────────────────────
    observatory_cfg = getattr(contract, "observatory", None)
    if not observatory_cfg and hasattr(contract, "model_dump"):
        _dumped = contract.model_dump()
        observatory_cfg = _dumped.get("observatory")
        if not observatory_cfg:
            # Check model_extra for extra="allow" fields
            _extras = getattr(contract, "model_extra", None) or getattr(contract, "__fields_extra__", None) or {}
            observatory_cfg = _extras.get("observatory") if isinstance(_extras, dict) else None

    # Also check contract dict source (registry injects into contract_dict before parsing)
    if not observatory_cfg:
        _raw_dict = getattr(contract, "__dict__", {})
        observatory_cfg = _raw_dict.get("observatory")

    # Merge in env-var convenience config (${VAR} interpolation + the
    # LAKELOGIC_CLOUD_API_KEY / _ENDPOINT one-liner path). This runs even when
    # there is NO YAML observatory block, so a bare env var is enough to connect.
    from .observatory_spool import resolve_observatory_config

    observatory_cfg = resolve_observatory_config(observatory_cfg)

    logger.info(
        f"📡 [1/5] Observatory config resolved: enabled={observatory_cfg.get('enabled', False)}, "
        f"endpoint={bool(observatory_cfg.get('endpoint'))}, key={bool(observatory_cfg.get('api_key'))}"
    )

    if observatory_cfg and isinstance(observatory_cfg, dict) and observatory_cfg.get("enabled"):
        endpoint = observatory_cfg.get("endpoint")
        emit_on = observatory_cfg.get("emit_on", ["success", "partial", "failed"])
        target_envs = observatory_cfg.get("environments", [])
        target_layers = observatory_cfg.get("layers", [])

        current_env = report.get("environment", "unknown")
        current_layer = report.get("data_layer", "unknown")
        status = str(report.get("status", "unknown")).lower()
        # Normalise engine status aliases → emit_on values
        _status_aliases = {"succeeded": "success", "succeed": "success"}
        status = _status_aliases.get(status, status)

        # Check environment, layer, and status triggers
        is_target_env = not target_envs or current_env in target_envs
        is_target_layer = not target_layers or current_layer in target_layers
        is_target_status = status in [e.lower() for e in emit_on]

        logger.info(
            f"📡 [2/5] Filters: env={current_env} in {target_envs} → {is_target_env} | "
            f"layer={current_layer} in {target_layers} → {is_target_layer} | "
            f"status={status} in {emit_on} → {is_target_status}"
        )

        if endpoint and is_target_env and is_target_layer and is_target_status:
            try:
                import requests as _requests

                api_key = observatory_cfg.get("api_key")
                headers = {"Content-Type": "application/json"}
                if api_key:
                    headers["X-API-Key"] = api_key

                payload = build_observatory_payload(report, contract, status, observatory_cfg)

                logger.info(f"📡 [3/5] Posting to {endpoint} (contract={payload['contract_name']})")

                # Fire and forget (short timeout to prevent blocking the pipeline)
                from .observatory_spool import flush_spool, spool_payload

                resp = _requests.post(endpoint, json=payload, headers=headers, timeout=3.0)
                logger.info(f"📡 [4/5] Response: HTTP {resp.status_code}")
                if resp.status_code < 300:
                    logger.info(f"📡 [5/5] ✅ Ingested: {resp.text[:200]}")
                    # SaaS just confirmed reachable — opportunistically drain any
                    # run logs buffered during a previous outage (bounded + time-
                    # budgeted, so a backlog can't stall the pipeline).
                    flush_spool(observatory_cfg, endpoint, headers)
                elif resp.status_code in (408, 429) or resp.status_code >= 500:
                    # Transient / server-side failure — buffer for retry on a
                    # later run instead of dropping (quarantine sample stripped).
                    spool_payload(observatory_cfg, payload)
                    logger.warning(
                        f"📡 [5/5] ⏳ Observatory {resp.status_code}; buffered run log for retry: {resp.text[:300]}"
                    )
                else:
                    # 4xx (bad payload / auth) — retrying won't help; drop.
                    logger.warning(
                        f"📡 [5/5] ❌ Observatory returned {resp.status_code} (not retried): {resp.text[:500]}"
                    )
            except Exception as exc:
                # Network error / timeout — buffer for retry (metadata only) so a
                # transient outage doesn't silently lose this run's telemetry.
                try:
                    from .observatory_spool import spool_payload as _spool_payload

                    _spool_payload(observatory_cfg, payload)
                except Exception:
                    pass
                logger.warning(f"📡 [ERR] Push failed ({exc}); buffered run log for retry")
        else:
            logger.info(
                f"📡 [SKIP] Push skipped: endpoint={bool(endpoint)}, "
                f"env_match={is_target_env}, layer_match={is_target_layer}, status_match={is_target_status}"
            )

        # Telemetry replay: send what the platform lacks from the run-log table (once per
        # process, bounded). Recovers runs lost to an outage and imports history.
        if endpoint and is_target_env:
            from .telemetry_replay import catch_up_once

            _replay_headers = {"Content-Type": "application/json"}
            if observatory_cfg.get("api_key"):
                _replay_headers["X-API-Key"] = observatory_cfg["api_key"]
            catch_up_once(contract, engine_name, observatory_cfg, endpoint, _replay_headers, current_env)
    else:
        logger.info(
            f"📡 [SKIP] Observatory disabled or not configured: "
            f"cfg={observatory_cfg is not None}, "
            f"enabled={observatory_cfg.get('enabled') if isinstance(observatory_cfg, dict) else 'N/A'}"
        )

    # Where the log went: the file, else the table (e.g. the dlt target). It returned None after
    # a table/database write, though the agent guide says it returns where the log went.
    if log_path:
        return str(log_path)
    return str(table_target) if table_target else None


#: Which run-log rows carry a usable watermark. COALESCE: a run logged with no status is not a failure
#: (``status != 'failed'`` is NULL for it, and such runs were skipped — found 2026-10-07).
_WM_WHERE = "{key} = ? AND stage != 'no_new_data' AND stage != 'reprocess' AND COALESCE(status, '') != 'failed'"
# A watermark of 0 is an unreported file time (1970-01-01), never a real one: skip those rows.
_WM_POSITIVE = " AND max_source_mtime > 0"


def recent_document_counts(
    metadata: Dict[str, Any], datasets: Sequence[str], data_layer: Optional[str], limit: int, engine_name=None
) -> List[Tuple[int, int]]:
    """``(documents read, documents rejected)`` of the last ``limit`` runs that read any, newest first.

    From ``report_json.documents``, which only a run over documents writes. Empty when there is no
    run-log TABLE to read (a folder of JSON logs is not searched) or it cannot be read: the caller
    then judges its own batch alone.
    """
    found = []
    where = "stage NOT IN ('no_new_data', 'reprocess')"
    for report in _recent_reports(metadata, datasets, data_layer, limit, engine_name, "documents", where):
        counted = report.get("documents") or {}
        if counted.get("read"):
            found.append((int(counted["read"]), int(counted.get("rejected") or 0)))
    return found


def recent_reprocess_files(
    contract: Any, dataset: Optional[str], data_layer: Optional[str], engine_name: Optional[str] = None
) -> List[Dict[str, Any]]:
    """What the latest reprocess runs of a dataset loaded from files no ordinary run had read
    (``report_json.reprocess_files``), from a run-log table or a folder of JSON logs."""
    metadata = dict(getattr(contract, "metadata", None) or {})
    if not dataset:
        return []
    if metadata.get("run_log_table"):
        reports = _recent_reports(
            metadata, [dataset], data_layer, 50, engine_name, "reprocess_files", "stage = 'reprocess'", contract
        )
    else:
        reports = [
            r
            for r in _json_logs(metadata)
            if r.get("stage") == "reprocess" and r.get("status") != "failed" and r.get("dataset") == dataset
        ]
    return [r["reprocess_files"] for r in reports if r.get("reprocess_files")]


def _json_logs(metadata: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Every readable JSON run log in ``run_log_dir``."""
    raw = str(metadata.get("run_log_dir") or "")
    if not raw:
        return []
    out = []
    try:
        if _is_cloud_path(raw):
            return [d for d in (_cloud_read_json(p) for p in _cloud_list_json(raw, "run_*.json")) if d]
        for path in _resolve_path(raw, None).glob("run_*.json"):
            try:
                out.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, ValueError):
                continue
    except Exception as exc:  # noqa: BLE001 - no history is not a failure
        logger.debug(f"Run logs in {raw} could not be listed: {exc}")
    return out


def _log_connection(contract: Any, metadata: Dict[str, Any]) -> Any:
    """Where a ``run_log_backend: database`` log is kept: its own connection, else the output's."""
    from lakelogic.core.db_writer import database_config

    return metadata.get("run_log_connection") or database_config(getattr(contract, "materialization", None)).get(
        "connection"
    )


def _query_database_log(connection: Any, table: str, columns: str, where: str) -> List[tuple]:
    """Rows of a run-log table in a database (PostgreSQL, MySQL, SQL Server, DuckDB, SQLite)."""
    from lakelogic.core.db_writer import _split_table, dialect_of, writer_for
    from lakelogic.core.dlt_sink import resolve_credentials

    url = str(resolve_credentials(connection))
    dialect = dialect_of(url)
    left, right = {"mysql": ("`", "`"), "mssql": ("[", "]")}.get(dialect, ('"', '"'))
    ref = ".".join(f"{left}{p}{right}" for p in _split_table(table) if p)
    sql = f"SELECT {columns} FROM {ref} WHERE {where}"
    if dialect in ("duckdb", "sqlite"):
        return writer_for(connection)._exec(sql).fetchall()
    from lakelogic.core.processor import _read_database

    return _read_database(sql, url).rows()


def _sql_text(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _recent_reports(
    metadata: Dict[str, Any],
    datasets: Sequence[str],
    data_layer: Optional[str],
    limit: int,
    engine_name: Optional[str],
    key: str,
    stages: str,
    contract: Any = None,
) -> List[Dict[str, Any]]:
    """``report_json`` of the newest ``limit`` runs whose report has ``key``, on every log backend."""
    table = (metadata or {}).get("run_log_table")
    if not table or not datasets or limit < 1:
        return []
    backend = (metadata.get("run_log_backend") or ("spark" if engine_name == "spark" else "delta")).lower()
    marks = ", ".join(["{mark}"] * len(datasets))
    # LIKE keeps runs of other kinds out of the LIMIT.
    where = f"dataset IN ({marks}) AND report_json LIKE '%\"{key}\"%' AND {stages} AND COALESCE(status, '') != 'failed'"
    params: List[Any] = [str(d) for d in datasets]
    if data_layer:
        where += " AND data_layer = {mark}"
        params.append(str(data_layer))

    def query(ref: str, mark: str = "?") -> str:
        return (
            f"SELECT report_json FROM {ref} WHERE {where.replace('{mark}', mark)} "
            f"ORDER BY timestamp DESC LIMIT {int(limit)}"
        )

    rows: List[Any] = []
    try:
        if backend == "spark":
            from pyspark.sql import SparkSession

            quoted = iter("'" + p.replace("'", "''") + "'" for p in params)
            sql = re.sub(r"\?", lambda _m: next(quoted), query("@ref@")).replace("@ref@", str(table))
            rows = [r[0] for r in SparkSession.builder.getOrCreate().sql(sql).collect()]
        elif backend in ("duckdb", "sqlite"):
            db = _resolve_path(str(metadata.get("run_log_database") or _mn_db("run_log", backend)), None)
            if not Path(db).exists():
                return []
            ref = _prepare_table_name(table, backend)
            if backend == "duckdb":
                from lakelogic.engines.duckdb_version import open_file

                con = open_file(db)
                parts = ref.split(".")
                if len(parts) >= 2:
                    ref = f"{_duckdb_schema_ref(con, parts[-2])}.{parts[-1]}"
            else:
                import sqlite3

                con = sqlite3.connect(str(db))
            try:
                rows = [r[0] for r in con.execute(query(ref), params).fetchall()]
            finally:
                con.close()
        elif backend == "bigquery":
            from lakelogic.core import bigquery_tables as bqt

            bq = bqt.client(metadata)
            # One row, so the one-row reader every other lookup uses serves here too.
            sql = (
                f"SELECT TO_JSON_STRING(ARRAY_AGG(report_json ORDER BY timestamp DESC LIMIT {int(limit)})) "
                f"FROM {bqt.quote(table)} WHERE {where.replace('{mark}', '?')}"
            )
            row = bqt.fetch_one(bq, sql, params) if bq is not None else None
            rows = json.loads(row[0] or "[]") if row else []
        elif backend == "snowflake":
            conn = _snowflake_log_connection(metadata)
            if conn is not None:
                style = str(getattr(conn, "_paramstyle", None) or "pyformat").lower()
                # A literal % is doubled where %s binds.
                sql = (
                    query(str(table))
                    if style in ("qmark", "numeric")
                    else query(str(table), "%s").replace(f"'%\"{key}\"%'", f"'%%\"{key}\"%%'")
                )
                cur = conn.cursor()
                try:
                    rows = [r[0] for r in cur.execute(sql, params).fetchall()]
                finally:
                    cur.close()
        elif backend == "database":
            quoted = iter(_sql_text(p) for p in params)
            found = _query_database_log(
                _log_connection(contract, metadata),
                str(table),
                "report_json, end_time",
                re.sub(r"\{mark\}", lambda _m: next(quoted), where),
            )
            rows = [r[0] for r in sorted(found, key=lambda r: str(r[1]), reverse=True)[:limit]]
        elif backend == "delta":
            from deltalake import DeltaTable

            location = _delta_run_log_location(table)
            options = _build_cloud_opts(location) if _is_cloud_path(location) else None
            filters = [("dataset", "in", [str(d) for d in datasets])]
            if data_layer:
                filters.append(("data_layer", "=", str(data_layer)))
            log = (
                DeltaTable(location, storage_options=options)
                .to_pyarrow_table(columns=["report_json", "timestamp", "stage", "status"], filters=filters)
                .to_pylist()
            )
            log = [
                r
                for r in log
                if f'"{key}"' in str(r["report_json"])
                and r["status"] != "failed"
                and (r["stage"] == "reprocess") == (stages == "stage = 'reprocess'")
                and r["stage"] != "no_new_data"
            ]
            rows = [r["report_json"] for r in sorted(log, key=lambda r: str(r["timestamp"]), reverse=True)[:limit]]
    except Exception as exc:  # noqa: BLE001 - no history (a first run has no table) is not a failure
        logger.debug(f"No earlier '{key}' reports for {datasets[0]}: {exc}")
        return []
    return [(json.loads(raw) if isinstance(raw, str) else raw) or {} for raw in rows]


def _read_something(data: Any, contract_title: str, stage: str) -> bool:
    """A JSON run log this contract's next run may start from: a run that worked and read something.
    A quiet run logs no watermark, and taken as the last one it made the next run load every file
    again (2026-12-25)."""
    return bool(
        data
        and data.get("contract") == contract_title
        and data.get("stage") == stage
        and data.get("status") != "failed"
        and (data.get("max_source_mtime") or 0) > 0
    )


def get_last_run_watermark(
    contract,
    contract_title: str,
    stage: str,
    engine_name: Optional[str] = None,
    dataset: Optional[str] = None,
    data_layer: Optional[str] = None,
) -> Optional[float]:
    """
    Fetch the last max_source_mtime for a contract from run logs.

    Uses ``dataset`` + ``data_layer`` for precise filtering when available,
    falling back to ``contract_title`` + ``stage`` for backward compatibility.
    """
    if not contract:
        return None

    metadata = contract.metadata or {}
    table_value = metadata.get("run_log_table")
    backend = (metadata.get("run_log_backend") or "").lower()
    if table_value and not backend:
        backend = "spark" if engine_name == "spark" else "delta"

    # Build filter criteria: prefer dataset + data_layer, fallback to contract + stage
    _use_precise = bool(dataset)

    if table_value and backend == "duckdb":
        try:
            import duckdb
        except Exception:
            return None
        # Storage path — resolved by registry placeholders, not by the contract YAML dir.

        base_path = None  # see materialization.py and quarantine.py for rationale
        db_path = metadata.get("run_log_database") or _mn_db("run_log", "duckdb")
        db_path = _resolve_path(str(db_path), base_path)
        if not Path(db_path).exists():
            return None
        try:
            con = duckdb.connect(database=str(db_path), read_only=True)
        except Exception:
            try:
                con = duckdb.connect(database=str(db_path))
            except Exception:
                return None
        try:
            table_name = _prepare_table_name(table_value, backend)
            parts = table_name.split(".")
            if len(parts) >= 2:
                schema_name = parts[-2]
                table_only = parts[-1]
                full_table = f"{_duckdb_schema_ref(con, schema_name)}.{table_only}"
            else:
                full_table = table_name
            if _use_precise:
                # COALESCE: a run logged with no status is not a failure. `status != 'failed'` is NULL
                # for it, so every such run was skipped and incremental loads never found a watermark
                # (found against Azure PostgreSQL, 2026-10-07). Same fix in every backend below.
                where = _WM_WHERE.format(key="dataset")
                params = [dataset]
                if data_layer:
                    where += " AND data_layer = ?"
                    params.append(data_layer)
            else:
                where = _WM_WHERE.format(key="contract")
                params = [contract_title]
                if data_layer:
                    where += " AND data_layer = ?"
                    params.append(data_layer)
            res = first_row(
                con.execute(
                    f"SELECT max(max_source_mtime) FROM {full_table} WHERE {where}{_WM_POSITIVE}",
                    params,
                )
            )
            return res[0] if res and res[0] is not None else None
        except Exception:
            return None
        finally:
            try:
                con.close()
            except Exception:
                pass

    if table_value and backend == "sqlite":
        import sqlite3

        # Storage path — resolved by registry placeholders, not by the contract YAML dir.

        base_path = None  # see materialization.py and quarantine.py for rationale
        db_path = metadata.get("run_log_database") or _mn_db("run_log", "sqlite")
        db_path = _resolve_path(str(db_path), base_path)
        if not Path(db_path).exists():
            return None
        con = sqlite3.connect(str(db_path))
        try:
            table_name = _prepare_table_name(table_value, backend)
            if _use_precise:
                where = _WM_WHERE.format(key="dataset")
                params = (dataset,)
                if data_layer:
                    where += " AND data_layer = ?"
                    params = (dataset, data_layer)
            else:
                where = _WM_WHERE.format(key="contract")
                params = (contract_title,)
                if data_layer:
                    where += " AND data_layer = ?"
                    params = (contract_title, data_layer)
            cursor = con.execute(
                f"SELECT max(max_source_mtime) FROM {table_name} WHERE {where}{_WM_POSITIVE}",
                params,
            )
            res = cursor.fetchone()
            return res[0] if res and res[0] is not None else None
        except Exception:
            return None
        finally:
            con.close()

    if table_value and backend == "spark":
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql import functions as F
        except Exception:
            return None
        try:
            spark = SparkSession.builder.getOrCreate()
            df = spark.table(table_value)
            if _use_precise:
                filt = (
                    (F.col("dataset") == dataset)
                    & (F.col("stage") != "no_new_data")
                    & (F.col("stage") != "reprocess")
                    & (F.coalesce(F.col("status"), F.lit("")) != "failed")
                )
                if data_layer:
                    filt = filt & (F.col("data_layer") == data_layer)
            else:
                filt = (
                    (F.col("contract") == contract_title)
                    & (F.col("stage") != "no_new_data")
                    & (F.col("stage") != "reprocess")
                    & (F.coalesce(F.col("status"), F.lit("")) != "failed")
                )
                if data_layer:
                    filt = filt & (F.col("data_layer") == data_layer)
            res = df.filter(filt).agg(F.max(F.col("max_source_mtime")).alias("max_mtime")).collect()
            if res:
                return res[0]["max_mtime"]
        except Exception:
            return None

    if table_value and backend == "database":
        # Written by the native writer and never read back, so every run read everything again.
        connection = _log_connection(contract, metadata)
        key_col, key = ("dataset", dataset) if _use_precise else ("contract", contract_title)
        where = (
            f"{key_col} = {_sql_text(key)} AND stage NOT IN ('no_new_data', 'reprocess') "
            "AND COALESCE(status, '') <> 'failed' AND max_source_mtime IS NOT NULL"
        )
        if data_layer:
            where += f" AND data_layer = {_sql_text(data_layer)}"
        try:
            rows = _query_database_log(connection, str(table_value), "max_source_mtime", where)
        except Exception as exc:  # noqa: BLE001
            # A first run has no table. Anything else must be seen: the run then reads everything.
            text = str(exc).lower()
            if not any(t in text for t in ("not exist", "no such table", "doesn't exist", "invalid object")):
                logger.warning(f"The run log '{table_value}' could not be read, so every file is loaded: {text[:200]}")
            return None
        # A column first written empty is text, so compare numbers here and not in SQL.
        times = [float(r[0]) for r in rows if r[0] not in (None, "")]
        return max((t for t in times if t > 0), default=None)

    if table_value and backend == "bigquery":
        try:
            from lakelogic.core import bigquery_tables as bqt

            bq = bqt.client(metadata)
            if bq is None:
                return None
            # Same filter as the Spark branch: successful runs that loaded something.
            key_col, key = ("dataset", dataset) if _use_precise else ("contract", contract_title)
            sql = (
                f"SELECT MAX(max_source_mtime) FROM {bqt.quote(table_value)} "
                f"WHERE `{key_col}` = ? AND stage NOT IN ('no_new_data', 'reprocess') "
                "AND COALESCE(status, '') != 'failed'"
            )
            params = [key]
            if data_layer:
                sql += " AND data_layer = ?"
                params.append(data_layer)
            row = bqt.fetch_one(bq, sql, params)
            return row[0] if row else None
        except Exception:
            # A missing table is a first run: no watermark yet.
            return None

    if table_value and backend == "snowflake":
        # The writer logged to Snowflake but nothing read it back, so every incremental landing
        # run on Snowflake reloaded every file: an appending bronze table gained each file again
        # on every run (conformance, 2026-12-11). Same filter as the other backends.
        conn = _snowflake_log_connection(metadata)
        if conn is None:
            return None
        key_col, key = ("dataset", dataset) if _use_precise else ("contract", contract_title)
        # The connection's bind style, as _snowflake_insert: a Notebook session binds with ?.
        mark = "?" if str(getattr(conn, "_paramstyle", None) or "pyformat").lower() in ("qmark", "numeric") else "%s"
        sql = (
            f"SELECT MAX(max_source_mtime) FROM {table_value} "
            f"WHERE {key_col} = {mark} AND stage NOT IN ('no_new_data', 'reprocess') "
            "AND COALESCE(status, '') != 'failed'"
        )
        params = [key]
        if data_layer:
            sql += f" AND data_layer = {mark}"
            params.append(data_layer)
        cur = conn.cursor()
        try:
            row = cur.execute(sql, params).fetchone()
            return float(row[0]) if row and row[0] is not None else None
        except Exception:
            # A missing table is a first run: no watermark yet.
            return None
        finally:
            cur.close()

    if table_value and backend == "delta":
        try:
            from deltalake import DeltaTable
        except ImportError:
            return None
        table_value = _delta_run_log_location(table_value)
        storage_options = _build_cloud_opts(table_value) if _is_cloud_path(table_value) else None

        # Check if table exists
        try:
            DeltaTable(table_value, storage_options=storage_options)
        except Exception:
            return None

        try:
            dt = DeltaTable(table_value, storage_options=storage_options)
            if _use_precise:
                filters = [("dataset", "=", dataset)]
                if data_layer:
                    filters.append(("data_layer", "=", data_layer))
            else:
                filters = [
                    ("contract", "=", contract_title),
                ]
                if data_layer:
                    filters.append(("data_layer", "=", data_layer))

            df = dt.to_pyarrow_table(
                columns=["max_source_mtime", "stage", "status"],
                filters=filters,
            )
            if len(df) == 0:
                return None
            # Exclude reprocess, no_new_data, and failed entries
            import pyarrow.compute as pc

            mask = pc.and_(
                pc.and_(
                    pc.not_equal(df.column("stage"), "no_new_data"),
                    pc.not_equal(df.column("stage"), "reprocess"),
                ),
                pc.not_equal(pc.fill_null(df.column("status"), ""), "failed"),
            )
            df = df.filter(mask)
            if len(df) == 0:
                return None
            max_val = pc.max(df.column("max_source_mtime")).as_py()
            return max_val
        except Exception:
            return None

    dir_value = metadata.get("run_log_dir")
    if dir_value:
        raw_dir = str(dir_value)
        if _is_cloud_path(raw_dir):
            # ── Cloud directory scan ──
            try:
                candidates = _cloud_list_json(raw_dir, "run_*.json")
                for cloud_path in candidates:
                    data = _cloud_read_json(cloud_path)
                    if _read_something(data, contract_title, stage):
                        return data.get("max_source_mtime")
            except Exception:
                return None
        else:
            # ── Local directory scan ──
            # Storage path — resolved by registry placeholders, not by the contract YAML dir.

            base_path = None  # see materialization.py and quarantine.py for rationale
            log_dir = _resolve_path(raw_dir, base_path)
            if not log_dir.exists():
                return None
            try:
                candidates = sorted(
                    log_dir.glob("run_*.json"),
                    key=lambda p: p.stat().st_mtime,
                    reverse=True,
                )
                for path in candidates:
                    try:
                        with open(path, "r", encoding="utf-8") as handle:
                            data = json.load(handle)
                        if _read_something(data, contract_title, stage):
                            return data.get("max_source_mtime")
                    except Exception:
                        continue
            except Exception:
                return None

    path_value = metadata.get("run_log_path")
    if path_value:
        raw_path = str(path_value)
        if _is_cloud_path(raw_path):
            # ── Cloud single file ──
            data = _cloud_read_json(raw_path)
            if _read_something(data, contract_title, stage):
                return data.get("max_source_mtime")
        else:
            # ── Local single file ──
            # Storage path — resolved by registry placeholders, not by the contract YAML dir.

            base_path = None  # see materialization.py and quarantine.py for rationale
            log_path = _resolve_path(raw_path, base_path)
            if log_path.exists():
                try:
                    with open(log_path, "r", encoding="utf-8") as handle:
                        data = json.load(handle)
                    if _read_something(data, contract_title, stage):
                        return data.get("max_source_mtime")
                except Exception:
                    return None

    return None


def get_last_run_dlt_state(
    contract,
    contract_title: str,
    stage: str,
    engine_name: Optional[str] = None,
    dataset: Optional[str] = None,
    data_layer: Optional[str] = None,
) -> Optional[str]:
    """
    Fetch the last dlt_state_json for a contract from run logs.
    Ordered by timestamp DESC to get the latest state.
    """
    if not contract:
        return None

    metadata = contract.metadata or {}
    table_value = metadata.get("run_log_table")
    backend = (metadata.get("run_log_backend") or "").lower()
    if table_value and not backend:
        backend = "spark" if engine_name == "spark" else "delta"

    _use_precise = bool(dataset)

    if table_value and backend == "duckdb":
        try:
            import duckdb
        except Exception:
            return None
        # Storage path — resolved by registry placeholders, not by the contract YAML dir.

        base_path = None  # see materialization.py and quarantine.py for rationale
        db_path = metadata.get("run_log_database") or _mn_db("run_log", "duckdb")
        db_path = _resolve_path(str(db_path), base_path)
        if not Path(db_path).exists():
            return None
        try:
            con = duckdb.connect(database=str(db_path), read_only=True)
        except Exception:
            try:
                con = duckdb.connect(database=str(db_path))
            except Exception:
                return None
        try:
            table_name = _prepare_table_name(table_value, backend)
            parts = table_name.split(".")
            if len(parts) >= 2:
                full_table = f"{_duckdb_schema_ref(con, parts[-2])}.{parts[-1]}"
            else:
                full_table = table_name
            if _use_precise:
                where = _WM_WHERE.format(key="dataset")
                params = [dataset]
                if data_layer:
                    where += " AND data_layer = ?"
                    params.append(data_layer)
            else:
                where = _WM_WHERE.format(key="contract")
                params = [contract_title]
                if data_layer:
                    where += " AND data_layer = ?"
                    params.append(data_layer)
            res = first_row(
                con.execute(
                    f"SELECT dlt_state_json FROM {full_table} WHERE {where} AND dlt_state_json IS NOT NULL ORDER BY timestamp DESC LIMIT 1",  # noqa: E501
                    params,
                )
            )
            return res[0] if res and res[0] is not None else None
        except Exception:
            return None
        finally:
            try:
                con.close()
            except Exception:
                pass

    if table_value and backend == "sqlite":
        import sqlite3

        # Storage path — resolved by registry placeholders, not by the contract YAML dir.

        base_path = None  # see materialization.py and quarantine.py for rationale
        db_path = metadata.get("run_log_database") or _mn_db("run_log", "sqlite")
        db_path = _resolve_path(str(db_path), base_path)
        if not Path(db_path).exists():
            return None
        con = sqlite3.connect(str(db_path))
        try:
            table_name = _prepare_table_name(table_value, backend)
            if _use_precise:
                where = _WM_WHERE.format(key="dataset")
                params = [dataset]
                if data_layer:
                    where += " AND data_layer = ?"
                    params.append(data_layer)
            else:
                where = _WM_WHERE.format(key="contract")
                params = [contract_title]
                if data_layer:
                    where += " AND data_layer = ?"
                    params.append(data_layer)
            cursor = con.execute(
                f"SELECT dlt_state_json FROM {table_name} WHERE {where} AND dlt_state_json IS NOT NULL ORDER BY timestamp DESC LIMIT 1",  # noqa: E501
                params,
            )
            res = cursor.fetchone()
            return res[0] if res and res[0] is not None else None
        except Exception:
            return None
        finally:
            con.close()

    if table_value and backend == "spark":
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql import functions as F
        except Exception:
            return None
        try:
            spark = SparkSession.builder.getOrCreate()
            df = spark.table(table_value)
            if _use_precise:
                filt = (
                    (F.col("dataset") == dataset)
                    & (F.col("stage") != "no_new_data")
                    & (F.col("stage") != "reprocess")
                    & (F.coalesce(F.col("status"), F.lit("")) != "failed")
                    & (F.col("dlt_state_json").isNotNull())
                )
                if data_layer:
                    filt = filt & (F.col("data_layer") == data_layer)
            else:
                filt = (
                    (F.col("contract") == contract_title)
                    & (F.col("stage") != "no_new_data")
                    & (F.col("stage") != "reprocess")
                    & (F.coalesce(F.col("status"), F.lit("")) != "failed")
                    & (F.col("dlt_state_json").isNotNull())
                )
                if data_layer:
                    filt = filt & (F.col("data_layer") == data_layer)
            # Take highest timestamp
            res = df.filter(filt).orderBy(F.col("timestamp").desc()).limit(1).collect()
            if res:
                return res[0]["dlt_state_json"]
        except Exception:
            return None

    if table_value and backend == "delta":
        try:
            from deltalake import DeltaTable
            import pyarrow.compute as pc
        except ImportError:
            return None
        storage_options = _build_cloud_opts(table_value) if _is_cloud_path(table_value) else None
        try:
            dt = DeltaTable(table_value, storage_options=storage_options)
            if _use_precise:
                filters = [("dataset", "=", dataset)]
                if data_layer:
                    filters.append(("data_layer", "=", data_layer))
            else:
                filters = [("contract", "=", contract_title)]
                if data_layer:
                    filters.append(("data_layer", "=", data_layer))

            df = dt.to_pyarrow_table(
                columns=["dlt_state_json", "stage", "status", "timestamp"],
                filters=filters,
            )
            if len(df) == 0:
                return None

            mask = pc.and_(
                pc.and_(
                    pc.not_equal(df.column("stage"), "no_new_data"),
                    pc.not_equal(df.column("stage"), "reprocess"),
                ),
                pc.and_(
                    pc.not_equal(pc.fill_null(df.column("status"), ""), "failed"),
                    pc.is_valid(df.column("dlt_state_json")),
                ),
            )
            df = df.filter(mask)
            if len(df) == 0:
                return None

            # Sort by timestamp decending and get first
            import pyarrow.compute as pc

            indices = pc.sort_indices(df, sort_keys=[("timestamp", "descending")])
            sorted_df = df.take(indices)
            return sorted_df.column("dlt_state_json")[0].as_py()
        except Exception:
            return None

    return None
