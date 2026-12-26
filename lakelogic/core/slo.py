"""
SLO Validation engine for Lakehouse Domains.

Evaluates continuous out-of-band observability metrics across the
data mesh. Scans materialized files and run logs to validate:
- Freshness (max delay SLAs)
- Row volume constraints and historical anomaly detection
- Dataset quality severity bounds
- Schedule and duration execution metrics
"""

from __future__ import annotations

import os
import datetime
import json
import re
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field
from loguru import logger

from lakelogic.core import quality_standard
from lakelogic.core.paths import (
    enrich_azure_storage_options,
    make_table_name,
    resolve_materialization_path,
    resolve_run_log_ref,
    to_sql_table_ref,
)
from lakelogic.core.registry import DomainRegistry
from lakelogic.engines.duckdb_version import first_row


def _earliest(df, column):
    """The earliest timestamp in a polars column, read from text where it is text."""
    import polars as pl

    from lakelogic.engines.polars import PolarsAdapter

    return df.select(PolarsAdapter._cast_as(pl.col(column), df.schema[column], pl.Datetime("us")).min()).item()


def _local_or(path: Any) -> Any:
    """A local run (LAKELOGIC_TABLE_ROOT, LakeLogic's own demo refresh) keeps each table as a Delta
    folder under the root, as the pipeline wrote it; the catalog-style path is read there instead."""
    from lakelogic.engines.catalog_resolver import local_table_path

    if not path or "://" in str(path) or os.path.isabs(str(path).replace("`", "")):
        return path
    dotted = str(path).replace("`", "")
    dotted = dotted[6:] if dotted.startswith("table:") else dotted
    dotted = dotted.replace("\\", ".").replace("/", ".")
    return local_table_path("table:" + dotted) or path


def _read_delta_local(path: str, storage_options: Optional[dict] = None):
    """Read a Delta table. Delegates to the shared compatibility reader.

    This function used to carry its own workaround for the deltalake 0.17.x Schema
    incompatibility — and it fell back to ``pl.read_delta`` for CLOUD paths, so it
    stayed broken exactly where the data is biggest. The same breakage recurred at
    deltalake 1.x because the workaround lived here while four other modules called
    ``pl.read_delta`` directly. It is now one shared reader.
    """
    from lakelogic.core.delta_compat import read_delta

    return read_delta(path, storage_options=storage_options)


def _coerce_utc(ts: Any) -> datetime.datetime:
    """Coerce a timestamp-like value to a tz-aware **UTC** ``datetime``.

    Accepts a ``datetime``/pandas·polars ``Timestamp`` (tz-aware or naive) or an ISO-8601
    string. A **naive** value is assumed to already be UTC and is stamped as such — it is
    *never* localized to the host timezone. This is the load-bearing fix: the previous
    ``datetime.fromtimestamp(ts.timestamp(), tz=utc)`` path applied the machine's local
    offset to naive timestamps (polars strips tz on ``cast(pl.Datetime)``), so freshness /
    retention ages were wrong by the host's UTC offset on any non-UTC operator — green on
    UTC CI, silently off elsewhere.
    """
    if isinstance(ts, str):
        parsed = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=datetime.timezone.utc)
    if getattr(ts, "tzinfo", None) is not None:
        return ts.astimezone(datetime.timezone.utc)
    return ts.replace(tzinfo=datetime.timezone.utc)


#: Newest rows of ONE dataset's history the drift check reads before scoping it by environment
#: and window. Bounded so a long-lived hourly dataset cannot pull its whole run log.
_ANOMALY_HISTORY_CAP = 1000


def _named(row: Any, names: tuple) -> Dict[str, Any]:
    """A result row — Spark Row, DB-API tuple or dict — as a dict of the requested columns.

    A column the row does not carry is simply absent, so the baseline can tell "this run log
    has no environment" apart from "this run's environment is null".
    """
    if isinstance(row, dict):
        return {n: row.get(n) for n in names if n in row}
    if hasattr(row, "asDict"):
        d = row.asDict()
        return {n: d.get(n) for n in names if n in d}
    values = tuple(row)
    return {n: values[i] for i, n in enumerate(names) if i < len(values)}


# ── Stored status vocabulary ────────────────────────────────────────────────
# `SLOCheckResult.status` is PERSISTED (`_slo_checks.status`, `details_json`,
# retention evidence), so it is one plain uppercase token: no icons, no counts,
# no prose. Icons broke queries and encodings and duplicated `passed`; the
# numbers belong in their own columns and the sentence in `message`.
# Icons exist ONLY at display time — see `status_icon` / `format_status`.
STATUS_OK = "OK"
STATUS_STALE = "STALE"  # freshness: data older than the limit
STATUS_NO_DATA = "NO_DATA"  # nothing to measure (empty table / no run-log row)
STATUS_ERROR = "ERROR"  # the check itself could not run
STATUS_NOT_SET = "NOT_SET"  # no target declared — unmeasured, NOT a pass
STATUS_TOO_FEW_ROWS = "TOO_FEW_ROWS"
STATUS_TOO_MANY_ROWS = "TOO_MANY_ROWS"
STATUS_VOLUME_DROP = "VOLUME_DROP"
STATUS_VOLUME_SPIKE = "VOLUME_SPIKE"
STATUS_QUALITY_BREACH = "QUALITY_BREACH"
STATUS_ALL_QUARANTINED = "ALL_QUARANTINED"
STATUS_BREACHED = "BREACHED"  # retention: records older than the period
# Scanner (lakelogic/scanner/validator.py) verdicts share the model and the rule.
STATUS_WARN = "WARN"  # within the limit but past the warn threshold
STATUS_SKIPPED = "SKIPPED"  # nothing the check could read (no timestamp / metadata)
STATUS_BASELINE_SET = "BASELINE_SET"  # first scan: schema baseline recorded
STATUS_SCHEMA_DRIFT = "SCHEMA_DRIFT"

SLO_STATUSES = frozenset(
    {
        STATUS_OK,
        STATUS_STALE,
        STATUS_NO_DATA,
        STATUS_ERROR,
        STATUS_NOT_SET,
        STATUS_TOO_FEW_ROWS,
        STATUS_TOO_MANY_ROWS,
        STATUS_VOLUME_DROP,
        STATUS_VOLUME_SPIKE,
        STATUS_QUALITY_BREACH,
        STATUS_ALL_QUARANTINED,
        STATUS_BREACHED,
        STATUS_WARN,
        STATUS_SKIPPED,
        STATUS_BASELINE_SET,
        STATUS_SCHEMA_DRIFT,
    }
)

# Old stored strings (pre-token rows) -> token. Ordered: first match wins.
_LEGACY_STATUS_PATTERNS = (
    ("RETENTION BREACH", STATUS_BREACHED),
    ("ALL ROWS QUARANTINED", STATUS_ALL_QUARANTINED),
    ("NO DATA", STATUS_NO_DATA),
    ("NOT SET", STATUS_NOT_SET),
    ("ERROR", STATUS_ERROR),
    ("STALE", STATUS_STALE),
    ("TOO FEW ROWS", STATUS_TOO_FEW_ROWS),
    ("TOO MANY ROWS", STATUS_TOO_MANY_ROWS),
    ("VOLUME DROP", STATUS_VOLUME_DROP),
    ("VOLUME SPIKE", STATUS_VOLUME_SPIKE),
    ("QUALITY", STATUS_QUALITY_BREACH),
    ("SKIPPED", STATUS_SKIPPED),
    ("BASELINE SET", STATUS_BASELINE_SET),
    ("NO DRIFT", STATUS_OK),
    ("DRIFT", STATUS_SCHEMA_DRIFT),
    ("WARN", STATUS_WARN),
    ("OK", STATUS_OK),
)


def normalize_status(status: Any) -> Optional[str]:
    """Map a stored status — new token OR a pre-token icon string — to a token.

    Rows written before the vocabulary change hold "✅ OK (8194 rows)", "⚠️ NO DATA",
    "❌ RETENTION BREACH: ...". Every reader of stored statuses goes through this one
    function so old and new rows compare equal. Unknown text returns None.
    """
    if status is None:
        return None
    text = str(status).strip()
    if text in SLO_STATUSES:
        return text
    upper = text.upper()
    for needle, token in _LEGACY_STATUS_PATTERNS:
        if needle in upper:
            return token
    return None


_STATUS_ICONS = {
    STATUS_OK: "✅",
    STATUS_NOT_SET: "➖",
    STATUS_NO_DATA: "⚠️",
    STATUS_ERROR: "⚠️",
    STATUS_WARN: "⚠️",
    STATUS_SKIPPED: "⏭",
    STATUS_BASELINE_SET: "✅",
}


def status_icon(status: Any, passed: Optional[bool] = None, severity: Optional[str] = None) -> str:
    """The display icon for a status. Display only — never stored."""
    token = normalize_status(status) or ""
    if token in _STATUS_ICONS:
        return _STATUS_ICONS[token]
    if passed is False:
        return "❌"
    if passed is None:
        return "➖"
    # A failing-shaped token that did not fail (warn_only, ALL_QUARANTINED with no
    # quality SLO, a drift the config ignores) — a pass only if severity says so.
    return "✅" if severity == "pass" else "⚠️"


def format_status(result: Any) -> str:
    """Human line for a result: icon + token + message. Display only."""
    status = getattr(result, "status", result)
    passed = getattr(result, "passed", None) if hasattr(result, "status") else False
    message = getattr(result, "message", None)
    token = normalize_status(status) or str(status)
    line = f"{status_icon(status, passed, getattr(result, 'severity', None))} {token}"
    return f"{line} ({message})" if message else line


# ── Retention: the contract's promise and the column that measures age ───────────────────

#: Measures when a record's retention clock STARTED, best first. Not `updated_at` /
#: `last_modified` (activity, not age) and not a load stamp (re-written on every rebuild).
RETENTION_AGE_COLUMNS = ("created_at", "event_timestamp", "event_ts", "event_time")
#: Last resort only, and reported as `load_time` evidence: it can breach, never pass.
RETENTION_LOAD_COLUMNS = ("_lakelogic_loaded_at", "_lakelogic_processed_at")
_NOT_AGE_COLUMN = re.compile(r"updated|modified|^_lakelogic_|processed|loaded|ingest", re.I)
_SHORT_PERIOD = re.compile(r"^(\d+)([dwmy])$", re.I)


def _is_load_stamp(column: Optional[str]) -> bool:
    return bool(column) and str(column).lower() in RETENTION_LOAD_COLUMNS


def retention_columns(contract_column: Optional[str], freshness_columns: List[str]) -> List[str]:
    """The columns to try, in order, for a record's age.

    The contract's ``compliance.retention.column`` alone when it names one — a person chose
    the date that starts the clock, and a fallback would silently measure something else.
    Otherwise the age columns, then freshness's columns that ARE ages (never ``updated_at`` /
    ``last_modified`` / load stamps), then the load stamps as a last resort."""
    if contract_column:
        return [contract_column]
    out: List[str] = list(RETENTION_AGE_COLUMNS)
    out += [c for c in freshness_columns if c not in out and not _NOT_AGE_COLUMN.search(c)]
    out += [c for c in RETENTION_LOAD_COLUMNS if c not in out]
    return out


def _contract_retention(contract_dict: Any) -> Optional[Dict[str, Any]]:
    """OLC ``compliance.retention`` on a contract: ``{"period": ISO, "column": str|None}``.

    The short form the OLC docs show (``400d`` / ``6y``) is read as ISO (``P400D`` / ``P6Y``).
    None when the contract declares no period of its own."""
    if not isinstance(contract_dict, dict):
        return None
    comp = contract_dict.get("compliance")
    ret = comp.get("retention") if isinstance(comp, dict) else None
    if not isinstance(ret, dict) or not ret.get("period"):
        return None
    period = str(ret["period"]).strip()
    m = _SHORT_PERIOD.match(period)
    if m:
        period = f"P{m.group(1)}{m.group(2).upper()}"
    column = ret.get("column")
    return {"period": period, "column": str(column) if column else None}


class _NoLoadTime(Exception):
    """The table has no load stamp, so its last load cannot be found."""


class SLOCheckResult(BaseModel):
    layer: str
    entity: str
    check_type: str = "freshness"  # freshness | row_count | quality | retention
    status: str  # one token from SLO_STATUSES — no icons, no counts
    # None = NOT MEASURED (status NOT_SET: no target declared). Unmeasured is not a pass.
    passed: Optional[bool]
    # The human sentence, without icons: "8194 rows", the error text, the retention age.
    message: Optional[str] = None
    severity: str = "fail"  # "pass" | "warn" | "fail"
    latest_ts: Optional[str] = None
    delay_minutes: Optional[float] = None
    slo_max_minutes: Optional[int] = None
    row_count: Optional[int] = None
    slo_min_rows: Optional[int] = None
    slo_max_rows: Optional[int] = None
    # Source freshness (upstream data staleness)
    source_delay_minutes: Optional[float] = None
    source_slo_max_minutes: Optional[int] = None
    source_column_used: Optional[str] = None  # which source column was resolved
    source_passed: Optional[bool] = None
    # Anomaly detection
    anomaly_ratio: Optional[float] = None  # actual / baseline
    anomaly_baseline: Optional[float] = None  # median/avg of lookback
    # WHAT THE DRIFT VERDICT WAS JUDGED AGAINST, stamped with it (core/volume_baseline.py).
    # Same reason as the quality floor below: a config change must never re-judge an old run,
    # and a chart must be able to draw the exact line that fired.
    anomaly_floor: Optional[float] = None  # breach below this many rows
    anomaly_ceiling: Optional[float] = None  # breach above this many rows
    anomaly_method: Optional[str] = None
    anomaly_seasonal: Optional[bool] = None  # baseline from same-weekday runs only
    anomaly_samples: Optional[int] = None  # runs the baseline was taken over
    anomaly_environment: Optional[str] = None  # the environment the history was scoped to
    # "pass" | "warn" | "critical". Separate from `severity`, whose pass/warn/fail meaning
    # every consumer already relies on.
    anomaly_severity: Optional[str] = None
    # ── Retention ────────────────────────────────────────────────────────────
    # ITS OWN FIELDS, not freshness's. Retention used to write its age and limit
    # into `source_delay_minutes` / `source_slo_max_minutes`, which are documented
    # as UPSTREAM DATA STALENESS — so one column meant two different things
    # depending on `check_type`, and a query for "tables near their retention
    # limit" could not be written without parsing the status prose.
    #
    # `retention_period` is the DECLARED promise (P7D), which was persisted nowhere
    # at all: only the parsed minutes existed, and only inside a sentence.
    retention_period: Optional[str] = None  # ISO 8601, e.g. "P7D"
    retention_age_minutes: Optional[float] = None  # age of the OLDEST record
    retention_limit_minutes: Optional[int] = None  # the period, parsed
    # Where the promise came from: "contract" (the contract's `compliance.retention`) or
    # "layer" (the domain's `retention:` for the contract's layer). Contract wins.
    retention_source: Optional[str] = None
    # What the measured column says about a record: "record_age" (a created / event / end
    # date) or "load_time" (a LakeLogic load stamp, re-written when a table is rebuilt — it
    # can prove data is old, never that it is young).
    retention_evidence: Optional[str] = None
    # ── Quality ──────────────────────────────────────────────────────────────
    # `quality_min_ratio` is the DECLARED floor this ratio was judged against. It
    # existed only inside the status prose ("55.0% good") and in the domain config,
    # so the platform received `{"pass": false}` and could not say what "good"
    # was supposed to mean — the same defect retention had above.
    #
    # THE TARGET IS CAPTURED WITH THE EVIDENCE, not looked up later. A floor raised
    # from 0.95 to 0.99 must not retroactively fail every evaluation that met the
    # rule in force at the time; an evaluation is only interpretable against the
    # promise that applied when it ran. This is the same reason `contract_version`
    # and `contract_fingerprint` are stamped on every run log.
    quality_ratio: Optional[float] = None
    quality_min_ratio: Optional[float] = None  # the declared floor, as evaluated
    quality_max_quarantine_ratio: Optional[float] = None  # the declared ceiling
    quality_quarantine_ratio: Optional[float] = None  # what was observed
    quality_severity: Optional[str] = None  # highest failing severity
    # ── Duration ─────────────────────────────────────────────────────────────
    duration_seconds: Optional[float] = None
    # ── WHICH RUN PRODUCED THE DATA THIS VERDICT IS ABOUT ────────────────────
    # Distinct from the check's own `pipeline_run_id`, which records the pipeline
    # execution that TRIGGERED the check and is legitimately null for the hourly
    # service-level job (it is downstream of no single run; one check run covers
    # 20 entities last written by 20 different runs).
    #
    # These name the run-log row the check actually READ, so a verdict can be
    # joined back to the run that produced the data it judged. `produced_by_run_id` is
    # per-entity (the exact row); `produced_by_pipeline_run_id` is shared by every
    # entity in one pipeline invocation, so it rolls the verdicts up to a batch.
    #
    # Null is MEANINGFUL here: freshness reads `MAX(updated_at)` off the table
    # itself and the anomaly check aggregates a lookback window, so neither has a
    # single run behind it. Only checks that read one run-log row can fill these.
    produced_by_run_id: Optional[str] = None
    produced_by_pipeline_run_id: Optional[str] = None


class SLOReport(BaseModel):
    domain: str
    system: str
    timestamp: str
    passed: bool
    check_run_id: str = ""
    pipeline_run_id: Optional[str] = None
    failures: List[SLOCheckResult] = Field(default_factory=list)
    results: List[SLOCheckResult] = Field(default_factory=list)


def _slo_covers(layer_slo, entity: str) -> bool:
    """Does this per-layer SLO config apply to ``entity``?

    Prefers the config's own ``covers()``; duck-typed doubles that predate it fall
    back to the exclusion list alone.
    """
    covers = getattr(layer_slo, "covers", None)
    if callable(covers):
        return covers(entity)
    from fnmatch import fnmatch

    include = list(getattr(layer_slo, "include_tables", None) or [])
    exclude = list(getattr(layer_slo, "exclude_tables", None) or [])
    if include and not any(entity == p or fnmatch(entity, p) for p in include):
        return False
    return not any(entity == p or fnmatch(entity, p) for p in exclude)


class _BigQueryConnection:
    """A BigQuery client shaped like a DB-API connection (``cursor().execute/fetchone/fetchall``),
    so the SQL branches written for Snowflake run on BigQuery too. Table names such as
    ``lakelogic-gcp-dev.sales.silver_x`` are backticked: an unquoted ``-`` is a syntax error."""

    _TABLE = re.compile(r"(?<![`\w.-])([A-Za-z0-9_-]*-[A-Za-z0-9_-]*\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+)(?![`\w])")

    def __init__(self, client: Any):
        self.client = client

    def cursor(self) -> "_BigQueryConnection._Cursor":
        return self._Cursor(self.client)

    class _Cursor:
        def __init__(self, client: Any):
            self.client, self._rows = client, []

        def execute(self, sql: str) -> None:
            sql = _BigQueryConnection._TABLE.sub(lambda m: f"`{m.group(1)}`", sql)
            self._rows = [tuple(r.values()) for r in self.client.query(sql).result()]

        def fetchone(self):
            return self._rows[0] if self._rows else None

        def fetchall(self):
            return list(self._rows)

        def close(self) -> None:
            self._rows = []


def _counted_by_severity(report_json: Any) -> Optional[Dict[str, int]]:
    """The bad rows per severity level a run recorded in its log row, or None when it did not."""
    try:
        report = json.loads(report_json) if isinstance(report_json, str) else report_json
        return report.get("rule_failures_by_severity") or None
    except (AttributeError, TypeError, ValueError):
        return None


class SLOValidator:
    """
    Validates Data Contracts and Domain Registries against their defined Service Levels (SLOs).

    This operates continuously out-of-band from ingestion pipelines, evaluating:
    1. Freshness: By physically scanning Delta/Parquet file timestamps on storage.
    2. Data Volume: By checking row count min/max bounds and anomaly detection against run log baselines.
    3. Pipeline Health: By validating dataset quality quarantine ratios.
    """

    def __init__(
        self,
        registry: DomainRegistry,
        spark: Any = None,
        polars: bool = False,
        duckdb_con: Any = None,
        storage_options: dict = None,
        snowflake_con: Any = None,
        bigquery_client: Any = None,
    ):
        self.registry = registry
        self.spark = spark
        self.polars = polars
        self.duckdb_con = duckdb_con
        #: A `snowflake.connector` connection (or a Snowpark session's `.connection`).
        #:
        #: WHY IT IS A FOURTH ENGINE AND NOT A duckdb LOOKALIKE. Both expose
        #: `.execute()`, so a Snowflake connection can be passed as `duckdb_con` and will
        #: appear to work — until it does not: the duckdb branch scans FILES
        #: (`delta_scan(path)`), and Snowflake has no files to scan. It would fail every
        #: check and, because a failed check yields no result rather than an error, the
        #: report would come back EMPTY AND PASSING. That is the one outcome this class
        #: must never produce, so the engine gets a real branch of its own.
        self.snowflake_con = snowflake_con
        #: A `google.cloud.bigquery.Client`. BigQuery holds the medallion in tables, like
        #: Snowflake, so it takes the same SQL branches through a cursor-shaped wrapper
        #: (`_BigQueryConnection`) that backticks `project-id.dataset.table` names.
        self.bigquery_client = bigquery_client
        #: The table-holding SQL engine (Snowflake or BigQuery) every SQL branch uses.
        self._sql_con = snowflake_con or (_BigQueryConnection(bigquery_client) if bigquery_client else None)
        self._sql_dialect = "snowflake" if snowflake_con else ("bigquery" if bigquery_client else "")
        self._storage_options = storage_options

    def _has_engine(self) -> bool:
        """Can this validator read anything at all?

        Every check calls this before running. Without it a validator with no engine
        returns `[]` from each check and the report is `passed` — a green tick over
        nothing measured, which is worse than no check at all.
        """
        return bool(self.spark or self.polars or self.duckdb_con or self._sql_con)

    def _snowflake_fetchone(self, sql: str):
        """Run one query on the Snowflake connection and return the first row, or None.

        Identifiers are left UNQUOTED on purpose. Snowflake folds unquoted identifiers to
        UPPERCASE, and the mesh is uppercase throughout (its deploy explicitly unsets
        QUOTED_IDENTIFIERS_IGNORE_CASE for exactly this reason), so an unquoted
        `MAX(updated_at)` resolves to the real `UPDATED_AT`. Quoting them here would make
        every column lookup fail.
        """
        cur = self._sql_con.cursor()
        try:
            cur.execute(sql)
            return cur.fetchone()
        finally:
            cur.close()

    def _run_log_table(self) -> Optional[str]:
        """The run-log table, wherever the registry declares it.

        TWO HOMES, ONE MEANING. The PIPELINE reads `metadata.run_log_table`
        (`run_log.py`, `processor.py`, and `resolve_run_log_ref`'s own docstring call
        it that). The SLO validator read `storage.run_log_table` instead — a field
        that exists on the model but which the meshes do not set.

        Live consequence: every domain declares
            metadata:
              run_log_table: "{domain_catalog}._pipeline_run_log"
        and the validator still logged "No run_log_table configured in storage;
        cannot check row counts" on every run. The pipeline was writing the table the
        whole time; the checker was looking somewhere else for it.

        `storage` wins when set, so an explicit override still works, then metadata.
        """
        from_storage = getattr(self.registry.storage, "run_log_table", None)
        if from_storage:
            return from_storage
        metadata = getattr(self.registry, "metadata", None) or {}
        table = metadata.get("run_log_table")
        if table and os.environ.get("LAKELOGIC_TABLE_ROOT", "").strip():
            # A local run keeps no run-log table (its runs go to ingest files): row counts are
            # not measured there, rather than failed for a table that was never written.
            local = _local_or(table)
            return local if local != table and os.path.isdir(local) else None
        return table

    def _resolve_storage_opts(self, path: str) -> dict:
        """Resolve storage options for Polars reads.

        If ``storage_options`` was passed to the constructor, enrich and
        return it directly.  Otherwise fall back to the automatic
        credential resolver from ``cloud_credentials``.
        """
        if self._storage_options is not None:
            return enrich_azure_storage_options(dict(self._storage_options))
        from lakelogic.engines.cloud_credentials import resolve_storage_options

        return enrich_azure_storage_options(resolve_storage_options(path))

    def _dataset_predicate(self, reg_contract, layer: str, entity: str) -> str:
        """SQL matching this contract's rows in the run log, under EITHER spelling.

        THE TWO SPELLINGS. The registry names a bronze contract by its bare entity
        (`rider_profiles`) while silver and gold already carry their layer
        (`silver_rideflow_rider_profiles`). The run log, written by the pipeline, records
        the RESOLVED table name for every layer. So `dataset = '{entity}'` matched silver
        and gold by luck and missed every bronze row — and a volume objective with no run
        log to compare against reports "NO DATA", which reads as a pipeline that never ran
        rather than as a lookup that used the wrong name.

        Matching both is deliberately permissive rather than switching to the resolved name
        alone: other runtimes write the bare entity, and this module cannot tell which wrote
        the log it is reading. The two spellings differ only by a layer/system prefix and
        name the same dataset, so accepting either cannot match the wrong row.
        """
        names = {entity}
        try:
            names.add(self._entity_table_name(reg_contract, layer, entity))
        except Exception:  # noqa: BLE001 - a resolution failure must not lose the check
            pass
        quoted = ", ".join("'" + n.replace("'", "''") + "'" for n in sorted(names))
        return f"dataset IN ({quoted})"

    def _entity_table_name(self, reg_contract, layer: str, entity: str) -> str:
        """The physical table for a contract, from the contract itself.

        `make_table_name()` composes `{layer}_{system}_{entity}`, which is only
        right when `entity` is a bare business name. Registry entity keys now carry
        their layer (`bronze_rideflow_rider_profiles`), so composing would yield
        `bronze_rideflow_bronze_rideflow_rider_profiles`. The contract's own
        resolved `info.table_name` is the authority — it is what the pipeline
        writes to — and composition is only the fallback for contracts that
        declare none.
        """
        info = (getattr(reg_contract, "contract_dict", None) or {}).get("info") or {}
        declared = info.get("table_name")
        if declared:
            return str(declared)
        return make_table_name(layer, self.registry.system, entity)

    def check_freshness(self) -> List[SLOCheckResult]:
        """
        Check the freshness of all active contracts against the layer SLOs.
        """
        if not self._has_engine():
            logger.warning(
                "SLOValidator.check_freshness requires a Spark session, polars=True, "
                "duckdb_con, or snowflake_con. Skipping."
            )
            return []

        now = datetime.datetime.now(datetime.timezone.utc)
        results = []
        logger.info(
            f"🔍 SLO Freshness Check: scanning {len(self.registry.get_active_contracts())} contracts in {self.registry.domain}/{self.registry.system}"  # noqa: E501
        )

        freshness_config = self.registry.slo.freshness
        storage = self.registry.storage

        layer_roots = {
            "bronze": storage.bronze_root,
            "silver": storage.silver_root,
            "gold": storage.gold_root,
        }

        # Validate all active contracts
        for reg_contract in self.registry.get_active_contracts():
            layer = reg_contract.layer
            entity = reg_contract.entity

            schema_root = layer_roots.get(layer)

            # ── Resolve table path via centralized paths module ──
            polars_path = _local_or(
                resolve_materialization_path(
                    contract=reg_contract,
                    registry_storage=storage,
                    layer=layer,
                    system=self.registry.system,
                    entity=entity,
                )
            )

            # A CATALOG IS ALSO A WAY TO NAME A TABLE.
            # This mesh addresses everything as `catalog`.`schema`.`table` and sets
            # no *_root and no materialization path, so the guard below skipped all
            # 18 contracts and the run logged "scanning 18 contracts" then
            # "0 checks" one millisecond later — for months. Freshness was declared
            # in every domain and measured in none of them, and the _slo_checks
            # table has 158 rows without a single freshness verdict among them.
            domain_catalog = getattr(storage, "domain_catalog", None)

            # NEITHER A SCHEMA ROOT NOR A PATH MEANS THERE IS NO TABLE TO NAME.
            # That is true on every engine, so the test cannot depend on which one is
            # active. The old guard read
            #     not self.polars and not self.duckdb_con and not schema_root and not polars_path
            # which skipped the contract only when NO engine was selected — so with
            # `polars=True` (or duckdb) the first two terms were False, the guard never
            # fired, and an unresolvable contract fell straight through to
            # `to_sql_table_ref(None)` -> AttributeError: 'NoneType' has no attribute
            # 'replace'. On Spark it silently skipped every contract instead, which is
            # how a run reported "scanning 18 contracts" and "0 checks" in the same breath.
            if not schema_root and not polars_path and not domain_catalog:
                # Never silently: a skipped contract is an objective that was
                # promised and not measured, which reads downstream as "no problem".
                logger.warning(
                    f"SLO freshness skipped for {layer}.{entity}: no {layer}_root, "
                    f"no materialization path and no domain_catalog — nothing names "
                    f"a table to measure."
                )
                continue

            # Build engine-specific SQL table reference
            entity_table = self._entity_table_name(reg_contract, layer, entity)
            if schema_root:
                table_name = f"{schema_root}.{entity_table}".replace("`", "")
            elif polars_path:
                table_name = to_sql_table_ref(polars_path, "spark")
            else:
                # Catalog addressing: `{catalog}`.{schema}.{table}
                table_name = f"{domain_catalog}.{entity_table}".replace("`", "")

            # Get the SLO rules for this specific layer
            layer_slo = freshness_config.get(layer)
            # `covers` honours include_tables/exclude_tables and matches patterns,
            # so a reference-data family (`dim_*`) is scoped with one entry. Falls
            # back to the plain exclusion test for duck-typed configs in tests.
            if layer_slo and not _slo_covers(layer_slo, entity):
                continue

            # NO TARGET IS NOT A HUGE TARGET. This used to fall back to 999999 minutes
            # and then report OK against it — a pass nobody promised. With no layer SLO
            # (or one declaring no max_delay_minutes) the verdict is NOT_SET.
            max_delay = getattr(layer_slo, "max_delay_minutes", None) if layer_slo else None

            # One ordered candidate list, first present wins. The previous code
            # appended "_lakelogic_loaded_at" unconditionally as "the standard audit
            # column" — but that name is only written by systems that configure it;
            # the framework default is "_lakelogic_processed_at", so the guaranteed
            # fallback was frequently a column that did not exist.
            check_cols = (
                list(layer_slo.check_columns)
                if layer_slo
                else [
                    "_lakelogic_processed_at",
                    "_lakelogic_loaded_at",
                ]
            )
            for audit in ("_lakelogic_processed_at", "_lakelogic_loaded_at"):
                if audit not in check_cols:
                    check_cols.append(audit)

            latest_ts = None
            found_col = None
            existing_col = None  # a column that exists but held no timestamp
            last_error = None

            for col in check_cols:
                try:
                    if self.spark:
                        row = self.spark.sql(f"SELECT MAX({col}) as latest_ts FROM {table_name}").first()
                        latest_ts = row["latest_ts"]
                    elif self._sql_con:
                        # A TABLE, like Spark — not a path like duckdb/polars. Snowflake
                        # holds the medallion in real tables, so the same `table_name` the
                        # engine writes to is the one to read.
                        # UNQUOTED FIRST, THEN QUOTED VERBATIM.
                        #
                        # Snowflake folds an unquoted identifier to upper, so `MAX(col)`
                        # finds UPDATED_AT but never a column physically stored as
                        # "_lakelogic_processed_at". Frames written with
                        # `quote_identifiers=True` keep whatever case they had, and the
                        # framework's audit columns are lowercase while business columns
                        # are upper — so one table can hold both conventions at once.
                        #
                        # A table with a business timestamp passed and the rest fell
                        # through to the audit columns and reported `invalid identifier
                        # '_LAKELOGIC_PROCESSED_AT'`, which reads as a missing column
                        # rather than a case mismatch. Trying the quoted spelling second
                        # costs one failed parse and reads either convention.
                        #
                        # NOT fixed by uppercasing the frame on write: these frames carry
                        # BOTH `rider_id` and `RIDER_ID`, so folding them collapses two
                        # real columns into a duplicate and the write fails outright.
                        try:
                            row = self._snowflake_fetchone(f"SELECT MAX({col}) AS latest_ts FROM {table_name}")
                        except Exception:
                            if self._sql_dialect == "bigquery":
                                # BigQuery reads "x" as a STRING: MAX("snapshot_date") returned the
                                # name itself, then failed as a timestamp (LakeWell, 2026-12-11).
                                # Identifiers there are case-insensitive: a second try cannot help.
                                raise
                            quoted = '"' + str(col).replace('"', '""') + '"'
                            row = self._snowflake_fetchone(f"SELECT MAX({quoted}) AS latest_ts FROM {table_name}")
                        latest_ts = row[0] if row else None
                    elif self.duckdb_con:
                        try:
                            result = first_row(
                                self.duckdb_con.execute(
                                    f"SELECT MAX({col}) as latest_ts FROM delta_scan('{polars_path}')"
                                )
                            )
                        except Exception:
                            result = first_row(
                                self.duckdb_con.execute(
                                    f"SELECT MAX({col}) as latest_ts FROM parquet_scan('{polars_path}')"
                                )
                            )
                        latest_ts = result[0] if result else None
                    else:
                        import polars as pl

                        storage_opts = self._resolve_storage_opts(polars_path)
                        try:
                            df = _read_delta_local(polars_path, storage_options=storage_opts)
                            latest_ts = df.select(pl.col(col).max()).item()
                        except Exception as delta_e:
                            try:
                                df = pl.read_parquet(polars_path, storage_options=storage_opts)
                                latest_ts = df.select(pl.col(col).max()).item()
                            except Exception as parquet_e:
                                raise Exception(
                                    f"read_delta failed: {str(delta_e)[:150]}... | read_parquet fallback failed: {str(parquet_e)[:150]}..."  # noqa: E501
                                ) from delta_e

                    # "First present wins" must mean the first column that yields a
                    # TIMESTAMP, not merely the first that queries without error. A
                    # column can exist and be entirely NULL (common on optional
                    # business timestamps); breaking there abandoned the remaining
                    # candidates and reported NO DATA on a table the audit column
                    # could have measured perfectly well.
                    if latest_ts is not None:
                        found_col = col
                        break
                    if existing_col is None:
                        existing_col = col  # exists but empty — keep looking
                    continue
                except Exception as e:
                    last_error = e
                    continue

            # Every candidate was empty, but at least one existed → NO DATA below,
            # which is a truthful "table has no timestamps yet" rather than an error.
            if found_col is None and existing_col is not None:
                found_col = existing_col

            if not found_col:
                # Table might not exist or none of the columns exist
                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        status=STATUS_ERROR,
                        message=str(last_error)[:200],
                        passed=False,
                        slo_max_minutes=max_delay,
                    )
                )
                continue

            if latest_ts is None:
                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        status=STATUS_NO_DATA,
                        message=f"no timestamp in '{found_col}'",
                        passed=False,
                        slo_max_minutes=max_delay,
                    )
                )
                continue

            try:
                # Calculate pipeline delay
                # Naive timestamps are assumed UTC (never host-localized); see _coerce_utc.
                latest_utc = _coerce_utc(latest_ts)

                delay = (now - latest_utc).total_seconds() / 60
                passed = None if max_delay is None else delay <= max_delay

                # ── Source freshness ─────────────────────────────────────
                # Formerly a second check with its own column list and its own
                # threshold. Both resolved a timestamp on the SAME table from a
                # candidate list, so once the two lists merged into
                # `source_check_columns` this became the identical query with a
                # different limit — a duplicate full-table MAX() scan per table.
                # It is now the same measurement, reported under both names so the
                # result schema is unchanged.
                source_delay_min = round(delay, 1)
                source_col_used = found_col
                source_passed = passed

                overall_passed = passed

                if overall_passed is None:
                    status = STATUS_NOT_SET
                    message = f"latest {round(delay, 1)} min via '{found_col}'; no freshness target set"
                else:
                    status = STATUS_OK if overall_passed else STATUS_STALE
                    message = f"latest {round(delay, 1)} min, limit {max_delay} min via '{found_col}'"

                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        status=status,
                        message=message,
                        passed=overall_passed,
                        severity="pass" if overall_passed else ("fail" if overall_passed is False else "warn"),
                        latest_ts=str(latest_ts),
                        delay_minutes=round(delay, 1),
                        slo_max_minutes=max_delay,
                        source_delay_minutes=source_delay_min,
                        source_slo_max_minutes=max_delay,
                        source_column_used=source_col_used,
                        source_passed=source_passed,
                    )
                )

            except Exception as e:
                # Table might not exist or column might be missing
                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        status=STATUS_ERROR,
                        message=str(e)[:200],
                        passed=False,
                        slo_max_minutes=max_delay,
                    )
                )

        # ── Summary logging ──────────────────────────────────────────────
        n_pass = sum(1 for r in results if r.passed is True)
        n_err = sum(1 for r in results if r.status == STATUS_ERROR)
        n_fail = sum(1 for r in results if r.passed is False) - n_err
        n_unset = sum(1 for r in results if r.passed is None)
        logger.info(
            f"📊 SLO Freshness Summary: {len(results)} checks | "
            f"✅ {n_pass} passed | ❌ {n_fail} failed | ⚠️ {n_err} errors | ➖ {n_unset} no target"
        )
        for r in results:
            source_info = ""
            if r.source_column_used:
                source_info = (
                    f", source: {r.source_delay_minutes}min via "
                    f"'{r.source_column_used}' (SLO: {r.source_slo_max_minutes}min)"
                )
            if r.passed is not False:
                logger.info(
                    f"   [{r.layer}] {r.entity}: {format_status(r)} (delay: {r.delay_minutes}min, SLO: {r.slo_max_minutes}min{source_info})"  # noqa: E501
                )
            else:
                logger.warning(
                    f"   [{r.layer}] {r.entity}: {format_status(r)} (delay: {r.delay_minutes}min{source_info})"  # noqa: E501
                )

        return results

    def check_row_counts(self) -> List[SLOCheckResult]:
        """
        Check the row counts of the most recent run log entry for each active
        contract against the per-layer thresholds defined in ``slo.row_count``.

        Reads from the run log table (no live COUNT queries) using the existing
        ``counts_good`` / ``counts_source`` / ``counts_total`` columns.
        """
        if not self._has_engine():
            logger.warning(
                "SLOValidator.check_row_counts requires a Spark session, polars=True, "
                "duckdb_con, or snowflake_con. Skipping."
            )
            return []

        results = []
        row_count_config = self.registry.slo.row_count
        run_log_table = self._run_log_table()

        if not run_log_table:
            logger.warning("No run_log_table configured in storage; cannot check row counts.")
            return []

        # Strip backticks for Spark SQL compatibility
        run_log_table.replace("`", "")
        # Engine-specific SQL references via centralized paths module
        spark_table_ref = resolve_run_log_ref(run_log_table, "spark")
        duckdb_table_ref = resolve_run_log_ref(run_log_table, "duckdb")

        for contract in self.registry.get_active_contracts():
            layer = contract.layer
            entity = contract.entity

            layer_slo = row_count_config.get(layer)
            if not layer_slo:
                continue

            if not _slo_covers(layer_slo, entity):
                continue

            min_rows = layer_slo.min_rows
            max_rows = layer_slo.max_rows
            check_field = layer_slo.check_field or "counts_good"

            _anomaly_cfg = getattr(layer_slo, "anomaly", None)
            _anomaly_on = bool(_anomaly_cfg and _anomaly_cfg.enabled)
            if min_rows is None and max_rows is None and not _anomaly_on:
                # Nothing configured for this layer. Note the `and not _anomaly_on`:
                # without it a contract that configures ONLY drift detection (no
                # min/max bounds) was skipped here and its anomaly check never ran.
                continue

            try:
                if self.spark:
                    # pipeline_run_id/run_id ride along: this is the row whose
                    # count is being judged, so its identity is the correlation
                    # key, and it comes back in the same fetch.
                    #
                    # FALLING BACK IS THE POINT. A run log written before those
                    # columns existed (or a foreign table) would fail the wide
                    # SELECT, and letting that surface would turn a CORRECT verdict
                    # into "NO DATA" — the exact false-negative this release fixed
                    # for bronze. Provenance is worth having; it is not worth a
                    # wrong answer.
                    _sel = f"""
                        SELECT {check_field}, timestamp, pipeline_run_id, run_id
                        FROM {spark_table_ref}
                        WHERE data_layer = '{layer}'
                          AND {self._dataset_predicate(contract, layer, entity)}
                          AND stage NOT IN ('no_new_data', 'reprocess')
                        ORDER BY timestamp DESC
                        LIMIT 1
                    """
                    try:
                        row = self.spark.sql(_sel).first()
                    except Exception:
                        row = self.spark.sql(f"""
                            SELECT {check_field}, timestamp
                            FROM {spark_table_ref}
                            WHERE data_layer = '{layer}'
                              AND {self._dataset_predicate(contract, layer, entity)}
                              AND stage NOT IN ('no_new_data', 'reprocess')
                            ORDER BY timestamp DESC
                            LIMIT 1
                        """).first()
                elif self._sql_con:
                    # Same shape as the Spark branch above, including its fallback: a run
                    # log written before `pipeline_run_id`/`run_id` existed would fail the
                    # wide SELECT, and letting that surface would turn a correct verdict
                    # into "NO DATA". Provenance is worth having; it is not worth a wrong
                    # answer.
                    _sf_where = f"""
                        FROM {run_log_table}
                        WHERE data_layer = '{layer}'
                          AND {self._dataset_predicate(contract, layer, entity)}
                          AND stage NOT IN ('no_new_data', 'reprocess')
                        ORDER BY timestamp DESC
                        LIMIT 1
                    """
                    try:
                        result = self._snowflake_fetchone(
                            f"SELECT {check_field}, timestamp, pipeline_run_id, run_id {_sf_where}"
                        )
                    except Exception:
                        result = self._snowflake_fetchone(f"SELECT {check_field}, timestamp {_sf_where}")
                    if result:
                        # NAMED, like the duckdb branch. The consumer below reads
                        # `row[check_field]` — a Spark Row supports that, a DB-API tuple
                        # does not, and returning the tuple raw would raise
                        # `TypeError: tuple indices must be integers` on the first real
                        # row. Indexed defensively so a run log without the produced-by
                        # columns still yields a verdict.
                        row = {
                            check_field: result[0],
                            "timestamp": result[1],
                            "pipeline_run_id": result[2] if len(result) > 2 else None,
                            "run_id": result[3] if len(result) > 3 else None,
                        }
                    else:
                        row = None
                elif self.duckdb_con:
                    _where = f"""
                        FROM {duckdb_table_ref}
                        WHERE data_layer = '{layer}'
                          AND {self._dataset_predicate(contract, layer, entity)}
                          AND stage NOT IN ('no_new_data', 'reprocess')
                        ORDER BY timestamp DESC
                        LIMIT 1
                    """
                    try:
                        result = first_row(
                            self.duckdb_con.execute(
                                f"SELECT {check_field}, timestamp, pipeline_run_id, run_id {_where}"
                            )
                        )
                    except Exception:
                        result = first_row(self.duckdb_con.execute(f"SELECT {check_field}, timestamp {_where}"))
                    if result:
                        # Index defensively: a row from a run log without the
                        # produced-by columns must still yield a verdict.
                        row = {
                            check_field: result[0],
                            "timestamp": result[1],
                            "pipeline_run_id": result[2] if len(result) > 2 else None,
                            "run_id": result[3] if len(result) > 3 else None,
                        }
                    else:
                        row = None
                else:
                    import polars as pl

                    storage_opts = self._resolve_storage_opts(run_log_table)
                    try:
                        df = _read_delta_local(run_log_table, storage_options=storage_opts)
                    except Exception as delta_e:
                        try:
                            df = pl.read_parquet(run_log_table, storage_options=storage_opts)
                        except Exception as parquet_e:
                            raise Exception(
                                f"read_delta failed: {str(delta_e)[:150]}... | read_parquet fallback failed: {str(parquet_e)[:150]}..."  # noqa: E501
                            ) from delta_e

                    filtered = (
                        df.filter(
                            (pl.col("data_layer") == layer)
                            & (pl.col("dataset") == entity)
                            & (~pl.col("stage").is_in(["no_new_data", "reprocess"]))
                        )
                        .sort("timestamp", descending=True)
                        .head(1)
                    )

                    if not filtered.is_empty():
                        row_dict = filtered.to_dicts()[0]
                        row = {
                            check_field: row_dict.get(check_field),
                            "timestamp": row_dict.get("timestamp"),
                            "pipeline_run_id": row_dict.get("pipeline_run_id"),
                            "run_id": row_dict.get("run_id"),
                        }
                    else:
                        row = None

            except Exception as e:
                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        status=STATUS_ERROR,
                        message=str(e)[:200],
                        passed=False,
                        slo_min_rows=min_rows,
                        slo_max_rows=max_rows,
                    )
                )
                continue

            if row is None or row[check_field] is None:
                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        status=STATUS_NO_DATA,
                        message=f"no run-log row with {check_field}",
                        passed=False,
                        slo_min_rows=min_rows,
                        slo_max_rows=max_rows,
                    )
                )
                continue

            actual_count = int(row[check_field])
            passed = True
            status = STATUS_OK
            message = f"{actual_count} rows"

            if min_rows is not None and actual_count < min_rows:
                passed = False
                status = STATUS_TOO_FEW_ROWS
                message = f"{actual_count} rows < min {min_rows}"
            elif max_rows is not None and actual_count > max_rows:
                passed = False
                status = STATUS_TOO_MANY_ROWS
                message = f"{actual_count} rows > max {max_rows}"

            if min_rows is not None or max_rows is not None:
                results.append(
                    SLOCheckResult(
                        layer=layer,
                        entity=entity,
                        # MUST be explicit. `check_type` DEFAULTS to "freshness",
                        # and this call never set it — so every row-count verdict
                        # was filed as a freshness one. That is not cosmetic:
                        # `emit_slo_report` keys the platform payload BY check_type,
                        # so `slo_json.freshness` was being populated with row
                        # counts, and `_freshness_status()` read a row count as a
                        # statement about data age. 13 of 33 rows in the live
                        # _slo_checks table were mislabelled this way.
                        check_type="row_count",
                        status=status,
                        message=message,
                        passed=passed,
                        row_count=actual_count,
                        slo_min_rows=min_rows,
                        slo_max_rows=max_rows,
                        latest_ts=str(row["timestamp"]) if row["timestamp"] else None,
                        # The run whose count this verdict is about.
                        produced_by_pipeline_run_id=row["pipeline_run_id"],
                        produced_by_run_id=row["run_id"],
                    )
                )

            # ── Drift against the historical baseline ───────────────────────
            # This is the call the detector never had: check_row_count_anomaly was
            # fully implemented, configurable and covered by run-log columns, and
            # nothing in the codebase invoked it. Min/max bounds catch a value
            # outside a FIXED range; only this catches "normal for this contract
            # has changed" — a dedup that usually removes 31% removing 68% today.
            #
            # Safe to switch on: `enabled` defaults to False, so no existing
            # contract changes behaviour, and `min_runs_before_enforcement` keeps
            # it quiet until there is a baseline worth comparing against.
            if _anomaly_on:
                try:
                    anomaly_result = self.check_row_count_anomaly(
                        entity,
                        layer,
                        actual_count,
                        _anomaly_cfg,
                        check_field=check_field,
                        produced_by_run_id=row["run_id"],
                        produced_by_pipeline_run_id=row["pipeline_run_id"],
                    )
                except Exception as exc:  # pragma: no cover - defensive
                    logger.debug(f"Anomaly check raised for {entity}: {exc}")
                    anomaly_result = None
                if anomaly_result is not None:
                    if getattr(layer_slo, "warn_only", False):
                        # warn_only is already honoured by the min/max path; the
                        # drift result must not be the one thing that fails a run
                        # the contract asked to be advisory.
                        anomaly_result.passed = True
                        anomaly_result.severity = "warn"
                    results.append(anomaly_result)

        return results

    def check_quality(self, report: Optional[Dict[str, Any]] = None) -> List[SLOCheckResult]:
        """
        Evaluate quality SLOs using quarantine ratios and severity-weighted thresholds.

        Two evaluation paths share the same gate (:meth:`_evaluate_quality_counts`):

        * **Post-pipeline** — when a live ``report`` is supplied, counts come from
          that run (and severity-weighted checks are available).
        * **Out-of-band** — scheduled/independent runs (``report is None``) read the
          latest run-log counts per active contract, so a materialization that
          quarantined every row is still caught instead of silently showing green.
        """
        quality = self.registry.slo.quality

        if report:
            counts = report.get("counts", {}) or {}
            results = self._evaluate_quality_counts("pipeline", counts, quality)

            total = counts.get("total") or counts.get("source") or 0
            results.extend(self._severity_breaches(None, total, report.get("rule_failures_by_severity"), quality))
            return results

        # Out-of-band scan: no live report — read the latest run-log counts so
        # scheduled SLO evaluations still gate on quarantine.
        return self._check_quality_from_run_log(quality)

    @staticmethod
    def _severity_breaches(
        entity: Optional[str], total: int, failed: Optional[Dict[str, int]], quality: Any
    ) -> List[SLOCheckResult]:
        """Each level of ``slo.quality.by_severity`` this run fell below. ``failed``: the bad rows per
        level the run counted (``processor._rows_failed_by_severity``). Which rules a level covers is
        ``core/quality_standard.py``'s, the same for a check outside the pipeline."""
        declared = getattr(quality, "by_severity", None) if quality else None
        if not declared or not total:
            return []
        if not failed:
            logger.warning(f"{entity or 'Pipeline'}: by_severity not checked, the run did not count rows by severity.")
            return []
        out = []
        for sev in quality_standard.BANDS:
            threshold = declared.get(sev)
            if not threshold:
                continue
            ratio = (total - (failed.get(sev) or 0)) / total
            if ratio >= threshold.min_good_ratio:
                continue
            out.append(
                SLOCheckResult(
                    layer="quality",
                    entity=entity or f"severity_{sev}",
                    check_type="quality",
                    status=STATUS_QUALITY_BREACH,
                    message=f"{sev} severity: {ratio:.1%} good < {threshold.min_good_ratio:.1%}",
                    passed=False,
                    severity="fail" if sev in ("critical", "high") else "warn",
                    quality_ratio=round(ratio, 4),
                    quality_min_ratio=threshold.min_good_ratio,
                    quality_severity=sev,
                )
            )
        return out

    @staticmethod
    def _evaluate_quality_counts(entity: str, counts: Dict[str, Any], quality: Any) -> List[SLOCheckResult]:
        """Gate a single run's counts against the quality SLO.

        Shared by the post-pipeline and out-of-band paths so both behave
        identically. Rules:

        * ``total == 0`` → no result (benign ``no_new_data`` tick; prolonged
          absence is the freshness SLO's job, not the quality gate).
        * ``good == 0`` while ``total > 0`` → total data loss. **Fails** when a
          quality SLO is configured (the domain opted into gating); otherwise a
          non-blocking **warn** so the loss is still visible without failing a
          domain that deliberately left ``slo.quality`` unset.
        * otherwise → threshold gate, but only when a quality SLO is configured.
        """
        results: List[SLOCheckResult] = []
        # Unmeasured is not zero: a run that reported no good/quarantined counts (a
        # generated dimension, e.g. gold_dim_date) gives no quality verdict. Falling back
        # to `source` for the total while `good` defaulted to 0 read it as total data loss
        # - "0 of 4018 rows blocked, 0 materialized" on a table holding all 4018 rows.
        if counts.get("good") is None and counts.get("quarantined") is None:
            return results
        total = counts.get("total") or counts.get("source") or 0
        good = counts.get("good") or 0
        quarantined = counts.get("quarantined") or 0

        if total == 0:
            return results

        good_ratio = good / total
        quarantine_ratio = quarantined / total

        if good == 0:
            # Total data loss. Respect the domain's opt-in: hard-fail only when a
            # quality SLO is configured; otherwise surface a non-blocking warning
            # (passed=True, severity="warn") so it's visible but doesn't fail a
            # domain that never opted into quality gating.
            if quality:
                results.append(
                    SLOCheckResult(
                        layer="quality",
                        entity=entity,
                        check_type="quality",
                        status=STATUS_ALL_QUARANTINED,
                        message=f"{quarantined} of {total} rows blocked, 0 materialized",
                        passed=False,
                        severity="fail",
                        quality_ratio=0.0,
                        quality_min_ratio=quality.min_good_ratio,
                        quality_quarantine_ratio=round(quarantine_ratio, 4),
                        quality_max_quarantine_ratio=quality.max_quarantine_ratio,
                    )
                )
            else:
                results.append(
                    SLOCheckResult(
                        layer="quality",
                        entity=entity,
                        check_type="quality",
                        status=STATUS_ALL_QUARANTINED,
                        message=f"{quarantined} of {total} rows blocked, 0 materialized; no quality SLO set",
                        passed=True,
                        severity="warn",
                        quality_ratio=0.0,
                    )
                )
            return results

        if quality:
            passed = good_ratio >= quality.min_good_ratio and quarantine_ratio <= quality.max_quarantine_ratio
            status = STATUS_OK if passed else STATUS_QUALITY_BREACH
            message = f"{good_ratio:.1%} good, {quarantine_ratio:.1%} quarantined"
            results.append(
                SLOCheckResult(
                    layer="quality",
                    entity=entity,
                    check_type="quality",
                    status=status,
                    message=message,
                    passed=passed,
                    severity="pass" if passed else "fail",
                    quality_ratio=round(good_ratio, 4),
                    # BOTH sides of the gate, as it was evaluated. `passed` above is an
                    # AND of two conditions, so reporting only the good ratio would leave
                    # a quarantine-driven failure looking inexplicable.
                    quality_min_ratio=quality.min_good_ratio,
                    quality_quarantine_ratio=round(quarantine_ratio, 4),
                    quality_max_quarantine_ratio=quality.max_quarantine_ratio,
                )
            )
        return results

    def _check_documents(self, contract: Any, layer: str, entity: str, run_log_table: str) -> Optional[SLOCheckResult]:
        """A table read from documents, judged by its own contract's ``quarantine.documents`` and not
        the domain's share of rows: one blurred photo is a whole batch. The pipeline's own rule, so
        the two cannot disagree. None for any other table, and where no run counted documents."""
        from lakelogic.core import document_quarantine as dq
        from lakelogic.core.run_log import recent_document_counts

        declared = getattr(contract, "contract_dict", None) or {}
        if not dq.reads_documents(declared):
            return None
        quarantine = {**(getattr(self.registry, "quarantine", None) or {}), **(declared.get("quarantine") or {})}
        limit = dq.limit_of({"quarantine": quarantine})
        engine = "spark" if self.spark else "duckdb" if self.duckdb_con else "polars"
        metadata = {
            **(getattr(self.registry, "metadata", None) or {}),
            "run_log_table": resolve_run_log_ref(run_log_table, "spark") if self.spark else run_log_table,
        }
        names = [entity, self._entity_table_name(contract, layer, entity)]
        found = recent_document_counts(metadata, names, layer, limit.documents, engine)
        if not found:
            return None
        (read, rejected), earlier = found[0], found[1:]
        reason = dq.over_the_limit(read, rejected, limit, earlier)
        return SLOCheckResult(
            layer="quality",
            entity=entity,
            check_type="quality",
            status=STATUS_QUALITY_BREACH if reason else STATUS_OK,
            message=reason or f"{rejected} of {read} documents rejected, within what its contract allows",
            passed=not reason,
            severity="fail" if reason else "pass",
            quality_ratio=round((read - rejected) / read, 4),
            quality_quarantine_ratio=round(rejected / read, 4),
            quality_max_quarantine_ratio=limit.share,
        )

    def _check_quality_from_run_log(self, quality: Any) -> List[SLOCheckResult]:
        """Evaluate quality for scheduled/out-of-band runs from the run log.

        Reads the latest non-``no_new_data`` run-log row per active contract and
        feeds its counts through :meth:`_evaluate_quality_counts`. Requires an
        engine and a configured ``run_log_table``; returns ``[]`` otherwise.
        """
        results: List[SLOCheckResult] = []
        # Snowflake and BigQuery too: this guard once left them out, so the domain's quality
        # standard was never checked there and nothing said so.
        if not self._has_engine():
            return results

        run_log_table = self._run_log_table()
        if not run_log_table:
            return results

        run_log_table.replace("`", "")
        spark_ref = resolve_run_log_ref(run_log_table, "spark")
        duckdb_ref = resolve_run_log_ref(run_log_table, "duckdb")

        for contract in self.registry.get_active_contracts():
            layer = contract.layer
            entity = contract.entity
            documents = self._check_documents(contract, layer, entity, run_log_table) if quality else None
            if documents is not None:
                results.append(documents)
                continue
            counts: Optional[Dict[str, Any]] = None
            try:
                if self.spark:
                    _q_where = f"""
                        FROM {spark_ref}
                        WHERE data_layer = '{layer}'
                          AND {self._dataset_predicate(contract, layer, entity)}
                          AND stage NOT IN ('no_new_data', 'reprocess')
                        ORDER BY timestamp DESC
                        LIMIT 1
                    """
                    _q_cols = "counts_source, counts_total, counts_good, counts_quarantined"
                    try:
                        row = self.spark.sql(
                            f"SELECT {_q_cols}, pipeline_run_id, run_id, report_json {_q_where}"
                        ).first()
                    except Exception:
                        row = self.spark.sql(f"SELECT {_q_cols} {_q_where}").first()
                    if row:
                        counts = {
                            "source": row["counts_source"],
                            "total": row["counts_total"],
                            "good": row["counts_good"],
                            "quarantined": row["counts_quarantined"],
                            "_pipeline_run_id": (
                                row["pipeline_run_id"] if "pipeline_run_id" in row.__fields__ else None
                            ),
                            "_run_id": row["run_id"] if "run_id" in row.__fields__ else None,
                            "_report": row["report_json"] if "report_json" in row.__fields__ else None,
                        }
                elif self._sql_con or self.duckdb_con:
                    _q_fetch = (
                        self._snowflake_fetchone if self._sql_con else lambda q: first_row(self.duckdb_con.execute(q))
                    )
                    _q_where = f"""
                        FROM {run_log_table if self._sql_con else duckdb_ref}
                        WHERE data_layer = '{layer}'
                          AND {self._dataset_predicate(contract, layer, entity)}
                          AND stage NOT IN ('no_new_data', 'reprocess')
                        ORDER BY timestamp DESC
                        LIMIT 1
                    """
                    _q_cols = "counts_source, counts_total, counts_good, counts_quarantined"
                    try:
                        res = _q_fetch(f"SELECT {_q_cols}, pipeline_run_id, run_id, report_json {_q_where}")
                    except Exception:
                        res = _q_fetch(f"SELECT {_q_cols} {_q_where}")
                    if res:
                        counts = {
                            "source": res[0],
                            "total": res[1],
                            "good": res[2],
                            "quarantined": res[3],
                            "_pipeline_run_id": res[4] if len(res) > 4 else None,
                            "_run_id": res[5] if len(res) > 5 else None,
                            "_report": res[6] if len(res) > 6 else None,
                        }
                else:
                    import polars as pl

                    storage_opts = self._resolve_storage_opts(run_log_table)
                    try:
                        df = _read_delta_local(run_log_table, storage_options=storage_opts)
                    except Exception:
                        df = pl.read_parquet(run_log_table, storage_options=storage_opts)
                    filtered = (
                        df.filter(
                            (pl.col("data_layer") == layer)
                            & (pl.col("dataset") == entity)
                            & (~pl.col("stage").is_in(["no_new_data", "reprocess"]))
                        )
                        .sort("timestamp", descending=True)
                        .head(1)
                    )
                    if not filtered.is_empty():
                        d = filtered.to_dicts()[0]
                        counts = {
                            "source": d.get("counts_source"),
                            "total": d.get("counts_total"),
                            "good": d.get("counts_good"),
                            "quarantined": d.get("counts_quarantined"),
                            "_pipeline_run_id": d.get("pipeline_run_id"),
                            "_run_id": d.get("run_id"),
                            "_report": d.get("report_json"),
                        }
            except Exception as e:
                logger.debug(f"Quality run-log read failed for {entity}: {e}")
                continue

            if counts is not None:
                # `_evaluate_quality_counts` is shared with the in-report path,
                # which has no run log behind it — so the produced-by ids are stamped
                # here, where the row was actually read, rather than threaded
                # through a signature that cannot always supply it.
                total = counts.get("total") or counts.get("source") or 0
                found = self._evaluate_quality_counts(entity, counts, quality)
                found += self._severity_breaches(entity, total, _counted_by_severity(counts.get("_report")), quality)
                for r in found:
                    r.produced_by_pipeline_run_id = counts.get("_pipeline_run_id")
                    r.produced_by_run_id = counts.get("_run_id")
                    results.append(r)

        return results

    def check_row_count_anomaly(
        self,
        entity: str,
        layer: str,
        actual_count: int,
        anomaly_cfg,
        check_field: Optional[str] = None,
        produced_by_run_id: Optional[str] = None,
        produced_by_pipeline_run_id: Optional[str] = None,
    ) -> Optional[SLOCheckResult]:
        """
        Compare actual row count against historical baseline from run logs.
        """
        if not anomaly_cfg or not anomaly_cfg.enabled:
            return None

        # Snowflake is an engine here too. This guard used to list three engines, so on the
        # Snowflake mesh — the one estate where dev, staging and prod share a run log — the
        # drift check silently never ran.
        if not self._has_engine():
            return None

        run_log_table = self._run_log_table()
        if not run_log_table:
            return None

        from .volume_baseline import describe, row_count_baseline, row_count_verdict, stamp, verdict_status

        # ENOUGH HISTORY TO SCOPE. The baseline is filtered to the judged run's environment
        # and, for `seasonal_median`, to a window of days — both in Python, after the fetch,
        # so one query shape serves every engine. Fetching only `lookback_runs + 1` rows would
        # leave a shared run log with a handful of same-environment runs, so fetch a bounded
        # slice of this one dataset's history instead.
        fetch = max(int(getattr(anomaly_cfg, "lookback_runs", 14) or 14) + 1, _ANOMALY_HISTORY_CAP)

        try:
            # `check_field` may be set on the anomaly config OR inherited from the
            # parent row-count config. The old line read it off anomaly_cfg only,
            # where the attribute did not exist, so hasattr() was always False and
            # the setting was silently ignored on every contract.
            check_field_name = getattr(anomaly_cfg, "check_field", None) or check_field or "counts_good"

            def _query(columns: str, ref: str) -> str:
                return f"""
                    SELECT {columns}
                    FROM {ref}
                    WHERE data_layer = '{layer}'
                      AND {self._dataset_predicate(None, layer, entity)}
                      AND stage NOT IN ('no_new_data', 'reprocess')
                    ORDER BY timestamp DESC
                    LIMIT {fetch}
                """

            # Newest columns first; a run log written before `environment` existed still
            # yields a verdict, just not an environment-scoped one.
            column_sets = (
                (f"{check_field_name} as cnt, timestamp, environment", ("cnt", "timestamp", "environment")),
                (f"{check_field_name} as cnt, timestamp", ("cnt", "timestamp")),
                (f"{check_field_name} as cnt", ("cnt",)),
            )

            def _first_that_runs(run):
                last_exc = None
                for columns, names in column_sets:
                    try:
                        return [_named(r, names) for r in run(columns)]
                    except Exception as exc:  # the column is absent in this run log
                        last_exc = exc
                raise last_exc

            if self.spark:
                spark_ref = resolve_run_log_ref(run_log_table, "spark")
                rows = _first_that_runs(lambda cols: self.spark.sql(_query(cols, spark_ref)).collect())
            elif self._sql_con:

                def _sf(cols):
                    cur = self._sql_con.cursor()
                    try:
                        cur.execute(_query(cols, run_log_table))
                        return cur.fetchall()
                    finally:
                        cur.close()

                rows = _first_that_runs(_sf)
            elif self.duckdb_con:
                duckdb_ref = resolve_run_log_ref(run_log_table, "duckdb")
                rows = _first_that_runs(lambda cols: self.duckdb_con.execute(_query(cols, duckdb_ref)).fetchall())
            else:
                import polars as pl

                storage_opts = self._resolve_storage_opts(run_log_table)
                try:
                    df = _read_delta_local(run_log_table, storage_options=storage_opts)
                except Exception as delta_e:
                    try:
                        df = pl.read_parquet(run_log_table, storage_options=storage_opts)
                    except Exception as parquet_e:
                        raise Exception(
                            f"read_delta failed: {str(delta_e)[:150]}... | read_parquet fallback failed: {str(parquet_e)[:150]}..."  # noqa: E501
                        ) from delta_e

                filtered = (
                    df.filter(
                        (pl.col("data_layer") == layer)
                        & (pl.col("dataset") == entity)
                        & (~pl.col("stage").is_in(["no_new_data", "reprocess"]))
                    )
                    .sort("timestamp", descending=True)
                    .head(fetch)
                )
                has_env = "environment" in filtered.columns
                rows = []
                for r in filtered.to_dicts():
                    row = {"cnt": r.get(check_field_name), "timestamp": r.get("timestamp")}
                    if has_env:
                        row["environment"] = r.get("environment")
                    rows.append(row)

        except Exception as e:
            logger.debug(f"Anomaly check query failed for {entity}: {e}")
            return None

        # A BASELINE MUST NOT CONTAIN THE VALUE IT IS JUDGING.
        # `actual_count` comes from the newest run-log row, and this query is
        # ordered newest-first — so that same row was the first element of its own
        # baseline. Live, that made the check unable to detect anything: with a
        # steady series the median simply BECAME the current value and every verdict
        # read `ratio=1.00x, baseline == rows`. The newest row is therefore the JUDGED
        # run — which is also where its environment and weekday come from — and only
        # the rows after it are history.
        if not rows:
            return None
        judged, history = rows[0], rows[1:]

        baseline = row_count_baseline(judged, history, anomaly_cfg)
        if baseline is None:
            logger.debug(
                f"Anomaly check skipped for {entity}: not enough history "
                f"(need {getattr(anomaly_cfg, 'min_runs_before_enforcement', 5)} runs)"
            )
            return None

        verdict = row_count_verdict(actual_count, baseline, anomaly_cfg)

        return SLOCheckResult(
            layer=layer,
            entity=entity,
            check_type="row_count",
            status=verdict_status(verdict),
            message=describe(actual_count, baseline, verdict, anomaly_cfg),
            passed=verdict.passed,
            severity="pass" if verdict.passed else "warn",
            row_count=actual_count,
            **stamp(baseline, verdict),
            # The LOOKBACK is the baseline, not the subject. This verdict judges
            # `actual_count`, which came from one specific run-log row, so it
            # carries that row's identity like the bounds check does. Without it an
            # anomaly is the one verdict you most want to trace — "volume dropped
            # 70%" is useless if you cannot name the run that dropped it.
            produced_by_run_id=produced_by_run_id,
            produced_by_pipeline_run_id=produced_by_pipeline_run_id,
        )

    def _check_match_history(self, now: datetime.datetime) -> List[SLOCheckResult]:
        """Matching history held longer than its contract allows.

        Each match run removes it, with the same function that finds it here, so a breach means the
        match has stopped running. Only a contract with its own ``compliance.retention`` is checked:
        the run applies no other period."""
        from lakelogic.core.match_tables import overdue_rows, retention_cutoff

        out: List[SLOCheckResult] = []
        for c in self.registry.get_active_contracts():
            document = getattr(c, "contract_dict", None) or {}
            match = document.get("match") if isinstance(document, dict) else None
            if not match or not _contract_retention(document):
                continue
            try:
                period, cutoff = retention_cutoff(document, now)
                engine = "spark" if self.spark else None
                overdue = overdue_rows(document.get("metadata") or {}, match["name"], cutoff, engine)
            except Exception as exc:
                logger.warning(f"  Retention of matching history for {c.entity} not checked: {type(exc).__name__}")
                continue
            count = sum(len(ids) for ids in overdue.values())
            out.append(
                SLOCheckResult(
                    layer=c.layer,
                    entity=c.entity,
                    check_type="retention",
                    status=STATUS_BREACHED if count else STATUS_OK,
                    passed=not count,
                    severity="fail" if count else "pass",
                    message=f"{count} row(s) of matching history older than {period}"
                    if count
                    else f"no matching history older than {period}",
                    retention_period=period,
                    retention_source="contract",
                )
            )
        return out

    def _check_source_retention(self, now: datetime.datetime) -> List[SLOCheckResult]:
        """Does the SOURCE system hold records longer than its own period?

        The domain's ``retention.source`` says how long the source should keep a record. It is
        measured on what the source sent in its last FULL load, as landed in bronze: the rows of
        the newest ``_lakelogic_loaded_at``. One result per bronze contract, ``layer="source"``.

        Not measurable (passed None, SKIPPED, with the reason) when the load is incremental
        (old untouched records never arrive, so it would read clean), when the clock starts at
        the end of a relationship (a creation date cannot measure it), when there is no record
        date (a load stamp says when we copied a row, not how old it is), or when there is no
        load time to find the last load."""
        from lakelogic.core.registry import _iso_period_to_minutes

        period = (self.registry.retention or {}).get("source")
        if not period:
            return []
        minutes = _iso_period_to_minutes(period)
        if not minutes:
            logger.warning(f"  Retention [source]: could not parse period '{period}' - source not checked.")
            return []

        storage = self.registry.storage
        freshness_config = self.registry.slo.freshness
        layer_slo = freshness_config.get("bronze")
        out: List[SLOCheckResult] = []

        def unmeasurable(entity: str, reason: str) -> SLOCheckResult:
            return SLOCheckResult(
                layer="source",
                entity=entity,
                check_type="retention",
                status=STATUS_SKIPPED,
                passed=None,
                severity="warn",
                message=f"not measurable: {reason}",
                retention_period=period,
                retention_limit_minutes=minutes,
                retention_source="domain",
            )

        for c in self.registry.get_active_contracts():
            if c.layer != "bronze":
                continue
            entity = c.entity
            document = getattr(c, "contract_dict", None) or {}
            source = document.get("source") if isinstance(document, dict) else None
            load_mode = str((source or {}).get("load_mode") or "full").lower() if isinstance(source, dict) else "full"
            if load_mode != "full":
                out.append(unmeasurable(entity, "incremental load"))
                continue
            comp = document.get("compliance") if isinstance(document, dict) else None
            ret = comp.get("retention") if isinstance(comp, dict) else None
            if isinstance(ret, dict) and str(ret.get("starts") or "").lower() == "relationship_ended":
                out.append(unmeasurable(entity, "clock starts when the relationship ends"))
                continue
            # The date that starts the clock, named with or without a period of its own.
            named = ret.get("column") if isinstance(ret, dict) else None
            columns = [
                col
                for col in retention_columns(
                    str(named) if named else None,
                    list(layer_slo.check_columns) if layer_slo else [],
                )
                if not _is_load_stamp(col)
            ]
            if not columns:
                out.append(unmeasurable(entity, "no record date"))
                continue

            polars_path = _local_or(
                resolve_materialization_path(
                    contract=c, registry_storage=storage, layer="bronze", system=self.registry.system, entity=entity
                )
            )
            schema_root = storage.bronze_root
            domain_catalog = getattr(storage, "domain_catalog", None)
            entity_table = self._entity_table_name(c, "bronze", entity)
            if schema_root:
                table = f"{schema_root}.{entity_table}".replace("`", "")
            elif polars_path:
                table = to_sql_table_ref(polars_path, "spark")
            elif domain_catalog:
                table = f"{domain_catalog}.{entity_table}".replace("`", "")
            else:
                continue

            min_ts, used, error = None, None, None
            for col in columns:
                try:
                    min_ts = self._oldest_in_last_load(table, polars_path, col)
                except _NoLoadTime:
                    error = "no load time to find the last load"
                    break
                except Exception:
                    continue
                if min_ts is not None:
                    used = col
                    break
            if error:
                out.append(unmeasurable(entity, error))
                continue
            if min_ts is None:
                out.append(unmeasurable(entity, "no record date"))
                continue

            oldest = _coerce_utc(min_ts)
            age = round((now - oldest).total_seconds() / 60, 1)
            passed = age <= minutes
            when = oldest.date().isoformat()
            out.append(
                SLOCheckResult(
                    layer="source",
                    entity=entity,
                    check_type="retention",
                    status=STATUS_OK if passed else STATUS_BREACHED,
                    passed=passed,
                    severity="pass" if passed else "fail",
                    message=(
                        f"oldest record {when}, within {period}; measured on the rows the source sent"
                        if passed
                        else f"holding records older than {period}: oldest {when}; measured on the rows the source sent"
                    ),
                    latest_ts=oldest.isoformat(),
                    retention_period=period,
                    retention_age_minutes=age,
                    retention_limit_minutes=minutes,
                    retention_source="domain",
                    retention_evidence="record_age",
                    source_column_used=used,
                )
            )
        return out

    def _oldest_in_last_load(self, table: str, path: Optional[str], column: str):
        """MIN(column) over the rows of the newest load. Raises _NoLoadTime when the table has
        no load stamp, so the last load cannot be told apart from older ones."""

        # Either load stamp: lineage writes `_lakelogic_processed_at` by default, some loads
        # `_lakelogic_loaded_at`. The first present marks the load.
        def pick(columns) -> str:
            for name in RETENTION_LOAD_COLUMNS:
                if name in columns:
                    return name
            raise _NoLoadTime()

        cast = f"TRY_CAST({column} AS TIMESTAMP)"
        if self.spark:
            stamp = pick(self.spark.table(table).columns)
            row = self.spark.sql(
                f"SELECT MIN({cast}) AS m FROM {table} WHERE {stamp} = (SELECT MAX({stamp}) FROM {table})"
            ).first()
            return row["m"] if row else None
        if self._sql_con:
            cast = (
                f"SAFE_CAST({column} AS TIMESTAMP)"
                if self._sql_dialect == "bigquery"
                else f"TRY_TO_TIMESTAMP(TO_VARCHAR({column}))"
            )
            for stamp in RETENTION_LOAD_COLUMNS:
                try:
                    res = self._snowflake_fetchone(
                        f"SELECT MIN({cast}) FROM {table} WHERE {stamp} = (SELECT MAX({stamp}) FROM {table})"
                    )
                except Exception as exc:
                    if stamp in str(exc).lower():
                        continue
                    raise
                return res[0] if res else None
            raise _NoLoadTime()
        if self.duckdb_con:
            for scan in ("delta_scan", "parquet_scan"):
                try:
                    cols = [
                        r[0] for r in self.duckdb_con.execute(f"DESCRIBE SELECT * FROM {scan}('{path}')").fetchall()
                    ]
                except Exception:
                    continue
                stamp = pick(cols)
                src = f"{scan}('{path}')"
                res = first_row(
                    self.duckdb_con.execute(
                        f"SELECT MIN({cast}) FROM {src} WHERE {stamp} = (SELECT MAX({stamp}) FROM {src})"
                    )
                )
                return res[0] if res else None
            return None
        import polars as pl

        opts = self._resolve_storage_opts(path)
        try:
            df = _read_delta_local(path, storage_options=opts)
        except Exception:
            df = pl.read_parquet(path, storage_options=opts)
        stamp = pick(df.columns)
        last = df.filter(pl.col(stamp) == pl.col(stamp).max())
        try:
            return _earliest(last, column)
        except Exception:
            return None

    def check_retention(self) -> List[SLOCheckResult]:
        """
        Check that no table contains records older than its layer's retention period.

        Retention is a MIN-timestamp check: queries MIN(check_columns[first present]) and
        fails if the oldest record exceeds the ISO 8601 retention window defined in
        registry.retention (e.g. bronze: P7D, silver: P90D, gold: P7Y).

        This is distinct from freshness (MAX check) — it detects data that should
        have been purged but is still present in the table.
        """
        from lakelogic.core.registry import _iso_period_to_minutes

        if not self.registry.retention and not any(
            _contract_retention(getattr(c, "contract_dict", None)) for c in self.registry.get_active_contracts()
        ):
            return []
        if not self.spark and not self.polars and not self.duckdb_con and not self._sql_con:
            logger.warning(
                "SLOValidator.check_retention requires a Spark session, polars=True, or duckdb_con. Skipping."
            )
            return []

        now = datetime.datetime.now(datetime.timezone.utc)
        results = []
        storage = self.registry.storage
        freshness_config = self.registry.slo.freshness

        layer_roots = {
            "bronze": storage.bronze_root,
            "silver": storage.silver_root,
            "gold": storage.gold_root,
        }

        # ── Parse each layer's period ONCE, not once per contract ────────────
        # `retention:` declares three values (bronze/silver/gold) and this loop runs
        # per CONTRACT — 18 of them here — so the same three ISO strings were parsed
        # 18 times. Worse, an unparseable period warned once per contract rather
        # than once per layer, so one typo in `gold:` produced six identical
        # warnings and read like six problems.
        retention_by_layer: Dict[str, tuple] = {}
        for _layer, _iso in (self.registry.retention or {}).items():
            _minutes = _iso_period_to_minutes(_iso)
            if not _minutes:
                logger.warning(
                    f"  ⚠ Retention [{_layer}]: could not parse period '{_iso}' — "
                    f"no contract in this layer will be retention-checked."
                )
                continue
            retention_by_layer[_layer] = (_iso, _minutes)

        results.extend(self._check_match_history(now))
        results.extend(self._check_source_retention(now))

        for reg_contract in self.registry.get_active_contracts():
            layer = reg_contract.layer
            entity = reg_contract.entity

            # THE CONTRACT'S OWN PROMISE WINS (OLC `compliance.retention`), so one table can
            # be held to a different period than its layer: driver records six years, trips
            # ninety days. An unparseable contract period is reported, not silently replaced
            # by the layer's — that would measure a promise nobody made for this table.
            own = _contract_retention(getattr(reg_contract, "contract_dict", None))
            if own:
                own_minutes = _iso_period_to_minutes(own["period"])
                if not own_minutes:
                    logger.warning(
                        f"  ⚠ Retention {layer}.{entity}: could not parse the contract's period "
                        f"'{own['period']}' — this contract is not retention-checked."
                    )
                    continue
                iso_period, retention_minutes, retention_source = own["period"], own_minutes, "contract"
            else:
                _period = retention_by_layer.get(layer)
                if not _period:
                    continue
                iso_period, retention_minutes = _period
                retention_source = "layer"

            # Source columns to probe — prefer freshness SLO config, fall back to
            # the audit columns the framework always writes.
            #
            # THE FALLBACK THE COMMENT PROMISED AND THE CODE DID NOT HAVE.
            # This read `check_columns` off `slo.freshness` and, finding none,
            # `continue`d at DEBUG level. So a domain that declares `retention:`
            # but no freshness objective silently measured nothing — retention is a
            # legal promise about deletion, and its absence looked identical to a
            # pass. The two are declared in different blocks (`retention:` is
            # top-level next to compliance; `slo.freshness` is a service level), so
            # one must not be able to switch the other off.
            #
            # RETENTION HAS ITS OWN COLUMN ORDER (2026-10-19). It used to borrow freshness's
            # `check_columns` — `updated_at` first — but the two ask opposite questions:
            # freshness wants the newest CHANGE, retention the date the clock STARTED. MIN of
            # `updated_at` makes a ten-year-old record touched last month read one month old,
            # and a load stamp re-written on every rebuild makes every row minutes old, so
            # retention passed whatever the table held. See `retention_columns`.
            layer_slo = freshness_config.get(layer)
            source_cols = retention_columns(
                own.get("column") if own else None,
                list(layer_slo.check_columns) if layer_slo else [],
            )

            schema_root = layer_roots.get(layer)
            polars_path = _local_or(
                resolve_materialization_path(
                    contract=reg_contract,
                    registry_storage=storage,
                    layer=layer,
                    system=self.registry.system,
                    entity=entity,
                )
            )

            # THE SAME THREE WAYS TO NAME A TABLE AS check_freshness.
            # This site was fixed for the crash but not for the catalog: a mesh that
            # addresses tables as `catalog`.schema.table sets no root and no path, so
            # every contract was skipped and `retention` produced ZERO rows — while
            # bronze P7D / silver P90D / gold P7Y sat declared and unmeasured, exactly
            # as freshness did. Fixing one of two identical sites is not fixing it.
            domain_catalog = getattr(storage, "domain_catalog", None)
            if not schema_root and not polars_path and not domain_catalog:
                logger.warning(
                    f"SLO retention skipped for {layer}.{entity}: no {layer}_root, "
                    f"no materialization path and no domain_catalog — nothing names "
                    f"a table to measure."
                )
                continue

            entity_table = self._entity_table_name(reg_contract, layer, entity)
            if schema_root:
                table_name = f"{schema_root}.{entity_table}".replace("`", "")
            elif polars_path:
                table_name = to_sql_table_ref(polars_path, "spark")
            else:
                table_name = f"{domain_catalog}.{entity_table}".replace("`", "")

            min_ts = None
            col_used = None

            for src_col in source_cols:
                try:
                    if self.spark:
                        row = self.spark.sql(
                            f"SELECT MIN(TRY_CAST({src_col} AS TIMESTAMP)) AS min_ts FROM {table_name}"
                        ).first()
                        min_ts = row["min_ts"] if row else None
                    elif self._sql_con:
                        # Snowflake and BigQuery hold tables, not files: read the table. Each
                        # has its own lenient cast (Snowflake's TRY_CAST takes only strings).
                        cast = (
                            f"SAFE_CAST({src_col} AS TIMESTAMP)"
                            if self._sql_dialect == "bigquery"
                            else f"TRY_TO_TIMESTAMP(TO_VARCHAR({src_col}))"
                        )
                        res = self._snowflake_fetchone(f"SELECT MIN({cast}) AS min_ts FROM {table_name}")
                        min_ts = res[0] if res else None
                    elif self.duckdb_con:
                        try:
                            res = first_row(
                                self.duckdb_con.execute(
                                    f"SELECT MIN(TRY_CAST({src_col} AS TIMESTAMP)) AS min_ts "
                                    f"FROM delta_scan('{polars_path}')"
                                )
                            )
                        except Exception:
                            res = first_row(
                                self.duckdb_con.execute(
                                    f"SELECT MIN(TRY_CAST({src_col} AS TIMESTAMP)) AS min_ts "
                                    f"FROM parquet_scan('{polars_path}')"
                                )
                            )
                        min_ts = res[0] if res else None
                    else:
                        import polars as pl

                        storage_opts = self._resolve_storage_opts(polars_path)
                        try:
                            src_df = _read_delta_local(polars_path, storage_options=storage_opts)
                        except Exception:
                            src_df = pl.read_parquet(polars_path, storage_options=storage_opts)
                        try:
                            min_ts = _earliest(src_df, src_col)
                        except Exception:
                            min_ts = None

                    if min_ts is not None:
                        col_used = src_col
                        break
                except Exception:
                    continue

            if min_ts is None:
                logger.debug(f"  ⏭ Retention [{layer}] {entity}: no valid timestamp found in {source_cols} — skipped")
                continue

            # Naive timestamps are assumed UTC (never host-localized); see _coerce_utc.
            min_utc = _coerce_utc(min_ts)

            age_minutes = round((now - min_utc).total_seconds() / 60, 1)
            passed: Optional[bool] = age_minutes <= retention_minutes
            evidence = "load_time" if _is_load_stamp(col_used) else "record_age"

            _age = _humanise_minutes(age_minutes)
            _limit = _humanise_minutes(retention_minutes)
            status = STATUS_OK if passed else STATUS_BREACHED
            message = (
                f"oldest record {_age}, limit {iso_period} = {_limit} via '{col_used}'"
                if passed
                else f"oldest record {_age} exceeds {iso_period} = {_limit} via '{col_used}'"
            )
            if passed and evidence == "load_time":
                # A load stamp can prove data is OLD (if even the load is past the limit,
                # the record is too), never that it is young. Not a pass: unmeasured.
                passed, status = None, STATUS_WARN
                message = (
                    f"only a load time was found ('{col_used}', {_age}): it shows when rows were "
                    f"loaded, not how old they are — set compliance.retention.column"
                )
            logger.debug(f"   🗄 Retention [{layer}] {entity}: {status_icon(status, passed)} {status} ({message})")

            results.append(
                SLOCheckResult(
                    layer=layer,
                    entity=entity,
                    check_type="retention",
                    status=status,
                    message=message,
                    passed=passed,
                    severity="pass" if passed else ("warn" if passed is None else "fail"),
                    retention_period=iso_period,
                    retention_age_minutes=age_minutes,
                    retention_limit_minutes=retention_minutes,
                    retention_source=retention_source,
                    retention_evidence=evidence,
                    # `source_column_used` IS shared on purpose: it means "which
                    # timestamp column was resolved" for freshness and retention
                    # alike — same word, same meaning. The two above are not.
                    source_column_used=col_used,
                )
            )

        return results

    def run_checks(
        self,
        environment: Optional[str] = None,
        report: Optional[Dict[str, Any]] = None,
        pipeline_run_id: Optional[str] = None,
    ) -> SLOReport:
        """
        Run all configured SLO checks and return a unified report.

        Args:
            environment:     Target environment name (dev/staging/prod).
            report:          Pipeline run report dict — enables quality checks
                             when called post-pipeline. None when running
                             independently (quality checks read from run_log instead).
            pipeline_run_id: Optional FK to run_log. Populated when triggered
                             post-pipeline; None for scheduled independent runs.
        """
        from uuid import uuid4

        check_run_id = str(uuid4())
        now = datetime.datetime.now(datetime.timezone.utc)
        results = []

        if self.registry.slo.freshness:
            results.extend(self.check_freshness())

        if self.registry.slo.row_count:
            results.extend(self.check_row_counts())

        if self.registry.retention:
            results.extend(self.check_retention())

        quality_results = self.check_quality(report=report)
        results.extend(quality_results)

        # `passed is None` is NOT_SET — unmeasured, never a breach.
        failures = [r for r in results if r.passed is False]

        # Write results to _slo_checks table — non-blocking, never raises
        try:
            from lakelogic.core.run_log import write_slo_checks

            write_slo_checks(self.registry, results, check_run_id, pipeline_run_id)
        except Exception as exc:
            logger.warning(f"SLO checks write failed (results still returned): {exc}")

        return SLOReport(
            domain=self.registry.domain,
            system=self.registry.system,
            timestamp=now.isoformat(),
            passed=len(failures) == 0,
            check_run_id=check_run_id,
            pipeline_run_id=pipeline_run_id,
            failures=failures,
            results=results,
        )

    def notify_breaches(self, breaches: List[SLOCheckResult]) -> None:
        """
        Send notifications to domain owners for all failed SLO checks via Apprise.
        Extracts webhooks from the global notifications block in the Domain Registry
        that have explicitly subscribed to the 'slo_breach' event.
        """
        failures = [b for b in breaches if b.passed is False]
        if not failures:
            return

        try:
            import apprise

            apobj = apprise.Apprise()
        except ImportError:
            logger.warning("apprise is not installed. Skipping SLO Slack notifications. (pip install apprise)")
            return

        # Load webhooks from registry notifications block
        notifications = getattr(self.registry, "notifications", [])
        channel_count = 0

        for cfg in notifications:
            target = cfg.get("target")
            events = [e.lower() for e in cfg.get("on_events", [])]
            if target and "slo_breach" in events:
                apobj.add(target)
                channel_count += 1

        # Also load from legacy / metadata domain ownership contacts
        contacts = self.registry.ownership.get("contacts", []) if self.registry.ownership else []
        for contact in contacts:
            slack_url = contact.get("slack")
            if slack_url:
                apobj.add(slack_url)
                channel_count += 1

            teams_url = contact.get("teams")
            if teams_url:
                apobj.add(teams_url)
                channel_count += 1

            webhook_url = contact.get("webhook")
            if webhook_url:
                apobj.add(webhook_url)
                channel_count += 1

            email = contact.get("email")
            if email:
                if "://" in email:  # Ensure it is an apprise URI (mailto://)
                    apobj.add(email)
                    channel_count += 1
                else:
                    import os

                    global_smtp = os.getenv("LAKELOGIC_SMTP_URI")
                    if global_smtp:
                        # Append the target email as a path object. Apprise natively standardizes
                        # this structure for both mailto:// and sendgrid:// and other APIs!
                        base_url = global_smtp.rstrip("/")
                        apobj.add(f"{base_url}/{email}")
                        channel_count += 1
                    else:
                        logger.warning(
                            f"Email contact '{email}' is not a valid Apprise URI. Emails require full SMTP configuration schema (e.g. mailto://...) or the LAKELOGIC_SMTP_URI environment variable. Skipping this target."  # noqa: E501
                        )

        if channel_count == 0:
            logger.debug("No valid notification targets found or subscribed to 'slo_breach'. SLO alerts skipped.")
            return

        msg = f"LakeLogic SLO Alert: {len(failures)} SLA breaches detected in the '{self.registry.domain}' domain.\n\n"
        for f in failures:
            msg += f"- {f.layer}.{f.entity}: {format_status(f)} (Type: {f.check_type})\n"

        apobj.notify(body=msg, title=f"LakeLogic Domain SLO Breach ({self.registry.domain})")
        logger.info(f"Dispatched SLO alerts to {channel_count} channels via Apprise.")


# ── Standalone helpers (used by DataProcessor.run) ───────────────────────────


def _humanise_minutes(minutes: float) -> str:
    """Render a duration in the unit a reader actually thinks in.

    Retention periods are declared in ISO 8601 (P7D, P90D, P7Y) and compared in
    minutes, so the verdict read "oldest record 1431min, limit 10080min" — and for
    gold, "limit 3679200min". Nobody can check that against a P7Y promise at a
    glance, which matters because retention is a legal statement about deletion and
    someone has to be able to read it.

    MINUTES REMAIN THE ONE STORED UNIT. `source_delay_minutes` and
    `source_slo_max_minutes` are unchanged, so nothing downstream re-learns a second
    unit; this only formats the human-facing string.
    """
    if minutes < 90:
        return f"{minutes:.0f} min"
    hours = minutes / 60
    if hours < 48:
        return f"{hours:.1f} hours"
    days = hours / 24
    if days < 730:
        return f"{days:.1f} days"
    return f"{days / 365:.1f} years"


def _parse_duration_seconds(value: Any) -> Optional[float]:
    """Parse a duration string (e.g. '24h', '30m') into seconds.

    Numeric values are treated as *hours* for backward compatibility.
    Returns ``None`` for ``None`` input.
    """
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) * 3600.0  # treat raw numbers as hours
    # "24h", "90 minutes", "2 days"; a bare number is hours. "24 hours" raised until 2026-12-26.
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([a-z]*)", str(value).strip().lower())
    if not match:
        return None
    unit = match.group(2)
    seconds = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0, "w": 604800.0, "": 3600.0}
    names = {"sec": "s", "second": "s", "min": "m", "minute": "m", "hr": "h", "hour": "h", "day": "d", "week": "w"}
    unit = names.get(unit.rstrip("s") or unit, unit)
    return float(match.group(1)) * seconds[unit] if unit in seconds else None


def _coerce_datetime(value: Any) -> Optional[datetime.datetime]:
    """Coerce a value to a timezone-aware ``datetime``.

    Returns ``None`` for ``None`` or unparsable input.
    """
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=datetime.timezone.utc)
        return value
    try:
        s = str(value).strip()
        dt = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt
    except (ValueError, TypeError):
        return None


def _get_max_timestamp(df: Any, field: str, engine_name: str) -> Optional[datetime.datetime]:
    """Get the maximum timestamp value from a dataframe column."""
    try:
        if engine_name == "polars":
            import polars as pl

            if isinstance(df, (pl.DataFrame, pl.LazyFrame)):
                if isinstance(df, pl.LazyFrame):
                    df = df.collect()
                if field not in df.columns or df.is_empty():
                    return None
                val = df.select(pl.col(field).max()).item()
                return _coerce_datetime(val)
        if engine_name == "duckdb":
            import duckdb

            if isinstance(df, duckdb.DuckDBPyRelation):
                result = df.aggregate(f"MAX({field})").fetchall()
                return _coerce_datetime(result[0][0]) if result else None
    except Exception as e:
        logger.debug(f"_get_max_timestamp failed: {e}")
    return None


def _non_null_ratio(df: Any, field: str, engine_name: str) -> Optional[float]:
    """Compute the ratio of non-null values for a given column."""
    try:
        if engine_name == "polars":
            import polars as pl

            if isinstance(df, (pl.DataFrame, pl.LazyFrame)):
                if isinstance(df, pl.LazyFrame):
                    df = df.collect()
                if field not in df.columns or df.is_empty():
                    return None
                total = len(df)
                non_null = total - df.select(pl.col(field).null_count()).item()
                return non_null / total if total > 0 else None
        if engine_name == "duckdb":
            import duckdb

            if isinstance(df, duckdb.DuckDBPyRelation):
                result = df.aggregate(f"COUNT({field}), COUNT(*)").fetchall()
                if result and result[0][1] > 0:
                    return result[0][0] / result[0][1]
                return None
    except Exception as e:
        logger.debug(f"_non_null_ratio failed: {e}")
    return None


def _compute_freshness(good_df: Any, freshness_obj: Any, engine_name: str) -> Dict[str, Any]:
    """Evaluate freshness SLO for a single contract run."""
    if freshness_obj is None:
        return {}
    field = freshness_obj.get("field") if isinstance(freshness_obj, dict) else getattr(freshness_obj, "field", None)
    threshold = (
        freshness_obj.get("threshold") if isinstance(freshness_obj, dict) else getattr(freshness_obj, "threshold", None)
    )

    if not field:
        if not freshness_obj:
            return {}
        # Said, not skipped: a freshness target with no column to measure was reported as nothing.
        limit = threshold if threshold is not None else freshness_obj
        return {"threshold": str(limit), "passed": None, "reason": "not measured: name the timestamp column in `field`"}

    max_ts = _get_max_timestamp(good_df, field, engine_name)
    threshold_secs = _parse_duration_seconds(threshold)
    if max_ts is None or threshold_secs is None:
        return {"field": field, "passed": False, "reason": "no_data_or_threshold"}

    now = datetime.datetime.now(datetime.timezone.utc)
    delay_secs = (now - max_ts).total_seconds()
    passed = delay_secs <= threshold_secs

    result = {
        "field": field,
        "threshold": str(threshold),
        "delay_seconds": round(delay_secs, 1),
        "passed": passed,
    }

    # Source-time freshness (if configured at contract level)
    source_field = (
        freshness_obj.get("source_field")
        if isinstance(freshness_obj, dict)
        else getattr(freshness_obj, "source_field", None)
    )
    source_threshold = (
        freshness_obj.get("source_threshold")
        if isinstance(freshness_obj, dict)
        else getattr(freshness_obj, "source_threshold", None)
    )
    if source_field:
        source_ts = _get_max_timestamp(good_df, source_field, engine_name)
        source_threshold_secs = _parse_duration_seconds(source_threshold)
        if source_ts is not None and source_threshold_secs is not None:
            source_delay = (now - source_ts).total_seconds()
            result["source_age_seconds"] = round(source_delay, 1)
            result["source_passed"] = source_delay <= source_threshold_secs

    return result


def _compute_availability(
    good_df: Any,
    counts: Dict[str, Optional[int]],
    availability_obj: Any,
    engine_name: str,
) -> Dict[str, Any]:
    """Evaluate availability SLO for a single contract run."""
    if availability_obj is None:
        return {}
    field = (
        availability_obj.get("field")
        if isinstance(availability_obj, dict)
        else getattr(availability_obj, "field", None)
    )
    threshold = (
        availability_obj.get("threshold")
        if isinstance(availability_obj, dict)
        else getattr(availability_obj, "threshold", None)
    )

    if not field or threshold is None:
        return {}

    ratio = _non_null_ratio(good_df, field, engine_name)
    if ratio is None:
        return {"field": field, "passed": False, "reason": "no_data"}

    pct = ratio * 100.0
    passed = pct >= float(threshold)

    return {
        "field": field,
        "threshold": float(threshold),
        "actual_pct": round(pct, 2),
        "passed": passed,
    }


def _merge_slo_config(system_slo: Optional[Dict[str, Any]], contract_slo: Any) -> Dict[str, Any]:
    """Merge contract-level SLOs over system-level defaults (deep merge).

    Contract-level values take precedence. If a contract doesn't define
    a specific SLO section, the system default applies.
    """
    merged: Dict[str, Any] = {}
    if system_slo:
        merged.update(system_slo)
    if contract_slo is None:
        return merged
    contract_dict = (
        contract_slo
        if isinstance(contract_slo, dict)
        else (contract_slo.model_dump() if hasattr(contract_slo, "model_dump") else {})
    )
    for k, v in contract_dict.items():
        if v is None:
            continue
        if isinstance(v, dict) and k in merged and isinstance(merged[k], dict):
            merged[k] = {**merged[k], **v}
        else:
            merged[k] = v
    return merged


def _compute_row_count(counts: Dict[str, Optional[int]], cfg: Any) -> Dict[str, Any]:
    """This run's row count against ``service_levels.row_count``. The limits are inclusive."""
    if not isinstance(cfg, dict) or (cfg.get("min_rows") is None and cfg.get("max_rows") is None):
        return {}
    field = str(cfg.get("check_field") or "counts_good")
    value = (counts or {}).get(field[len("counts_") :] if field.startswith("counts_") else field)
    result: Dict[str, Any] = {"field": field, "min_rows": cfg.get("min_rows"), "max_rows": cfg.get("max_rows")}
    if value is None:
        return {**result, "passed": None, "reason": "not measured: this run did not count those rows"}
    low, high = result["min_rows"], result["max_rows"]
    passed = (low is None or value >= low) and (high is None or value <= high)
    return {**result, "rows": int(value), "passed": passed}


def compute_slos(
    contract: Any,
    good_df: Any,
    counts: Dict[str, Optional[int]],
    engine_name: str,
    registry_slo: Optional[Any] = None,
) -> Dict[str, Any]:
    """Compute per-contract SLO scores (freshness + availability + quality).

    This is the lightweight, per-run variant used by ``DataProcessor.run()``.
    For domain-wide SLO checks, use :class:`SLOValidator`.

    Parameters
    ----------
    contract : DataContract
        The contract being processed.
    good_df : DataFrame
        The good (non-quarantined) output dataframe.
    counts : dict
        Row counts dict (source, good, quarantined, total).
    engine_name : str
        Engine name (polars, spark, duckdb).
    registry_slo : RegistrySLO, optional
        System-level SLO config from the registry. Used as defaults when
        the contract doesn't define its own ``service_levels``.
    """
    contract_slo = getattr(contract, "service_levels", None)

    # Merge contract-level overrides with system-level defaults
    system_slo_dict = None
    if registry_slo:
        system_slo_dict = registry_slo.model_dump() if hasattr(registry_slo, "model_dump") else {}
    slo_cfg = _merge_slo_config(system_slo_dict, contract_slo)

    if not slo_cfg:
        return {}

    result: Dict[str, Any] = {}

    freshness = slo_cfg.get("freshness")
    if freshness:
        result["freshness"] = _compute_freshness(good_df, freshness, engine_name)

    availability = slo_cfg.get("availability")
    if availability:
        result["availability"] = _compute_availability(good_df, counts, availability, engine_name)

    # Declared and never checked until 2026-12-26.
    row_count = _compute_row_count(counts, slo_cfg.get("row_count"))
    if row_count:
        result["row_count"] = row_count

    return result
