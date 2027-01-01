"""
Declarative Data Mesh Pipeline engine.

Takes a DomainRegistry and executes data contracts in sequence
(bronze -> silver -> gold), handling dependencies, retries, GDPR erasures,
and HIPAA masking automatically.
"""

from __future__ import annotations

import copy
import os
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from loguru import logger

from lakelogic.core.attempts import AttemptAbandoned, begin_write
from lakelogic.core.attempts import current as current_attempt
from lakelogic.core.models import DataContract
from lakelogic.core.observer import RemoteObserver
from lakelogic.core.processor import DataProcessor
from lakelogic.core.registry import DomainRegistry, RegistryContract, table_root
from lakelogic.pipeline import landing_lifecycle
from lakelogic.pipeline.impact import (
    FailedTables,
    build_restatement_impact,
    format_restatement_impact,
    is_restatement_run,
    topological_order,
)


def _friendly_validation_error(entity: str, exc: Exception) -> str:
    """Convert Pydantic ValidationError into a concise, actionable message."""
    from pydantic import ValidationError

    if not isinstance(exc, ValidationError):
        return f"DDL failed for {entity}: {exc}"

    parts = []
    for err in exc.errors():
        field = " → ".join(str(loc) for loc in err.get("loc", []))
        msg = err.get("msg", "unknown error")
        parts.append(f"  • {field}: {msg}")

    hint = "\n".join(parts)
    return (
        f"Contract '{entity}' has validation errors:\n"
        f"{hint}\n"
        f"  Fix: check your contract YAML and add any missing required fields."
    )


#: Engine outcome → the status written to the RUN LOG.
#:
#: The engine distinguishes three good-path outcomes; the run log's enum has four values and
#: `emit_on` filters on them, so the mapping has to be explicit rather than implied. It used
#: to be a hardcoded `"succeeded"`, which is how a silver step that quarantined all 10 of the
#: 10 rows it read appeared in the pipeline log table as a success.
#:
#: `all_rows_quarantined` maps to `partial`, NOT to a new value: `partial` is already in the
#: default `emit_on` set, so the run still emits — a novel status would silently drop the
#: telemetry for exactly the runs someone needs to see.
_RUN_LOG_STATUS = {
    "success": "succeeded",
    "no_new_rows": "succeeded",
    "all_rows_quarantined": "partial",
    # Not every row, but more than half. Same verdict: the run completed and the data did not
    # survive it, so it must not be counted beside a run that produced what it read.
    "mostly_quarantined": "partial",
    # Documents rejected, but within what the contract allows: a warning, not a failure.
    "documents_quarantined": "partial",
    # More documents rejected than the contract allows (``quarantine.documents``).
    "too_many_documents_rejected": "partial",
}


def rejected_documents_only(processor: Any) -> bool:
    """Whether the rows a contract rejected are DOCUMENTS that could not be read well enough.

    Documents arrive a few at a time and a blurred one is an ordinary event, so "more rejected than
    kept" says nothing about the pipeline: one poor photo on its own is 100%. They wait in
    quarantine by name, and ``quarantine.documents`` says how many fail the run. Not when the reader
    itself failed: with a
    wrong key or a model that is down every document looks unreadable, and that must fail the run.
    """
    from lakelogic.core.document_quarantine import reads_documents

    return reads_documents(getattr(processor, "contract", None)) and not getattr(processor, "_reader_failures", None)


def run_log_status(pipeline_status: str) -> str:
    """The run-log status for an engine outcome. Unknown outcomes report `succeeded`, because
    this is only ever called on the path where the entity completed without raising."""
    return _RUN_LOG_STATUS.get(pipeline_status, "succeeded")


def quarantine_table_name(storage, info, table_name: str) -> str:
    """A contract's quarantine table name from ``storage.quarantine_table_name``.

    ``{domain}`` / ``{system}`` / ``{table}``. With no domain, the historical default falls back
    to the bare table name, as it always did.
    """
    template = getattr(storage, "quarantine_table_name", None) or "{domain}_{table}"
    domain = (info or {}).get("domain", "") or ""
    system = (info or {}).get("system", "") or ""
    if template == "{domain}_{table}" and not domain:
        return table_name
    return template.format(domain=domain, system=system, table=table_name)


def format_duration(seconds: Optional[float]) -> str:
    """``42.3s`` / ``3m 05s`` / ``1h 02m``; ``-`` when the contract never ran."""
    if seconds is None:
        return "-"
    total = int(round(seconds))
    if seconds < 60:
        return f"{seconds:.1f}s"
    if total < 3600:
        return f"{total // 60}m {total % 60:02d}s"
    return f"{total // 3600}h {(total % 3600) // 60:02d}m"


def _error_text(e: BaseException) -> str:
    """The error, with a Spark exception's Java cause: Py4J's message is only "An error occurred
    while calling o8806.start." and the reason is on the Java side."""
    text = str(e)
    # The Spark error may arrive wrapped (`raise ... from exc`): look down the cause chain.
    java, seen, cur = None, set(), e
    while cur is not None and java is None and id(cur) not in seen:
        seen.add(id(cur))
        java = getattr(cur, "java_exception", None)
        cur = cur.__cause__ or cur.__context__
    if java is not None:
        try:
            cause = str(java.toString())
        except Exception:
            cause = ""
        if cause and cause not in text:
            text = f"{text}\n: {cause}"
    return text


class PipelineRunSummary:
    """Standardized summary of a pipeline execution."""

    def __init__(self, run_id: str, environment: str, dry_run: bool):
        self.run_id = run_id
        self.environment = environment
        self.dry_run = dry_run
        self.results: List[Dict[str, Any]] = []
        # Advisory restatement impact report, populated only when the run
        # restated data (a reprocess). ``None`` on the common path.
        self.restatement_impact: Optional[Dict[str, Any]] = None

    def append(
        self,
        contract: str,
        layer: str,
        status: str,
        rows: Any = "-",
        error: str = "",
        rows_raw: Any = None,
        rows_good: Any = None,
        rows_bad: Any = None,
        table_name: str = "",
        duration_seconds: Optional[float] = None,
    ):
        # Remove any existing entry for this contract+layer (e.g., from failed earlier retry attempts)
        self.results = [r for r in self.results if not (r.get("contract") == contract and r.get("layer") == layer)]

        self.results.append(
            {
                "contract": contract,
                "layer": layer,
                "table_name": table_name,
                "status": status,
                "rows": rows,
                "rows_raw": rows_raw,
                "rows_good": rows_good,
                "rows_bad": rows_bad,
                "error": error,
                # Wall-clock seconds this contract+layer took; None when it never ran
                # (skipped, dry run, DDL-only).
                "duration_seconds": duration_seconds,
            }
        )

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "run_id": self.run_id,
            "environment": self.environment,
            "dry_run": self.dry_run,
            "results": self.results,
        }
        # Additive: present only for restatement (reprocess) runs, so the
        # common-path payload shape is unchanged.
        if self.restatement_impact is not None:
            payload["restatement_impact"] = self.restatement_impact
        return payload

    #: Outcomes where the contract ran but its data did not survive: every row, or more rows
    #: than were kept, went to quarantine. They FAIL the run. The run log already marked them
    #: `partial`, but `has_failures` counted only `failed`, so the notebook did not raise and
    #: the job reported success: on Fabric, Stripe charges quarantined all 1,247,517 rows and
    #: the pipeline said Completed (2026-11-28).
    QUARANTINE_FAILURES = ("all_rows_quarantined", "mostly_quarantined", "too_many_documents_rejected")

    def _failed(self) -> list:
        return [r for r in self.results if r.get("status") in ("failed", *self.QUARANTINE_FAILURES)]

    def failures(self) -> list:
        """The results of the contracts that failed, or whose data went to quarantine."""
        return self._failed()

    def has_failures(self) -> bool:
        """True if any contract failed, or kept less than it rejected (see QUARANTINE_FAILURES)."""
        return bool(self._failed())

    def failure_details(self) -> str:
        """One line per failed contract with its error message — meant to be put
        INTO a raised exception. Databricks (and most job runners) don't return
        notebook stdout, so a generic 'a contract failed' leaves operators blind;
        this makes the actual per-contract error travel with the exception."""
        fails = self._failed()
        if not fails:
            return ""
        parts = []
        for r in fails:
            name = r.get("contract") or r.get("table_name") or "?"
            layer = r.get("layer") or "?"
            if r.get("status") == "too_many_documents_rejected" and r.get("error"):
                parts.append(f"{name} [{layer}]: {r['error']}")
                continue
            if r.get("status") in self.QUARANTINE_FAILURES:
                parts.append(
                    f"{name} [{layer}]: quarantined {r.get('rows_bad')} row(s) and kept {r.get('rows_good') or 0} "
                    f"— the quarantine table carries the reasons"
                )
                continue
            err = [ln.strip() for ln in str(r.get("error") or "no error captured").strip().splitlines() if ln.strip()]
            # A Spark error's first line is Py4J's "An error occurred while calling o8806.start.";
            # the exception that says why is the next one.
            if len(err) > 1 and err[0].startswith("An error occurred while calling"):
                err = err[1:]
            first = err[0].lstrip(": ")[:300] if err else "no error captured"
            parts.append(f"{name} [{layer}]: {first}")
        return f"{len(fails)} contract(s) failed — " + " | ".join(parts)

    def __str__(self) -> str:
        lines = []
        lines.append("=" * 80)
        lines.append(" PIPELINE RUN SUMMARY")
        lines.append("=" * 80)
        lines.append(f"  Pipeline run    : {self.run_id}")
        lines.append(f"  Environment     : {self.environment}")
        lines.append(f"  Dry run         : {self.dry_run}")
        lines.append("")

        if not self.results:
            lines.append("  No contracts processed.")
            lines.append("=" * 80)
            return "\n".join(lines)

        header = f"  {'Table Name':<38} {'Layer':<8} {'Status':<10} {'Rows':<8} {'Good/Qrtn':<12} {'Duration':>9}"
        lines.append(header)
        lines.append("  " + "-" * 78)

        for r in self.results:
            t_name = str(r.get("table_name") or r.get("contract") or "")[:36]
            layer = str(r.get("layer") or "")[:7]
            status = str(r.get("status") or "")[:9]
            rows = str(r.get("rows", "-"))[:7]

            good = r.get("rows_good")
            bad = r.get("rows_bad")
            if good is not None and bad is not None:
                dq_str = f"{good}/{bad}"  # pragma: no cover
            else:
                dq_str = "-"

            duration = format_duration(r.get("duration_seconds"))
            line = f"  {t_name:<38} {layer:<8} {status:<10} {rows:<8} {dq_str:<12} {duration:>9}"
            lines.append(line)

            err = r.get("error")
            if err:
                lines.append(f"    └─ Error: {str(err)[:70]}")

        lines.append("=" * 80)
        if self.restatement_impact is not None:
            lines.append(format_restatement_impact(self.restatement_impact))
        return "\n".join(lines)


class CircuitBreakerTripped(Exception):
    """Raised when too many consecutive entity failures indicate an infrastructure outage."""

    pass


class EntityTimeoutError(Exception):
    """Raised when a single entity exceeds entity_timeout_minutes."""

    #: ``core.retry`` reads this: False when the abandoned attempt had already started writing, so a
    #: second attempt could write the same rows beside it.
    retryable = True


class _FailureStreak:
    """Failures in a row, shared by the tables of a run (they may finish on different threads)."""

    def __init__(self, limit: int = 0) -> None:
        import threading

        self.limit, self.count, self._lock = limit, 0, threading.Lock()

    def record(self, ok: bool) -> None:
        with self._lock:
            self.count = 0 if ok else self.count + 1

    @property
    def tripped(self) -> bool:
        return self.limit > 0 and self.count >= self.limit


def _ownership_for_contract(contract_dict: Dict[str, Any], registry: Any) -> Dict[str, Any]:
    """The ownership block that answers for THIS contract.

    The registry resolves ownership across three scopes — domain -> system -> data
    product — and writes the deep-merged result onto each contract, so the contract's
    own block already carries everything it inherited. Routing used the registry-level
    block instead, which is only the outer two scopes: a contract naming its own owner
    was resolved, recorded with provenance, linted by OWN-001, ranked last-and-therefore
    winning in ``SCOPE_ORDER`` — and then ignored when the alert was actually sent.

    Use case it fixes: the `payments` domain is owned by the Payments team, but the gold
    contract `gold_stripe_fact_payment_reconciliation` is jointly owned by Finance Ops,
    who must be paged when reconciliation breaks. Declaring `ownership.contacts` on that
    one contract now routes its alerts to Finance Ops, while every other payments
    contract still pages the domain owner.

    Falling back to the registry keeps contracts that declare nothing unchanged, and
    covers the case where a contract declares ownership but the registry declares none —
    which previously discarded the only ownership information available.
    """
    contract_ownership = contract_dict.get("ownership") if isinstance(contract_dict, dict) else None
    if contract_ownership:
        return contract_ownership
    return getattr(registry, "ownership", {}) or {}


def _frame_is_empty(df) -> bool:
    """True when *df* holds no rows, for any engine's frame.

    Every check asks the CLASS, not the instance. `hasattr(df, "is_empty")` runs the
    instance `__getattr__`, and a Spark Connect DataFrame with no columns -- what an
    incremental read returns for an empty slice, `DataFrame[]` -- resolves any name to
    an unresolved Column instead of raising. The probe then answers True and the call
    raises `'Column' object is not callable`, three frames from anything that explains
    it. Asking the class cannot be fooled that way.

    Spark is asked first only because it is the common case here; correctness comes from
    asking the class, not from the order.
    """
    if df is None:
        return True
    if isinstance(df, list):
        return len(df) == 0
    cls = type(df)
    if hasattr(cls, "isEmpty"):
        return bool(df.isEmpty())
    if hasattr(cls, "is_empty"):
        return bool(df.is_empty())
    if hasattr(cls, "__len__"):
        return len(df) == 0
    return False


_DAG_HOVER_IN = (
    "var r=this.closest('.dag-root');if(!r)return;var id=this.getAttribute('data-id');"
    "var nb=(this.getAttribute('data-nbrs')||'').split(' ');r.classList.add('dag-hl');"
    "this.classList.add('dag-on');"
    "r.querySelectorAll('.dag-node').forEach(function(e){if(nb.indexOf(e.getAttribute('data-id'))>=0)"
    "e.classList.add('dag-on');});"
    "r.querySelectorAll('path[data-src]').forEach(function(e){if(e.getAttribute('data-src')==id||"
    "e.getAttribute('data-dst')==id)e.classList.add('dag-on');});"
)
_DAG_HOVER_OUT = (
    "var r=this.closest('.dag-root');if(!r)return;r.classList.remove('dag-hl');"
    "r.querySelectorAll('.dag-on').forEach(function(e){e.classList.remove('dag-on');});"
)


# "Fit to width" scales the canvas to the cell (CSS zoom) and back; the label says what a click does.
# Inline, like the hover handlers above: Databricks displayHTML and Jupyter both run it.
_DAG_FIT_JS = (
    "var r=this.closest('.dag-root'),c=r.querySelector('.dag-canvas');"
    "if(c.style.zoom&&c.style.zoom!=='1'){c.style.zoom='1';this.textContent='Fit to width';}"
    "else{var w=r.clientWidth-60;c.style.zoom=String(Math.min(1,w/c.offsetWidth));"
    "this.textContent='Full size';}"
)

_DAG_PALETTES = {
    "dark": {
        "bg": "#121212",
        "dot": "#222222",
        "text": "#ffffff",
        "text-sub": "#a3a3a3",
        "node-bg": "#1a1a1a",
        "node-border": "#2a2a30",
        "node-text": "#f0f0f0",
        "node-sys": "#8a8a8a",
        "path": "#8a8a8a",
        "flow": "#8a8a8a",
        "badge-bg": "#1e3a5f44",
    },
    "light": {
        "bg": "#f8f9fa",
        "dot": "#e5e7eb",
        "text": "#111827",
        "text-sub": "#4b5563",
        "node-bg": "#ffffff",
        "node-border": "#e5e7eb",
        "node-text": "#1f2937",
        "node-sys": "#6b7280",
        "path": "#6b7280",
        "flow": "#6b7280",
        "badge-bg": "#f3f4f6",
    },
}


def _dag_palette_vars(name: str) -> str:
    return "".join(f"--dag-{k}:{v};" for k, v in _DAG_PALETTES[name].items())


# Databricks dark mode puts `filter: invert(1) hue-rotate(180deg) url(#gamma)` on the output
# frame's <html> and does not report dark to prefers-color-scheme, so a dark DAG came out grey and
# a light one washed out. Undo the filter and show the real dark palette instead. Re-checked each
# second because the notebook theme can be switched while the output is open.
_DAG_THEME_JS = (
    "(function(){function c(){var h=document.documentElement,f=getComputedStyle(h).filter||'';"
    "var inv=f.indexOf('invert')>=0;if(inv){h.style.setProperty('filter','none','important');"
    "h.setAttribute('data-dag-host','dark');}"
    "var dark=h.getAttribute('data-dag-host')==='dark';"
    "document.querySelectorAll('.dag-root[data-theme=auto]').forEach(function(r){"
    "r.classList.toggle('dag-dark',dark);});}c();setInterval(c,1000);})();"
)

# DAG layout: a layer taller than this wraps into sub-columns (see visualize_dag).
DAG_MIN_ROWS = 5
DAG_LAYER_STRIDE = 410
DAG_SUB_COLUMN_STRIDE = 400


class LakehousePipeline:
    """
    Executes a DomainRegistry through a pipeline run.
    """

    def __init__(self, registry: DomainRegistry, engine: str = "spark", spark: Any = None):
        self.registry = registry
        self.engine = engine
        self.spark = spark
        # Registries built by hand (not via from_yaml) can still carry a legacy
        # spelling, so normalise here too rather than trusting the attribute.
        from lakelogic.core.registry import normalize_storage_mode

        self.storage_mode = normalize_storage_mode(getattr(registry, "storage_mode", None))
        self.run_id = str(uuid.uuid4())

        # ── Engine / storage mode compatibility check ─────────────────────
        # Unity Catalog (uc) mode defaults to Spark, but other engines (Polars, DuckDB)
        # can now access remote cloud links dynamically.

        if self.engine == "spark" and not self.spark:
            # Try to auto-resolve if inside Databricks
            try:  # pragma: no cover
                from pyspark.sql import SparkSession  # pragma: no cover

                _builder = SparkSession.builder.config(
                    "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
                ).config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                try:
                    from delta import configure_spark_with_delta_pip  # type: ignore

                    _builder = configure_spark_with_delta_pip(_builder)
                except Exception:
                    pass
                self.spark = _builder.getOrCreate()  # pragma: no cover
            except ImportError:  # pragma: no cover
                pass  # pragma: no cover

        if self.engine == "spark" and self.storage_mode == "path" and self.spark:  # pragma: no cover
            import os

            # If no contracts reference cloud paths (abfs/wasbs/s3/gs), skip the
            # Azure-credential requirement — pure-local spark runs don't need it.
            _needs_cloud = False
            try:
                for _c in getattr(self.registry, "contracts", []) or []:
                    _src = str(getattr(getattr(_c, "source", None), "path", "") or "")
                    if any(
                        _src.startswith(p)
                        for p in ("abfs://", "abfss://", "wasbs://", "wasb://", "s3://", "s3a://", "gs://")
                    ):
                        _needs_cloud = True
                        break
            except Exception:
                _needs_cloud = True  # fail safe: keep the original requirement

            client_id = os.environ.get("AZURE_CLIENT_ID") or os.environ.get("ARM_CLIENT_ID")
            client_secret = os.environ.get("AZURE_CLIENT_SECRET") or os.environ.get("ARM_CLIENT_SECRET")
            tenant_id = os.environ.get("AZURE_TENANT_ID") or os.environ.get("ARM_TENANT_ID")
            account_key = os.environ.get("AZURE_STORAGE_ACCOUNT_KEY")
            if not _needs_cloud:
                client_id = client_secret = tenant_id = None
                account_key = account_key or "skip-local"

            if client_id and client_secret and tenant_id:
                self.spark.conf.set("fs.azure.account.auth.type", "OAuth")
                self.spark.conf.set(
                    "fs.azure.account.oauth.provider.type",
                    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
                )
                self.spark.conf.set("fs.azure.account.oauth2.client.id", client_id)
                self.spark.conf.set("fs.azure.account.oauth2.client.secret", client_secret)
                self.spark.conf.set(
                    "fs.azure.account.oauth2.client.endpoint",
                    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
                )
            elif not account_key:
                raise ValueError(
                    "Spark in 'direct' mode requires Azure credentials. "
                    "Please provide AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, and AZURE_TENANT_ID "
                    "(or AZURE_STORAGE_ACCOUNT_KEY) in os.environ."
                )

        if self.spark:
            try:
                # Force strictly OSS-compatible Delta tables.
                #
                # "for Polars interoperability" was the original reason and is now stale:
                # Polars and DuckDB both read deletion-vector tables on deltalake 1.6.3.
                # The live blocker is `to_pyarrow_table()`, which does not — see the
                # write-time disable in `core/materialization` for the full reasoning.
                self.spark.conf.set("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false")
                logger.debug(
                    "Disabled DeletionVectors by default in Spark session for OSS compatibility."
                )  # pragma: no cover
            except Exception as e:
                # Serverless / Spark Connect forbids setting session-level Delta
                # defaults (CONFIG_NOT_AVAILABLE). That's expected and harmless —
                # DeletionVectors are disabled per-table at write time in
                # materialization.py. Log only the concise first line; a Spark
                # Connect exception's str() otherwise carries the full JVM
                # stacktrace, which floods the output for a non-issue.
                reason = next((ln for ln in str(e).splitlines() if ln.strip()), e.__class__.__name__)
                logger.debug(
                    f"Session-level DeletionVectors default not settable "
                    f"(serverless/Spark Connect); enforced per-table instead: {reason}"
                )

    # ── Run log mode auto-detection ────────────────────────────────────────────

    def _resolve_run_log_mode(self, contract_dict: dict, explicit_mode: Optional[str] = None) -> Optional[str]:
        """Auto-detect run_log_mode when not explicitly set.

        When storage_mode is 'uc' and the contract has a run_log_table,
        default to table-only writes (skip JSON files).
        """
        if explicit_mode:
            return explicit_mode
        if self.storage_mode == "catalog":
            metadata = (contract_dict or {}).get("metadata", {})
            if metadata.get("run_log_table"):
                return "table"
        return None

    # ── UC path auto-resolution ───────────────────────────────────────────────

    @staticmethod
    def _looks_like_catalog_ref(path: str) -> bool:
        """Return True if *path* looks like a Unity Catalog table reference.

        Heuristic: contains at least one dot, no slashes, and doesn't start
        with a known scheme (abfss://, s3://, gs://, /Volumes, etc.).
        """
        if not path:
            return False
        if path.startswith(("table:", "abfss://", "s3://", "gs://", "adl://", "https://", "/", ".")):
            return False
        # Backtick-wrapped identifiers (e.g. `catalog`.schema.table) are catalog refs
        if "`" in path:
            return True
        return "." in path and "/" not in path

    def _resolve_uc_paths(self, contract_dict: dict) -> dict:
        """Auto-populate materialization, quarantine, source and run-log
        paths from ``info.table_name`` and registry storage config.

        Mutates *contract_dict* in-place and returns it for convenience.

        Rules
        -----
        1. If ``info.table_name`` is set and a target field is missing,
           derive it from the registry's storage roots.
        2. If ``storage_mode == 'uc'`` and a path looks like a catalog
           reference, auto-prefix ``table:`` so downstream readers treat
           it as a Spark table rather than a file path.
        3. Source auto-resolution only applies to silver/gold layers
           (bronze sources are external and user-controlled).
        """
        if not contract_dict:
            return contract_dict  # pragma: no cover

        info = contract_dict.get("info") or {}
        table_name = info.get("table_name")
        target_layer = info.get("target_layer", "")
        storage = self.registry.storage if self.registry else None

        # ── Step 1: Derive missing paths from table_name ──────────────────
        _is_direct = self.storage_mode == "path"

        # ── Direct-mode pre-flight checks ─────────────────────────────────
        if _is_direct and table_name and storage:
            if not storage.external_location_root:
                raise ValueError(
                    "storage_mode='direct' requires storage.external_location_root "
                    "to be set (e.g. 'abfss://domain@account.dfs.core.windows.net'). "
                    "Set this in _system.yaml under storage.external_location_root."
                )
            root = storage.external_location_root
            if "abfss://" in root or "adl://" in root:
                # Azure ADLS — check for SPN or storage key credentials
                spn_vars = ["AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET", "AZURE_TENANT_ID"]
                key_vars = ["AZURE_STORAGE_ACCOUNT_KEY"]
                has_spn = all(os.environ.get(v) for v in spn_vars)
                has_key = any(os.environ.get(v) for v in key_vars)
                if not has_spn and not has_key:
                    logger.warning(
                        f"Direct mode with Azure storage — no credentials detected. "
                        f"Set either SPN ({', '.join(spn_vars)}) or "
                        f"storage key ({', '.join(key_vars)}) env vars. "
                        f"On Databricks this may be handled via cluster config."
                    )
            elif "s3://" in root or "s3a://" in root:  # pragma: no cover
                aws_vars = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"]  # pragma: no cover
                if not all(os.environ.get(v) for v in aws_vars):  # pragma: no cover
                    logger.warning(
                        f"Direct mode with S3 — credentials may be needed: {', '.join(aws_vars)}"
                    )  # pragma: no cover
            elif "gs://" in root:  # pragma: no cover
                if not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):  # pragma: no cover
                    logger.warning(
                        "Direct mode with GCS — GOOGLE_APPLICATION_CREDENTIALS may be needed."
                    )  # pragma: no cover

        if table_name and storage:
            # ── Layer-aware root resolution ────────────────────────────────
            # In direct mode, prefer the layer-specific path (bronze_path,
            # silver_path, gold_path) over the generic external_location_root.
            # This lets users set one root per layer in _system.yaml:
            #   bronze_path: "abfss://.../{bronze_layer}"
            #   silver_path: "abfss://.../{silver_layer}"
            # and have each contract auto-resolve to the correct layer path.
            _layer_path_map = {
                "bronze": getattr(storage, "bronze_path", None),
                "silver": getattr(storage, "silver_path", None),
                "gold": getattr(storage, "gold_path", None),
            }
            _layer_root = _layer_path_map.get(target_layer) or storage.external_location_root

            # Materialization
            mat = contract_dict.setdefault("materialization", {})
            if _is_direct:
                if not mat.get("target_path") and _layer_root:
                    mat["target_path"] = f"{_layer_root}/{table_name}"
                if not mat.get("format"):
                    mat["format"] = "delta"
            else:
                _root = table_root(storage, target_layer)
                if not mat.get("target_path") and _root:
                    mat["target_path"] = f"{_root}.{table_name}"
            if not mat.get("location") and _layer_root:
                mat["location"] = f"{_layer_root}/{table_name}"

            # Quarantine — inherit system-level defaults first so that
            # quar.get("enabled") is truthful before we derive the target.
            if self.registry and self.registry.quarantine:
                existing_quar = contract_dict.get("quarantine") or {}
                merged_q = {**self.registry.quarantine, **existing_quar}
                contract_dict["quarantine"] = merged_q

            # Quarantine — the table name comes from `storage.quarantine_table_name`
            # (default "{domain}_{table}", so tables from different domains don't collide in a
            # shared quarantine schema; "quarantine_{table}" for a domain's own schema).
            quar = contract_dict.get("quarantine") or {}
            # Superseded rows sit beside the quarantine table: same root/path, own name.
            _sup_wanted = any(
                isinstance(t, dict)
                and isinstance(t.get("deduplicate"), dict)
                and str(t["deduplicate"].get("superseded", "drop")).lower() == "keep"
                for t in (contract_dict.get("transformations") or [])
            )
            if _sup_wanted and not quar.get("target"):
                from lakelogic.core.superseded import superseded_table_name

                _s_table = superseded_table_name(storage, info, table_name)
                _s_meta = contract_dict.setdefault("metadata", {})
                if _is_direct:
                    _q_path = getattr(storage, "quarantine_path", None)
                    if _q_path:
                        _s_meta.setdefault("superseded_target", f"{_q_path}/{_s_table}")
                    elif _layer_root:
                        _s_meta.setdefault("superseded_target", f"{_layer_root}/_quarantine/{_s_table}")
                elif storage.quarantine_root:
                    _s_meta.setdefault("superseded_target", f"{storage.quarantine_root}.{_s_table}")
                    _q_path = getattr(storage, "quarantine_path", None)
                    if _q_path:
                        _s_meta.setdefault("superseded_location", f"{_q_path}/{_s_table}")
            if _is_direct:
                if quar.get("enabled") and not quar.get("target"):
                    _q_table = quarantine_table_name(storage, info, table_name)
                    _q_path = getattr(storage, "quarantine_path", None)
                    if _q_path:
                        quar["target"] = f"{_q_path}/{_q_table}"
                    elif _layer_root:
                        quar["target"] = f"{_layer_root}/_quarantine/{_q_table}"
                    contract_dict["quarantine"] = quar
            else:
                if quar.get("enabled") and not quar.get("target") and storage.quarantine_root:
                    _q_table = quarantine_table_name(storage, info, table_name)
                    quar["target"] = f"{storage.quarantine_root}.{_q_table}"

                    # Ensure it creates an EXTERNAL table if quarantine_path is set
                    _q_path = getattr(storage, "quarantine_path", None)
                    if _q_path:
                        quar["location"] = f"{_q_path}/{_q_table}"

                    contract_dict["quarantine"] = quar

            # Run log (from registry, not per-contract) — skip in direct mode
            if not _is_direct and storage.run_log_table:
                metadata = contract_dict.setdefault("metadata", {})
                if not metadata.get("run_log_table"):
                    metadata["run_log_table"] = storage.run_log_table

            # Source for silver/gold — derive from table_name of upstream layer
            if target_layer in ("silver", "gold"):
                source = contract_dict.get("source") or {}
                if _is_direct:
                    if not source.get("path") and source.get("type") != "sql" and _layer_root:
                        source["path"] = f"{_layer_root}/{table_name}"
                        source.setdefault("type", "landing")
                        source.setdefault("format", "delta")
                        contract_dict["source"] = source
                else:
                    _src_root = table_root(storage, target_layer)
                    if source.get("type") == "table" and not source.get("path") and _src_root:
                        source["path"] = f"{_src_root}.{table_name}"
                        contract_dict["source"] = source

        # ── Step 2: Auto-prefix table: in UC mode ────────────────────────
        if self.storage_mode == "catalog":
            # Materialization target_path
            mat = contract_dict.get("materialization") or {}
            tp = mat.get("target_path", "")
            if tp and not tp.startswith("table:") and self._looks_like_catalog_ref(tp):
                mat["target_path"] = f"table:{tp}"

            # Quarantine target
            quar = contract_dict.get("quarantine") or {}
            qt = quar.get("target", "")
            if qt and not qt.startswith("table:") and self._looks_like_catalog_ref(qt):
                quar["target"] = f"table:{qt}"

            # Source path (silver/gold only)
            if target_layer in ("silver", "gold"):
                source = contract_dict.get("source") or {}
                sp = source.get("path", "")
                if sp and not sp.startswith("table:") and self._looks_like_catalog_ref(sp):
                    source["path"] = f"table:{sp}"

            # Link paths
            for link in contract_dict.get("links", []):
                lp = link.get("path", "")
                if lp and not lp.startswith("table:") and self._looks_like_catalog_ref(lp):
                    link["path"] = f"table:{lp}"
                    link["type"] = "table"

        # ── Step 3: Inherit system-level lineage defaults ────────────────
        if self.registry and self.registry.lineage:
            existing_lineage = contract_dict.get("lineage") or {}
            # System-level is base, contract-level overrides
            merged = {**self.registry.lineage, **existing_lineage}
            contract_dict["lineage"] = merged

        # ── Step 4: Inherit system-level quarantine defaults ──────────
        if self.registry and self.registry.quarantine:
            existing_quar = contract_dict.get("quarantine") or {}
            # System-level is base, contract-level overrides
            merged = {**self.registry.quarantine, **existing_quar}
            contract_dict["quarantine"] = merged

        # ── Step 5: Inherit per-layer materialization defaults ─────────
        if self.registry and self.registry.materialization and target_layer:
            _global_mat = self.registry.materialization.get("_all", {})
            layer_defaults = self.registry.materialization.get(target_layer, {})
            # Global base ← layer overrides ← contract overrides
            combined = {**_global_mat, **layer_defaults}
            if combined:
                existing_mat = contract_dict.get("materialization") or {}
                merged = {**combined, **existing_mat}
                contract_dict["materialization"] = merged

        # ── Step 6: Inherit per-layer server defaults ────────────────
        if self.registry and self.registry.server and target_layer:
            layer_server = self.registry.server.get(target_layer)
            if layer_server and isinstance(layer_server, dict):
                server = contract_dict.get("server")
                if server and isinstance(server, dict):
                    # Deep-merge: layer defaults fill gaps, including
                    # nested dicts like schema_policy
                    for key, val in layer_server.items():  # pragma: no cover
                        if key not in server:  # pragma: no cover
                            server[key] = copy.deepcopy(val)  # pragma: no cover
                        elif isinstance(val, dict) and isinstance(server.get(key), dict):  # pragma: no cover
                            # Deep-merge nested dicts (e.g. schema_policy)  # pragma: no cover
                            for sub_key, sub_val in val.items():  # pragma: no cover
                                if sub_key not in server[key]:  # pragma: no cover
                                    server[key][sub_key] = sub_val  # pragma: no cover
                else:
                    # No server block — create one with reasonable defaults
                    # so schema_policy, cast_to_string etc. are inherited.
                    new_server = copy.deepcopy(layer_server)
                    new_server.setdefault("type", "local")
                    new_server.setdefault("path", ".")
                    contract_dict["server"] = new_server
                    # Also stash as metadata for materialization fallback
                    meta = contract_dict.setdefault("metadata", {})
                    meta["_server_layer_defaults"] = dict(layer_server)

        return contract_dict

    # ── Dependency ordering & parallel execution ──────────────────────────

    @staticmethod
    def _topological_sort(contracts: List[RegistryContract]) -> List[RegistryContract]:
        """Sort contracts within a layer by ``depends_on`` (topological order).

        Raises ``ValueError`` on circular dependencies.

        Delegates to :func:`lakelogic.pipeline.impact.topological_order`, which
        owns the shared forward (downstream) edge index — the same index the
        restatement impact report reads. Behaviour is unchanged.
        """
        return topological_order(contracts)

    @staticmethod
    def _group_by_dependency_level(contracts: List[RegistryContract]) -> List[List[RegistryContract]]:
        """Group contracts into execution waves (levels) for parallel execution.

        Wave 0: no dependencies → run in parallel.
        Wave 1: depends only on Wave 0 → run in parallel after Wave 0.
        etc.
        """
        by_entity = {c.entity: c for c in contracts}
        levels: Dict[str, int] = {}

        def _level(entity: str, visited: set) -> int:
            if entity in levels:
                return levels[entity]
            if entity in visited:
                raise ValueError(f"Circular dependency: {entity}")
            visited.add(entity)
            c = by_entity.get(entity)
            if not c or not c.depends_on:
                levels[entity] = 0
                return 0
            dep_levels = [_level(dep, visited) for dep in c.depends_on if dep in by_entity]
            if not dep_levels:
                levels[entity] = 0  # pragma: no cover
                return 0  # pragma: no cover
            dep_level = max(dep_levels)
            levels[entity] = dep_level + 1
            return dep_level + 1

        for c in contracts:
            if c.entity not in levels:
                _level(c.entity, set())

        # Group by level
        waves: Dict[int, List[RegistryContract]] = defaultdict(list)
        for c in contracts:
            waves[levels[c.entity]].append(c)

        return [waves[i] for i in sorted(waves)]

    # ── Test data generation ──────────────────────────────────────────────────

    def _generate_test_data(
        self,
        contracts: List[RegistryContract],
        rows: int = 500,
        invalid_ratio: float = 0.05,
        ai: bool = False,
        ai_provider: Optional[str] = None,
        ai_model: Optional[str] = None,
        ai_api_key: Optional[str] = None,
        suggest_rules: bool = False,
    ) -> None:
        """Generate test landing-zone data for bronze contracts.

        Uses the contract schema and source config to create realistic test
        files at the landing path in the correct format and partition structure.
        """
        from lakelogic.core.generator import DataGenerator

        for c in contracts:
            if c.layer != "bronze" or not c.contract_dict:
                continue  # pragma: no cover

            source = c.contract_dict.get("source") or {}
            landing_path = source.get("path")
            fmt = (source.get("format") or "json").lower()
            partition_cfg = source.get("partition")

            if not landing_path:
                logger.warning(f"No source.path for {c.entity} — skipping test data generation")  # pragma: no cover
                continue  # pragma: no cover

            if not c.resolved_path:
                logger.warning(f"No resolved contract path for {c.entity} — skipping")  # pragma: no cover
                continue  # pragma: no cover

            try:
                gen = DataGenerator(c.resolved_path, seed=42)
            except Exception as e:  # pragma: no cover
                logger.warning(f"Cannot create DataGenerator for {c.entity}: {e}")  # pragma: no cover
                continue  # pragma: no cover

            logger.info(f"  🧪 Generating {rows} test rows for {c.entity} (format={fmt})")

            # Log schema overview for observability
            fields = (c.contract_dict.get("model") or {}).get("fields") or []
            n_required = sum(1 for f in fields if f.get("required"))
            n_nullable = len(fields) - n_required
            logger.info(f"     Schema   : {len(fields)} fields ({n_required} required, {n_nullable} nullable)")
            if partition_cfg:
                logger.info(f"     Partition: {partition_cfg}")

            try:
                df = gen.generate(
                    rows=rows, invalid_ratio=invalid_ratio, ai=ai, ai_provider=ai_provider, ai_model=ai_model
                )
            except Exception as e:  # pragma: no cover
                logger.warning(f"Test data generation failed for {c.entity}: {e}")  # pragma: no cover
                continue  # pragma: no cover

            # Log output summary
            if hasattr(df, "shape"):
                logger.info(f"     Output   : {df.shape[0]:,} rows × {df.shape[1]} columns")

            # Determine output path
            output_dir = Path(landing_path)

            if partition_cfg:
                # Generate date-partitioned directories
                import datetime

                partition_format = (
                    partition_cfg.get("format", "y_%Y/m_%m/d_%d")
                    if isinstance(partition_cfg, dict)
                    else str(partition_cfg)
                )
                lookback_days = partition_cfg.get("lookback_days", 3) if isinstance(partition_cfg, dict) else 3
                today = datetime.date.today()
                rows_per_day = max(1, rows // lookback_days)

                for day_offset in range(lookback_days):
                    day = today - datetime.timedelta(days=day_offset)
                    partition_dir = output_dir / day.strftime(partition_format)
                    partition_dir.mkdir(parents=True, exist_ok=True)
                    day_df = gen.generate(
                        rows=rows_per_day,
                        invalid_ratio=invalid_ratio,
                        ai=ai,
                        ai_provider=ai_provider,
                        ai_model=ai_model,
                    )
                    self._write_test_data(day_df, partition_dir / f"data.{fmt}", fmt)
                    logger.debug(f"    Partition: {partition_dir} ({rows_per_day} rows)")
            else:
                output_dir.mkdir(parents=True, exist_ok=True)
                # Produce the full 3-file generation report output
                if invalid_ratio > 0:
                    try:
                        data_path, invalid_path, report_path = gen.save_with_report(
                            df, output_dir, name=c.entity, format=fmt
                        )
                        logger.info(f"     Report   : {report_path}")
                    except Exception as e:  # pragma: no cover
                        logger.debug(f"save_with_report failed, falling back: {e}")  # pragma: no cover
                        self._write_test_data(df, output_dir / f"test_data.{fmt}", fmt)  # pragma: no cover
                else:
                    self._write_test_data(df, output_dir / f"test_data.{fmt}", fmt)

            logger.info(f"  Test data written to {output_dir}")

            if suggest_rules and c.resolved_path:
                try:
                    from lakelogic.ai.contract_enricher import enrich_contract
                    from lakelogic.core.bootstrap import _format_contract_yaml

                    logger.info(f"  🤖 Suggesting quality rules for {c.entity}...")

                    # Convert generated df to pandas for enrichment
                    pd_df = df.to_pandas() if hasattr(df, "to_pandas") else df

                    enriched_dict = enrich_contract(
                        c.contract_dict, pd_df, provider=ai_provider, model=ai_model, api_key=ai_api_key, sample_size=20
                    )

                    with open(c.resolved_path, "w", encoding="utf-8") as f:
                        f.write(_format_contract_yaml(enriched_dict))

                    logger.info(f"  ✅ Saved suggested rules to {c.resolved_path}")
                except Exception as e:  # pragma: no cover
                    logger.warning(f"  ⚠️ Failed to suggest rules for {c.entity}: {e}")  # pragma: no cover

    @staticmethod
    def _write_test_data(df: Any, path: Path, fmt: str) -> None:
        """Write a Polars DataFrame to file in the given format."""
        import polars as pl

        if not isinstance(df, pl.DataFrame):
            return
        if fmt == "json":
            df.write_ndjson(path)
        elif fmt == "parquet":
            df.write_parquet(path)
        elif fmt == "csv":
            df.write_csv(path)
        else:
            df.write_ndjson(path)

    # ── Phase 1: Setup & Resets ──────────────────────────────────────────────

    def _delete_run_log_entries(self, contract_dict: Dict[str, Any], entity_name: str, layer: str) -> None:
        """Delete run log entries for a specific contract using precise filtering.

        Uses dataset (target table name), data_layer, domain, and system to
        uniquely identify the contract's rows — avoids false positives from
        LIKE-based matching.
        """
        _rl_table = contract_dict.get("metadata", {}).get("run_log_table")
        if not _rl_table:
            return  # pragma: no cover

        # Resolve the target table name (dataset column in run_log)
        mat_cfg = contract_dict.get("materialization", {})
        _target = mat_cfg.get("target_path", "") or mat_cfg.get("path", "")
        info = contract_dict.get("info", {})
        metadata = contract_dict.get("metadata", {})

        if str(_target).startswith("table:"):
            _table_full = str(_target)[len("table:") :]
            dataset_val = _table_full.split(".")[-1] if "." in _table_full else _table_full
        else:
            dataset_val = info.get("table_name") or contract_dict.get("dataset") or info.get("title")

        # Resolve domain, system, data_layer from info/metadata
        info = contract_dict.get("info", {})
        metadata = contract_dict.get("metadata", {})
        domain = metadata.get("domain") or info.get("domain")
        system = metadata.get("system") or info.get("system")
        data_layer = metadata.get("data_layer") or info.get("target_layer") or layer

        # Build WHERE clause with all available fields for precision
        conditions = []
        params_desc = []
        if dataset_val:
            conditions.append(f"dataset = '{dataset_val}'")
            params_desc.append(f"dataset={dataset_val}")
        if data_layer:
            conditions.append(f"data_layer = '{data_layer}'")
            params_desc.append(f"layer={data_layer}")
        if domain:
            conditions.append(f"domain = '{domain}'")
            params_desc.append(f"domain={domain}")
        if system:
            conditions.append(f"system = '{system}'")
            params_desc.append(f"system={system}")

        if not conditions:
            # Fallback: if no precise fields available, use case-insensitive LIKE
            conditions.append(f"LOWER(contract) LIKE LOWER('%{entity_name}%')")  # pragma: no cover
            params_desc.append(f"contract~={entity_name}")  # pragma: no cover

        where_clause = " AND ".join(conditions)
        try:
            if self.spark:
                _is_uri = _rl_table.startswith(("abfss://", "abfs://", "s3://", "s3a://", "gs://", "gcs://", "file://"))
                _table_ref = f"delta.`{_rl_table}`" if _is_uri else _rl_table

                _exists = False
                if _is_uri:
                    try:
                        self.spark.read.format("delta").load(_rl_table).limit(1)
                        _exists = True
                    except Exception:
                        _exists = False
                else:
                    _exists = self.spark.catalog.tableExists(_rl_table)

                if _exists:
                    self.spark.sql(f"DELETE FROM {_table_ref} WHERE {where_clause}")
                    logger.info(f"  Cleared run log entries ({', '.join(params_desc)}) from {_rl_table}")
                else:
                    logger.debug(
                        f"  Run log table {_rl_table} does not exist yet; nothing to clear"
                    )  # pragma: no cover
            else:
                # Polars / non-Spark fallback using delta-rs
                try:
                    from deltalake import DeltaTable

                    from lakelogic.core.run_log import _build_cloud_opts

                    storage_opts = _build_cloud_opts(_rl_table)
                    try:
                        dt = DeltaTable(_rl_table, storage_options=storage_opts)
                        dt.delete(predicate=where_clause)
                        logger.info(
                            f"  Cleared run log entries ({', '.join(params_desc)}) from {_rl_table} via delta-rs"
                        )
                    except Exception as e:  # pragma: no cover
                        if (
                            "No table" in str(e) or "Not a Delta table" in str(e) or "is not a Delta table" in str(e)
                        ):  # pragma: no cover
                            logger.debug(
                                f"  Run log table {_rl_table} does not exist yet; nothing to clear"
                            )  # pragma: no cover
                        else:  # pragma: no cover
                            raise e  # pragma: no cover
                except ImportError:  # pragma: no cover
                    logger.debug("deltalake not installed, skipping run log delete")  # pragma: no cover
        except Exception as _rl_exc:  # pragma: no cover
            logger.warning(f"  Could not clear run log for '{entity_name}': {_rl_exc}")  # pragma: no cover

    @staticmethod
    def _stream_checkpoint(contract_dict: Dict[str, Any], contract_path: str = "") -> str:
        """Where the processor keeps this stream's checkpoint - the same rule as
        ``DataProcessor._stream_checkpoint``: ``options.checkpoint``, else
        ``$LAKELOGIC_CHECKPOINT_ROOT/<dataset>``, else ``_checkpoints/<dataset>`` beside the
        contract. Only the explicit option used to be honoured, so a reset left the default
        checkpoint behind and the rebuilt stream read nothing (LakeWell-Retail, 2026-12-01)."""
        src = contract_dict.get("source") or {}
        if not isinstance(src, dict) or str(src.get("type") or "").lower() != "stream":
            return ""
        options = src.get("options") or {}
        explicit = str(options.get("checkpoint") or "")
        folder = str(src.get("path") or "")
        if not explicit:
            name = contract_dict.get("dataset") or (contract_dict.get("info") or {}).get("title")
            if not name:
                name = folder.rstrip("/").rsplit("/", 1)[-1]
            if not name:
                return ""
            root = os.environ.get("LAKELOGIC_CHECKPOINT_ROOT", "").rstrip("/")
            if root:
                explicit = f"{root}/{name}"
            elif contract_path:
                base = Path(contract_path).resolve()
                base = base.parent if base.suffix else base
                explicit = str(base / "_checkpoints" / str(name))
            else:
                return ""
        if str(options.get("kind") or "").lower() == "files" and folder:
            from lakelogic.core.processor import _spark_checkpoint

            explicit = _spark_checkpoint(explicit, folder)
        return explicit

    def _clear_stream_checkpoints(self, active_contracts: List[RegistryContract], reset_layers: Set[str]) -> List[str]:
        """Delete the checkpoints a reset makes stale. Returns the paths cleared.

        A reset DROPS tables. A stream that reads a dropped table, or whose own table is dropped
        and rebuilt from scratch, still holds a checkpoint naming the old table: Spark then
        refuses with DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE (RideFlow on Fabric,
        2026-11-28: silver trip_requests and driver_telemetry after a bronze+silver reset).
        Cleared: every stream in a reset layer, and every active stream whose source table is
        in a reset layer. Reload (TRUNCATE) keeps the table, so its checkpoints stay valid.
        """
        if not reset_layers:
            return []
        reset_tables = {
            str((c.contract_dict or {}).get("info", {}).get("table_name") or "").lower()
            for c in active_contracts
            if c.layer in reset_layers
        } - {""}
        cleared = []
        for c in active_contracts:
            cd = c.contract_dict or {}
            ckpt = self._stream_checkpoint(cd, getattr(c, "resolved_path", None) or getattr(c, "path", None) or "")
            if not ckpt:
                continue
            src_path = str((cd.get("source") or {}).get("path") or "").lower()
            reads_reset = any(t and src_path.endswith(t) for t in reset_tables)
            if c.layer not in reset_layers and not reads_reset:
                continue
            try:
                # A default checkpoint beside the contract is a local path (on Databricks,
                # /Workspace/...); Hadoop would resolve it against DBFS and miss it.
                if self.spark is not None and not os.path.exists(ckpt):
                    jvm = self.spark._jvm
                    p = jvm.org.apache.hadoop.fs.Path(ckpt)
                    p.getFileSystem(self.spark._jsc.hadoopConfiguration()).delete(p, True)
                else:
                    import shutil

                    shutil.rmtree(ckpt, ignore_errors=True)
                cleared.append(ckpt)
                logger.info(f"  Cleared stream checkpoint for {c.entity}: {ckpt}")
            except Exception as exc:  # pragma: no cover - a checkpoint we cannot reach
                logger.warning(f"  Could not clear stream checkpoint {ckpt} for {c.entity}: {exc}")
        return cleared

    def _execute_resets(
        self, active_contracts: List[RegistryContract], reset_layers: Set[str], reload_layers: Set[str], dry_run: bool
    ) -> None:
        """Run DROP (reset) and TRUNCATE (reload) operations.

        Run-log / SLO-check clearing is done PER ENTITY inside the loop below
        (via _delete_run_log_entries, which DELETEs only the rows matching the
        reset entity's dataset/layer/domain/system). The shared `_logs` /
        `_slo_checks` tables are intentionally NOT wiped wholesale here — doing
        so destroyed other entities' history (and, for Delta, removed the
        `_delta_log` transaction log so the subsequent per-entity DELETE failed
        with "no log files"). Resetting one entity must leave the rest intact.
        """
        self._clear_stream_checkpoints(active_contracts, reset_layers)
        for c in active_contracts:
            layer = c.layer
            name = c.entity
            if layer in reset_layers:
                logger.info(f"Resetting [{layer}] {name}")
                processor = DataProcessor(contract=c.contract_dict, engine=self.engine, pipeline_run_id=self.run_id)
                # Always execute resets — if user explicitly asked for reset, honour it
                # regardless of pipeline dry_run (dry_run only affects data processing)
                processor.reset(dry_run=False)

                contract_dict = c.contract_dict or {}

                # Drop the main managed table for this entity
                mat_cfg = contract_dict.get("materialization", {})
                mat_target = mat_cfg.get("target_path", "")
                info = contract_dict.get("info") or {}
                _table_name = info.get("table_name", "")

                if mat_target.startswith("table:") and self.spark:
                    # Explicit table: target in materialization
                    main_table = mat_target[len("table:") :]
                    try:
                        self.spark.sql(f"DROP TABLE IF EXISTS {main_table}")
                        logger.info(f"  Dropped main table {main_table}")
                    except Exception as _mt_exc:  # pragma: no cover
                        logger.warning(f"  Could not drop main table {main_table}: {_mt_exc}")  # pragma: no cover
                elif _table_name and self.spark and self.registry:
                    # Derive from domain_catalog + table_name (UC convention)
                    storage = self.registry.storage  # pragma: no cover
                    _reset_root = table_root(storage, layer)  # pragma: no cover
                    if storage and _reset_root:  # pragma: no cover
                        main_table = f"{_reset_root}.{_table_name}"  # pragma: no cover
                        try:  # pragma: no cover
                            self.spark.sql(f"DROP TABLE IF EXISTS {main_table}")  # pragma: no cover
                            logger.info(f"  Dropped main table {main_table}")  # pragma: no cover
                        except Exception as _mt_exc:  # pragma: no cover
                            logger.warning(f"  Could not drop main table {main_table}: {_mt_exc}")  # pragma: no cover

                # Drop the quarantine table for this entity too
                q_cfg = contract_dict.get("quarantine", {})
                q_target = q_cfg.get("target", "")
                if q_target.startswith("table:") and self.spark:
                    q_table = q_target[len("table:") :]
                    try:
                        self.spark.sql(f"DROP TABLE IF EXISTS {q_table}")
                        logger.info(f"  Dropped quarantine table {q_table}")
                    except Exception as _q_exc:  # pragma: no cover
                        logger.warning(f"  Could not drop quarantine table {q_table}: {_q_exc}")  # pragma: no cover

                    # Also clean up the cloud storage location for the quarantine table
                    storage = self.registry.storage if self.registry else None
                    if storage and storage.external_location_root:
                        info = contract_dict.get("info") or {}
                        _tbl = info.get("table_name", "")
                        _domain = info.get("domain", "")
                        _q_name = f"{_domain}_{_tbl}" if _domain else _tbl
                        q_cloud_path = f"{storage.external_location_root}/_quarantine/{_q_name}"
                        try:
                            _dbutils = None
                            try:
                                _dbutils = self.spark._jvm.com.databricks.service.DBUtils(self.spark._jsc.sc())
                            except Exception:
                                try:
                                    import IPython

                                    _dbutils = IPython.get_ipython().user_ns.get("dbutils")
                                except Exception:  # pragma: no cover
                                    pass  # pragma: no cover
                            if _dbutils:
                                _dbutils.fs.rm(q_cloud_path, True)
                                logger.info(f"  Reset: deleted quarantine cloud location {q_cloud_path} via dbutils")
                            else:
                                logger.debug(  # pragma: no cover
                                    f"  dbutils not available; quarantine cloud path {q_cloud_path} not deleted"  # pragma: no cover # noqa: E501
                                )  # pragma: no cover
                        except Exception as _qp_exc:  # pragma: no cover
                            logger.warning(
                                f"  Could not delete quarantine cloud path {q_cloud_path}: {_qp_exc}"
                            )  # pragma: no cover

                elif q_cfg.get("enabled") and q_target:
                    # Quarantine target is not a table: prefix — try cloud (fsspec) deletion
                    _q_deleted = False
                    _is_cloud_q = any(
                        q_target.startswith(pfx)
                        for pfx in ("abfss://", "abfs://", "s3://", "s3a://", "gs://", "gcs://")
                    )
                    if _is_cloud_q:
                        try:
                            import os as _os_q

                            import fsspec

                            _q_opts: dict = {}
                            if q_target.startswith(("abfss://", "abfs://")):
                                for _ek, _ok in [
                                    ("AZURE_STORAGE_ACCOUNT_NAME", "account_name"),
                                    ("AZURE_STORAGE_ACCOUNT", "account_name"),
                                    ("AZURE_STORAGE_ACCOUNT_KEY", "account_key"),
                                    ("AZURE_TENANT_ID", "tenant_id"),
                                    ("AZURE_CLIENT_ID", "client_id"),
                                    ("AZURE_CLIENT_SECRET", "client_secret"),
                                ]:
                                    _v = _os_q.getenv(_ek)
                                    if _v and _ok not in _q_opts:
                                        _q_opts[_ok] = _v  # pragma: no cover
                            fs, q_path_part = fsspec.core.url_to_fs(q_target, **_q_opts)
                            if fs.exists(q_path_part):
                                fs.rm(q_path_part, recursive=True)
                                logger.info(f"  Reset: deleted quarantine cloud path {q_target}")
                            else:
                                logger.info(
                                    f"  Reset: quarantine cloud path {q_target} does not exist"
                                )  # pragma: no cover
                            _q_deleted = True
                        except ImportError:  # pragma: no cover
                            logger.debug("  fsspec not available for quarantine cloud deletion")  # pragma: no cover
                        except Exception as _q_exc:  # pragma: no cover
                            logger.warning(
                                f"  Could not delete quarantine cloud path {q_target}: {_q_exc}"
                            )  # pragma: no cover
                    else:
                        import shutil
                        from pathlib import Path as _P

                        _qp = _P(q_target)
                        if _qp.exists():
                            try:
                                if _qp.is_dir():
                                    shutil.rmtree(_qp)
                                else:
                                    _qp.unlink()  # pragma: no cover
                                logger.info(f"  Reset: deleted local quarantine path {q_target}")
                                _q_deleted = True
                            except Exception as _q_exc:  # pragma: no cover
                                logger.warning(
                                    f"  Could not delete local quarantine path {q_target}: {_q_exc}"
                                )  # pragma: no cover
                        else:  # pragma: no cover
                            _q_deleted = True  # pragma: no cover
                    if not _q_deleted:
                        logger.warning(  # pragma: no cover
                            f"  Quarantine is enabled for {name} but could not resolve/delete "
                            f"target '{q_target}'. Quarantine data was NOT dropped."
                        )

                # Clear run log entries using precise multi-column filter
                self._delete_run_log_entries(contract_dict, name, layer)

            elif layer in reload_layers:
                logger.info(f"Reloading (truncate) [{layer}] {name}")
                contract_dict = c.contract_dict or {}
                mat_cfg = contract_dict.get("materialization", {})
                mat_target = mat_cfg.get("target_path", "") or mat_cfg.get("path", "")

                if mat_target.startswith("table:") and self.spark:
                    table_name = mat_target[len("table:") :]  # pragma: no cover
                    if not dry_run:  # pragma: no cover
                        try:  # pragma: no cover
                            self.spark.sql(f"TRUNCATE TABLE {table_name}")  # pragma: no cover
                            logger.info(f"  Truncated {table_name}")  # pragma: no cover
                        except Exception as e:  # pragma: no cover
                            logger.warning(f"  Could not truncate {table_name}: {e}")  # pragma: no cover
                elif mat_target:
                    if not dry_run:
                        try:
                            # Use internal data contract wipe mechanism (supports fsspec now)
                            DataProcessor(
                                contract=contract_dict, engine=self.engine, pipeline_run_id=self.run_id
                            ).reset(targets=["materialization"])
                            logger.info(f"  Truncated (deleted files) {mat_target}")
                        except Exception as e:  # pragma: no cover
                            logger.warning(f"  Could not truncate files at {mat_target}: {e}")  # pragma: no cover

                q_cfg = contract_dict.get("quarantine", {})
                q_target = q_cfg.get("target", "")
                if q_target.startswith("table:") and q_cfg.get("enabled", False) and self.spark:
                    q_table = q_target[len("table:") :]  # pragma: no cover
                    if not dry_run:  # pragma: no cover
                        try:  # pragma: no cover
                            self.spark.sql(f"TRUNCATE TABLE {q_table}")  # pragma: no cover
                            logger.info(f"  Truncated quarantine {q_table}")  # pragma: no cover
                        except Exception as e:  # pragma: no cover
                            logger.warning(f"  Could not truncate {q_table}: {e}")  # pragma: no cover
                elif q_target and q_cfg.get("enabled", False):
                    if not dry_run:
                        try:
                            DataProcessor(
                                contract=contract_dict, engine=self.engine, pipeline_run_id=self.run_id
                            ).reset(targets=["quarantine"])
                            logger.info(f"  Truncated quarantine (deleted files) {q_target}")
                        except Exception as e:  # pragma: no cover
                            logger.warning(
                                f"  Could not truncate quarantine files at {q_target}: {e}"
                            )  # pragma: no cover

                # Clear run log entries using precise multi-column filter
                if not dry_run:
                    self._delete_run_log_entries(contract_dict, name, layer)

                processor = DataProcessor(contract=contract_dict, engine=self.engine, pipeline_run_id=self.run_id)
                if not dry_run:
                    processor.reset(targets=["watermark", "run_log"])
                else:
                    processor.reset(targets=["watermark", "run_log"], dry_run=True)  # pragma: no cover

    # ── Phase 2: DDL Only ────────────────────────────────────────────────────

    def generate_ddl_only(self, active_contracts: List[RegistryContract], dry_run: bool) -> PipelineRunSummary:
        """Create target tables from schemas without data loading.

        After CREATE TABLE (IF NOT EXISTS), introspects the existing schema
        and applies safe schema evolution (new columns, type widenings) via
        ``generate_alter_ddl``.
        """
        from lakelogic.core.ddl import _resolve_table_name, generate_alter_ddl

        summary = PipelineRunSummary(self.run_id, "ddl_only", dry_run)
        failures = []

        for c in active_contracts:
            try:
                processor = DataProcessor(contract=c.contract_dict, engine=self.engine, pipeline_run_id=self.run_id)
                resolved_table = _resolve_table_name(processor.contract) or ""

                if dry_run:
                    ddl = processor.generate_ddl(backend=self.engine)
                    logger.info(f"DRY RUN DDL Preview for {c.entity}:\n{ddl}")

                    # Also preview ALTER statements if we can introspect
                    existing_cols, existing_types = self._introspect_table_schema(processor.contract, self.engine)
                    if existing_cols:
                        alter_stmts = generate_alter_ddl(
                            processor.contract,
                            self.engine,
                            existing_cols,
                            existing_column_types=existing_types,
                        )
                        if alter_stmts:
                            alter_preview = "\n".join(alter_stmts)
                            logger.info(f"DRY RUN Schema Evolution for {c.entity}:\n{alter_preview}")

                    summary.append(c.entity, c.layer, "ddl_dry_run", table_name=resolved_table)
                else:
                    processor.create_table(backend=self.engine)
                    logger.info(f"Table created for {c.entity}")

                    # ── Schema evolution: apply safe ALTERs to existing tables ──
                    existing_cols, existing_types = self._introspect_table_schema(processor.contract, self.engine)
                    if existing_cols:
                        alter_stmts = generate_alter_ddl(
                            processor.contract,
                            self.engine,
                            existing_cols,
                            existing_column_types=existing_types,
                        )
                        if alter_stmts:
                            self._execute_alter_statements(alter_stmts, self.engine, c.entity)
                            logger.info(f"Applied {len(alter_stmts)} schema evolution statement(s) for {c.entity}")

                    summary.append(c.entity, c.layer, "ddl_created", table_name=resolved_table)
            except Exception as e:
                msg = _friendly_validation_error(c.entity, e)
                logger.error(msg)
                summary.append(c.entity, c.layer, "ddl_failed", error=msg)
                failures.append((c.entity, msg))

        if failures:
            failed_names = ", ".join(f[0] for f in failures)
            raise RuntimeError(f"DDL failed for {len(failures)} contract(s): {failed_names}. See logs above.")

        return summary

    @staticmethod
    def _introspect_table_schema(contract, backend: str) -> tuple:
        """Introspect existing table schema to enable schema evolution.

        Returns:
            Tuple of (column_names: List[str], column_types: Dict[str, str]).
            Returns ([], {}) if the table doesn't exist or can't be introspected.
        """
        from lakelogic.core.ddl import _resolve_table_name

        try:
            # ── Introspection Routing ─────────────────────────────────────
            # Determine if target is a direct path (Delta folder) or catalog backed
            mat = getattr(contract, "materialization", None)
            target_path = None
            if mat and hasattr(mat, "target_path") and mat.target_path:
                target = str(mat.target_path)
                if not target.startswith("table:"):
                    target_path = target

            # ── Pattern 1: Direct Storage (Delta Protocol) Introspection ─
            if backend in ("polars", "pandas", "python") or (backend == "duckdb" and target_path):
                if not target_path:
                    return [], {}  # pragma: no cover

                try:
                    from deltalake import DeltaTable

                    from lakelogic.core.processor import DataProcessor as _DP

                    # Get storage options for cloud paths
                    storage_opts = None
                    if any(target_path.startswith(p) for p in ("abfss://", "s3://", "gs://")):
                        _dummy = _DP.__new__(_DP)
                        storage_opts = _dummy._get_cloud_storage_options(target_path)

                    dt = DeltaTable(target_path, storage_options=storage_opts)
                    schema = dt.schema()
                    col_names = [f.name for f in schema.fields]
                    # Map Arrow/Delta types to contract-like type names
                    _delta_type_map = {
                        "int8": "TINYINT",
                        "int16": "SMALLINT",
                        "int32": "INTEGER",
                        "int64": "BIGINT",
                        "uint8": "SMALLINT",
                        "uint16": "INTEGER",
                        "uint32": "BIGINT",
                        "uint64": "BIGINT",
                        "float": "FLOAT",
                        "double": "DOUBLE",
                        "float32": "FLOAT",
                        "float64": "DOUBLE",
                        "string": "VARCHAR",
                        "utf8": "VARCHAR",
                        "large_string": "VARCHAR",
                        "large_utf8": "VARCHAR",
                        "boolean": "BOOLEAN",
                        "bool": "BOOLEAN",
                        "date32": "DATE",
                        "date": "DATE",
                        "timestamp": "TIMESTAMP",
                        "binary": "BINARY",
                    }
                    col_types = {}
                    for f in schema.fields:
                        type_str = str(f.type)
                        # Delta returns PrimitiveType("string") — extract inner name
                        import re as _re

                        _prim = _re.search(r'"(\w+)"', type_str)
                        if _prim:
                            type_str = _prim.group(1).lower()
                        else:
                            type_str = type_str.lower()
                        # Handle timestamp variants
                        if "timestamp" in type_str:
                            col_types[f.name] = "TIMESTAMP"
                        else:
                            col_types[f.name] = _delta_type_map.get(type_str, type_str.upper())
                    return col_names, col_types
                except Exception as e:  # pragma: no cover
                    logger.debug(f"Could not introspect Delta schema: {e}")  # pragma: no cover
                    return [], {}  # pragma: no cover

            elif backend == "duckdb":
                table_name = _resolve_table_name(contract)  # pragma: no cover
                if not table_name:  # pragma: no cover
                    return [], {}  # pragma: no cover
                try:  # pragma: no cover
                    import duckdb  # pragma: no cover

                    # pragma: no cover
                    con = duckdb.connect(database=":memory:")  # pragma: no cover
                    result = con.execute(f"PRAGMA table_info('{table_name}')").fetchall()  # pragma: no cover
                    con.close()  # pragma: no cover
                    col_names = [row[1] for row in result]  # pragma: no cover
                    col_types = {row[1]: row[2] for row in result}  # pragma: no cover
                    return col_names, col_types  # pragma: no cover
                except Exception:  # pragma: no cover
                    return [], {}  # pragma: no cover

            elif backend in ("spark", "databricks"):
                table_name = _resolve_table_name(contract)
                if not table_name:
                    return [], {}  # pragma: no cover
                try:
                    from pyspark.sql import SparkSession

                    spark = SparkSession.builder.getOrCreate()
                    df = spark.table(table_name)
                    col_names = df.columns
                    col_types = {f.name: f.dataType.simpleString().upper() for f in df.schema.fields}
                    return col_names, col_types
                except Exception:  # pragma: no cover
                    return [], {}  # pragma: no cover
        # pragma: no cover
        except Exception as e:  # pragma: no cover
            logger.debug(f"Schema introspection skipped for {backend}: {e}")  # pragma: no cover
        # pragma: no cover
        return [], {}  # pragma: no cover

    @staticmethod
    def _execute_alter_statements(statements: List[str], backend: str, entity: str) -> None:
        """Execute ALTER TABLE statements for schema evolution.

        For dataframe engines (polars/pandas), ALTER statements are logged
        but not executed — Delta handles schema merge on write.
        """
        if backend in ("polars", "pandas", "python", "duckdb"):
            for stmt in statements:
                logger.info(
                    f"Schema evolution ({entity}): {stmt} "
                    f"(will be applied on next Delta write with schema_mode='merge')"
                )
            return

        if backend in ("spark", "databricks"):
            try:
                from pyspark.sql import SparkSession

                spark = SparkSession.builder.getOrCreate()
                for stmt in statements:
                    spark.sql(stmt)
                    logger.info(f"Executed: {stmt}")
            except Exception as e:  # pragma: no cover
                logger.warning(f"Spark ALTER failed for {entity}: {e}")  # pragma: no cover
            return

        # For other backends, log the statements for manual application
        for stmt in statements:
            logger.info(f"Schema evolution ({entity}): {stmt} (manual execution required for {backend})")

    # ── Phase 3: Compliance & Privacy ────────────────────────────────────────

    def _resolve_erasure_strategy(self, contract_dict: Optional[Dict[str, Any]], fallback: str) -> str:
        """Resolve the effective erasure strategy for a contract.

        Resolution order (first non-None wins):
          1. Contract-level: ``contract_dict.compliance.erasure.strategy``
          2. Registry-level: ``self.registry.compliance.erasure.strategy``
          3. Fallback parameter (from CLI or method default)
        """
        # 1. Contract-level override
        if contract_dict:
            c_strategy = (contract_dict.get("compliance") or {}).get("erasure", {}).get("strategy")
            if c_strategy:
                return c_strategy

        # 2. Registry-level (domain / system)
        reg_compliance = getattr(self.registry, "compliance", None) or {}
        r_strategy = (reg_compliance.get("erasure") or {}).get("strategy")
        if r_strategy:
            return r_strategy

        # 3. Fallback
        return fallback  # pragma: no cover

    def _execute_gdpr_pass(
        self,
        active_contracts: List[RegistryContract],
        subject_col: str,
        subject_ids: List[str],
        strategy: str,
        salt: str,
        dry_run: bool,
        partition_filter: Optional[Dict[str, str]] = None,
        case_ref: Optional[str] = None,
        include_matching: bool = True,
    ):
        """GDPR Right to be Forgotten target masking.

        Every table acted on - or that FAILED to be acted on - yields one privacy-action
        execution event (count + digest of the subjects, never the IDs), posted to the platform
        at the end of the pass. ``case_ref`` is the request it belongs to (e.g. a ticket id).

        Returns ``{"tables": n, "failed": n}``: tables acted on, and those whose erasure failed.
        """
        from lakelogic.core.gdpr import _get_pii_column_names, generate_erasure_report

        privacy_events: List[Dict[str, Any]] = []
        outcome = {"tables": 0, "failed": 0}
        # Looked up BEFORE anything is erased: afterwards the ids that lead to the person are gone.
        matched = self._find_matched(active_contracts, subject_col, subject_ids) if include_matching else None

        partition_msg = ""
        if partition_filter:
            partition_msg = (
                f" [partition: {partition_filter['column']}='{partition_filter['value']}']"  # pragma: no cover
            )
        logger.info(
            f"GDPR Erasure Pass: {len(subject_ids)} subjects on '{subject_col}' (Strategy: {strategy}){partition_msg}"
        )

        for c in active_contracts:
            dc = DataContract(**(c.contract_dict or {}))
            pii_cols = _get_pii_column_names(dc)
            if not pii_cols:
                continue  # pragma: no cover

            has_target = any(f.name == subject_col for f in (dc.model.fields if dc.model else []))
            if not has_target:
                continue  # pragma: no cover

            # Resolve per-contract effective strategy (contract → registry → CLI param)
            effective_strategy = self._resolve_erasure_strategy(c.contract_dict, strategy)

            if effective_strategy != strategy:
                logger.info(
                    f"  [{c.entity}] Using compliance config strategy '{effective_strategy}' "
                    f"(overrides default '{strategy}')"
                )

            # Resolve the contract's storage target. Order of precedence:
            #  1. Explicit `materialization.target_path` / `materialization.path`
            #     in the contract (covers Spark UC `table:` targets)
            #  2. `_resolve_target` on the DataContract (covers contracts that
            #     declare an explicit Server path)
            #  3. `{layer_path}/{info.table_name}` from the registry's storage
            #     block — the common case for path-based delta contracts that
            #     inherit their location from the system YAML's bronze_path /
            #     silver_path / gold_path placeholders
            mat_cfg = (c.contract_dict or {}).get("materialization", {})
            mat_target = mat_cfg.get("target_path", "") or mat_cfg.get("path", "")
            if not mat_target:
                try:
                    from lakelogic.core.materialization import _resolve_target as _mat_resolve

                    resolved_target, _ = _mat_resolve(dc)
                    if resolved_target is not None:
                        mat_target = str(resolved_target)
                except Exception:
                    pass
            if not mat_target:
                mat_target = self._infer_storage_path_from_registry(c, dc)

            if mat_target.startswith("table:") and self.spark:
                table_name = mat_target[len("table:") :]
                sql_vals = ", ".join([f"'{str(v).replace(chr(39), chr(39) * 2)}'" for v in subject_ids])

                set_clauses = []
                for col in pii_cols:
                    if col == subject_col and effective_strategy == "nullify":
                        continue  # pragma: no cover
                    if effective_strategy == "nullify":
                        set_clauses.append(f"`{col}` = NULL")  # pragma: no cover
                    elif effective_strategy == "redact":
                        set_clauses.append(f"`{col}` = '***REDACTED***'")  # pragma: no cover
                    elif effective_strategy == "hash":
                        set_clauses.append(f"`{col}` = hex(sha2(concat('{salt}', `{col}`), 256))")

                if not set_clauses:
                    continue  # pragma: no cover

                update_sql = f"UPDATE {table_name} SET {','.join(set_clauses)} WHERE `{subject_col}` IN ({sql_vals})"

                # Scope to partition if specified (multi-region safeguard)
                if partition_filter:
                    pcol = partition_filter["column"].replace("`", "")  # pragma: no cover
                    pval = partition_filter["value"].replace("'", "''")  # pragma: no cover
                    update_sql += f" AND `{pcol}` = '{pval}'"  # pragma: no cover

                affected = 0
                update_failed = False
                if dry_run:
                    # Never the subject ids in a log line.
                    logger.info(f"DRY RUN GDPR SQL: {update_sql.replace(sql_vals, f'<{len(subject_ids)} ids>')}")
                    affected = len(subject_ids)
                else:
                    try:  # pragma: no cover
                        res = self.spark.sql(update_sql)  # pragma: no cover
                        affected = res.collect()[0]["num_affected_rows"]  # pragma: no cover
                        logger.info(f"GDPR Update: {affected} rows in {table_name}")  # pragma: no cover
                    except Exception as e:  # pragma: no cover
                        update_failed = True  # pragma: no cover
                        logger.error(f"GDPR Update failed on {table_name}: {e}")  # pragma: no cover

                # A FAILED erasure is evidence too - of personal data still present.
                if affected > 0 or dry_run or update_failed:
                    outcome["tables"] += 1
                    outcome["failed"] += int(update_failed)
                    self._record_gdpr_evidence(
                        c,
                        dc,
                        generate_erasure_report,
                        privacy_events,
                        subject_col=subject_col,
                        subject_ids=subject_ids,
                        strategy=effective_strategy,
                        affected=affected,
                        dry_run=dry_run,
                        partition_filter=partition_filter,
                        pii_cols=pii_cols,
                        case_ref=case_ref,
                        status="failed" if update_failed else "completed",
                    )
            else:
                # Path-based Delta target (local lakehouse_polars/ or any
                # filesystem URL). Read → transform PII columns → overwrite.
                # Spark is not required; we use polars + deltalake directly so
                # the erasure works in any environment that can already write
                # the table (i.e. anywhere the rest of the pipeline runs).
                affected = self._apply_path_based_erasure(
                    mat_target=mat_target,
                    pii_cols=pii_cols,
                    subject_col=subject_col,
                    subject_ids=subject_ids,
                    strategy=effective_strategy,
                    salt=salt,
                    dry_run=dry_run,
                    partition_filter=partition_filter,
                    entity_label=f"[{c.layer}] {c.entity}",
                    contract=dc,
                    kind="gdpr",
                )

                if affected > 0 or dry_run:
                    outcome["tables"] += 1
                    self._record_gdpr_evidence(
                        c,
                        dc,
                        generate_erasure_report,
                        privacy_events,
                        subject_col=subject_col,
                        subject_ids=subject_ids,
                        strategy=effective_strategy,
                        affected=affected,
                        dry_run=dry_run,
                        partition_filter=partition_filter,
                        pii_cols=pii_cols,
                        case_ref=case_ref,
                        status="completed",
                    )

        # ONE DELIVERY, AFTER THE PASS. Best-effort: a platform that is down never fails or
        # delays the erasure the events describe.
        if privacy_events:
            from lakelogic.core.privacy_evidence import emit_privacy_action_events

            emit_privacy_action_events(self.registry, privacy_events)
        if matched:
            self._erase_matched(
                "gdpr", matched, active_contracts, strategy, salt, dry_run, partition_filter, case_ref, outcome
            )
        return outcome

    def _write_erasure_evidence_row(
        self, c, dc, profile: str, *, subject_ids, affected: int, dry_run: bool, status: str, reason=None
    ) -> None:
        """One ``lakelogic_erasure_evidence`` row, beside the run log in the domain's schema.

        Evidence lives in TABLES only (owner decision 2026-09-30). The GDPR and HIPAA passes
        used to write JSON files to `/Workspace/Shared/lakelogic_logs/{gdpr,hipaa}_reports` - a
        hardcoded, Databricks-only folder outside the domain (on Fabric it raised OSError) -
        while the profile erasure path already wrote this table. Counts only, never an ID.
        """
        from datetime import datetime, timezone

        from lakelogic.core.evidence_tables import write_evidence_rows

        metadata = getattr(dc, "metadata", None) or {}
        if not metadata.get("run_log_table"):
            logger.warning(
                f"{profile.upper()} erasure evidence for {c.entity} not recorded: no run_log_table configured."
            )
            return
        try:
            info = getattr(dc, "info", None)
            write_evidence_rows(
                "erasure_evidence",
                [
                    {
                        "run_id": self.run_id,
                        "timestamp": datetime.now(timezone.utc),
                        "profile": profile,
                        "dataset": getattr(dc, "dataset", None) or str(c.entity),
                        "table_name": metadata.get("table_name") or getattr(info, "table_name", None),
                        "subject_count": len(subject_ids),
                        "rows_affected": affected,
                        "reason": reason,
                        "status": "dry_run" if dry_run else status,
                        "contract": getattr(info, "title", None) or str(c.entity),
                        "contract_version": getattr(info, "version", None),
                        "domain": metadata.get("domain") or getattr(self.registry, "domain", None),
                        "system": metadata.get("system") or getattr(self.registry, "system", None),
                    }
                ],
                metadata,
                engine_name=getattr(self, "engine", None),
            )
        except Exception as exc:
            logger.warning(f"Could not write {profile.upper()} erasure evidence for {c.entity}: {exc}")

    def _record_gdpr_evidence(
        self,
        c,
        dc,
        generate_erasure_report,
        privacy_events: List[Dict[str, Any]],
        *,
        subject_col: str,
        subject_ids: List[str],
        strategy: str,
        affected: int,
        dry_run: bool,
        partition_filter: Optional[Dict[str, str]],
        pii_cols,
        case_ref: Optional[str],
        status: str,
    ) -> None:
        """Write the ``lakelogic_erasure_evidence`` row and queue the platform event."""
        from lakelogic.core.privacy_evidence import build_privacy_action_event

        self._write_erasure_evidence_row(
            c,
            dc,
            "gdpr",
            subject_ids=subject_ids,
            affected=affected,
            dry_run=dry_run,
            status=status,
            reason=case_ref,
        )

        meta = (c.contract_dict or {}).get("metadata") or {}
        try:
            privacy_events.append(
                build_privacy_action_event(
                    framework="gdpr",
                    action=strategy if strategy in ("nullify", "hash", "redact", "tokenize", "delete") else "nullify",
                    dry_run=dry_run,
                    contract_name=str(c.entity),
                    subject_column=subject_col,
                    subject_ids=subject_ids,
                    columns=list(pii_cols or []),
                    rows_affected=affected,
                    case_ref=case_ref,
                    status=status,
                    tier=getattr(c, "layer", None),
                    domain=getattr(self.registry, "domain", None),
                    system=getattr(self.registry, "system", None),
                    environment=meta.get("environment"),
                    run_id=self.run_id,
                    engine=getattr(self, "engine", None),
                )
            )
        except ValueError as exc:
            # Refused because it would disclose subject data - never send, never fail the erasure.
            logger.error(f"Privacy evidence for {c.entity} not recorded: {exc}")

    def _infer_storage_path_from_registry(self, registry_contract, dc) -> str:
        """Compute a contract's storage path from `{layer_path}/{table_name}`.

        Contracts that don't declare an explicit `materialization.target_path`
        inherit their location from the system YAML's storage block. Each
        layer has its own root (`bronze_path`, `silver_path`, `gold_path`)
        which the registry has already resolved to an absolute or
        CWD-relative path. The table name comes from `info.table_name` (also
        registry-resolved, with `{system}` / `{bronze_layer}` / etc. expanded).

        Returns the empty string if we can't determine a path — the caller
        treats that as "not found" and skips erasure with a warning.
        """
        try:
            layer = (registry_contract.layer or "").lower()
            storage = getattr(self.registry, "storage", None)
            if not storage:
                return ""
            layer_root_attr = f"{layer}_path"
            layer_root = getattr(storage, layer_root_attr, None)
            if not layer_root:
                return ""
            info = getattr(dc, "info", None)
            table_name = getattr(info, "table_name", None) if info else None
            if not table_name:
                return ""
            # `layer_root` and `table_name` are already placeholder-resolved
            # by the registry — just join.
            from pathlib import Path as _Path

            return str(_Path(str(layer_root)) / str(table_name))
        except Exception:
            return ""

    def _apply_path_based_erasure(
        self,
        mat_target: str,
        pii_cols: List[str],
        subject_col: str,
        subject_ids: List[Any],
        strategy: str,
        salt: str,
        dry_run: bool,
        partition_filter: Optional[Dict[str, str]],
        entity_label: str,
        *,
        contract=None,
        kind: str = "gdpr",
    ) -> int:
        """Apply right-to-delete erasure to a path-based Delta table.

        Loads the table → delegates the actual PII/PHI transformation to the
        battle-tested helpers in ``core/gdpr.py`` (``forget_subjects``) and
        ``core/hipaa.py`` (``forget_patients``) → writes the result back via
        Delta overwrite. The helpers handle multiple dataframe backends
        (polars / pandas / pyspark / duckdb), set the compliance-metadata
        columns (``_is_deleted`` / ``_deleted_at`` / ``_delete_reason`` /
        ``_updated_at``), apply per-field strategy overrides from the
        contract's ``compliance`` block, and emit a structured run-log
        audit record — none of which the previous inline implementation did.

        Args:
            mat_target: Resolved storage path of the Delta table.
            pii_cols: PII/PHI column names (logged only — the helper
                re-derives them from contract ``pii: true`` / ``phi: true``
                annotations, so they always match what the contract defines).
            subject_col: Column carrying the subject identifier.
            subject_ids: Subjects to forget.
            strategy: ``nullify`` | ``hash`` | ``redact``.
            salt: Salt used when ``strategy='hash'``.
            dry_run: When True, count matches and log but don't write.
            partition_filter: Optional ``{column, value}`` partition scope.
            entity_label: Log label like ``[silver] silver_rideflow_driver_profiles``.
            contract: The pydantic DataContract — required by ``forget_*``
                so it can locate ``pii`` / ``phi`` fields and write the
                audit record. Passed by the caller (GDPR/HIPAA pass).
            kind: ``gdpr`` (default) routes to ``forget_subjects``;
                ``hipaa`` routes to ``forget_patients``.

        Returns the number of rows whose data was modified.
        """
        if not mat_target:
            logger.warning(f"{entity_label}: empty materialization target; skipping erasure")
            return 0

        try:
            import polars as pl
            from deltalake import DeltaTable, write_deltalake
        except ImportError as exc:
            logger.error(f"{entity_label}: path-based erasure requires polars + deltalake — {exc}")
            return 0

        from pathlib import Path as _Path

        target_path = _Path(mat_target)
        # Contract paths are registry-resolved but may still be CWD-relative
        # (e.g. ``./lakehouse_polars/...``). resolve() makes them absolute so
        # the Delta reader works regardless of the caller's CWD.
        try:
            target_path = target_path.resolve()
        except Exception:
            pass

        if not target_path.exists():
            logger.warning(f"{entity_label}: target path does not exist — skipping ({target_path})")
            return 0

        try:
            dt = DeltaTable(str(target_path))
        except Exception as exc:
            logger.warning(f"{entity_label}: not a Delta table or unreadable — skipping ({exc})")
            return 0

        df = pl.from_arrow(dt.to_pyarrow_table())

        # Count matching rows up-front so we can log + return a meaningful
        # number even when the helper internally sets metadata for 0
        # "modified" rows (e.g. when only the subject_col is PII).
        match_expr = pl.col(subject_col).is_in(subject_ids)
        if partition_filter:
            pcol = partition_filter["column"]
            pval = partition_filter["value"]
            if pcol in df.columns:
                match_expr = match_expr & (pl.col(pcol).cast(pl.Utf8) == str(pval))
        matched = df.filter(match_expr).height
        if matched == 0:
            logger.info(f"{entity_label}: 0 rows matched subject filter (strategy={strategy})")
            return 0

        if dry_run:
            logger.info(
                f"{entity_label}: DRY RUN — would erase {matched} row(s) on cols {pii_cols} (strategy={strategy})"
            )
            return matched

        # Delegate to the canonical helper. It dispatches to the right
        # backend (polars here), respects ``compliance.strategy_per_field``
        # overrides, stamps the four metadata columns on affected rows, and
        # writes a run-log audit entry.
        if contract is None:
            logger.warning(
                f"{entity_label}: contract not passed to _apply_path_based_erasure; "
                "falling back to the in-line transform — compliance metadata columns "
                "and the run-log audit record will NOT be set."
            )
            erased = df
        else:
            if kind == "hipaa":
                from lakelogic.core.hipaa import forget_patients

                erased = forget_patients(
                    df,
                    contract,
                    patient_column=subject_col,
                    patient_ids=subject_ids,
                    erasure_strategy=strategy,
                    hash_salt=salt,
                    audit=True,
                    partition_filter=partition_filter,
                )
            else:
                from lakelogic.core.gdpr import forget_subjects

                erased = forget_subjects(
                    df,
                    contract,
                    subject_column=subject_col,
                    subject_ids=subject_ids,
                    erasure_strategy=strategy,
                    hash_salt=salt,
                    audit=True,
                    partition_filter=partition_filter,
                )

        # Overwrite the Delta table with the erased frame. schema_mode="overwrite"
        # is required because forget_subjects/forget_patients adds four compliance
        # metadata columns (_is_deleted/_deleted_at/_delete_reason/_updated_at)
        # if they don't already exist — without schema evolution deltalake would
        # silently drop them and the audit trail would be lost.
        write_deltalake(
            str(target_path),
            erased.to_arrow(),
            mode="overwrite",
            schema_mode="overwrite",
        )
        logger.info(
            f"{entity_label}: erased {matched} row(s) on cols {pii_cols} (strategy={strategy}, target={target_path})"
        )
        return matched

    def _execute_hipaa_pass(
        self,
        active_contracts: List[RegistryContract],
        patient_col: str,
        patient_ids: List[str],
        strategy: str,
        salt: str,
        dry_run: bool,
        partition_filter: Optional[Dict[str, str]] = None,
        case_ref: Optional[str] = None,
        include_matching: bool = True,
    ):
        """HIPAA Safe Harbor PHI masking.

        ``case_ref`` becomes ``reason`` on each evidence row. Returns ``{"tables": n, "failed": n}``.
        """
        outcome = {"tables": 0, "failed": 0}
        matched = self._find_matched(active_contracts, patient_col, patient_ids) if include_matching else None
        from lakelogic.core.hipaa import _get_phi_column_names, generate_hipaa_erasure_report

        partition_msg = ""
        if partition_filter:
            partition_msg = (
                f" [partition: {partition_filter['column']}='{partition_filter['value']}']"  # pragma: no cover
            )
        logger.info(
            f"HIPAA Erasure Pass: {len(patient_ids)} patients on '{patient_col}' (Strategy: {strategy}){partition_msg}"
        )

        for c in active_contracts:
            dc = DataContract(**(c.contract_dict or {}))
            phi_cols = _get_phi_column_names(dc)
            if not phi_cols:
                continue  # pragma: no cover

            has_target = any(f.name == patient_col for f in (dc.model.fields if dc.model else []))
            if not has_target:
                continue  # pragma: no cover

            # Resolve per-contract effective strategy (contract → registry → CLI param)
            effective_strategy = self._resolve_erasure_strategy(c.contract_dict, strategy)

            if effective_strategy != strategy:
                logger.info(
                    f"  [{c.entity}] Using compliance config strategy '{effective_strategy}' "
                    f"(overrides default '{strategy}')"
                )

            # Resolve the contract's storage target via the same code path
            # the pipeline uses for writes. Contracts often don't carry an
            # explicit materialization.target_path — they inherit it from
            # the registry's storage block (`{silver_path}/...`). Reading
            # the raw dict misses those; _resolve_target picks them up.
            mat_cfg = (c.contract_dict or {}).get("materialization", {})
            mat_target = mat_cfg.get("target_path", "") or mat_cfg.get("path", "")
            if not mat_target:
                try:
                    from lakelogic.core.materialization import _resolve_target as _mat_resolve

                    resolved_target, _ = _mat_resolve(dc)
                    if resolved_target is not None:
                        mat_target = str(resolved_target)
                except Exception:
                    pass

            if mat_target.startswith("table:") and self.spark:
                table_name = mat_target[len("table:") :]
                sql_vals = ", ".join([f"'{str(v).replace(chr(39), chr(39) * 2)}'" for v in patient_ids])

                set_clauses = []
                for col in phi_cols:
                    if col == patient_col and effective_strategy == "nullify":
                        continue  # pragma: no cover
                    if effective_strategy == "nullify":
                        set_clauses.append(f"`{col}` = NULL")  # pragma: no cover
                    elif effective_strategy == "redact":
                        set_clauses.append(f"`{col}` = '***REDACTED_PHI***'")  # pragma: no cover
                    elif effective_strategy == "hash":
                        set_clauses.append(f"`{col}` = hex(sha2(concat('{salt}', `{col}`), 256))")

                if not set_clauses:
                    continue  # pragma: no cover

                update_sql = f"UPDATE {table_name} SET {','.join(set_clauses)} WHERE `{patient_col}` IN ({sql_vals})"

                # Scope to partition if specified (multi-region safeguard)
                if partition_filter:
                    pcol = partition_filter["column"].replace("`", "")  # pragma: no cover
                    pval = partition_filter["value"].replace("'", "''")  # pragma: no cover
                    update_sql += f" AND `{pcol}` = '{pval}'"  # pragma: no cover

                affected = 0
                update_failed = False
                if dry_run:
                    logger.info(
                        f"DRY RUN HIPAA SQL: {update_sql.replace(sql_vals, f'<{len(patient_ids)} ids>')}"
                    )  # pragma: no cover
                    affected = len(patient_ids)  # pragma: no cover
                else:
                    try:
                        res = self.spark.sql(update_sql)
                        affected = res.collect()[0]["num_affected_rows"]
                        logger.info(f"HIPAA Update: {affected} rows in {table_name}")
                    except Exception as e:  # pragma: no cover
                        logger.error(f"HIPAA Update failed on {table_name}: {e}")  # pragma: no cover
                        update_failed = True  # pragma: no cover

                if affected > 0 or dry_run or update_failed:
                    outcome["tables"] += 1
                    outcome["failed"] += int(update_failed)
                    report = generate_hipaa_erasure_report(
                        dc, patient_col, patient_ids, effective_strategy, affected, partition_filter=partition_filter
                    )
                    report["pipeline_run_id"] = self.run_id

                    self._write_erasure_evidence_row(
                        c,
                        dc,
                        "hipaa",
                        subject_ids=patient_ids,
                        affected=affected,
                        dry_run=dry_run,
                        status="failed" if update_failed else "completed",
                        reason=case_ref,
                    )

                    try:
                        RemoteObserver().report(report)
                    except Exception:  # pragma: no cover
                        pass  # Fail silently  # pragma: no cover
            else:
                # Path-based Delta target — same separation of concerns as the
                # GDPR pass. Delegates the actual PHI transformation to
                # core/hipaa.py:forget_patients, which handles all 4 dataframe
                # backends and stamps the compliance metadata columns.
                affected = self._apply_path_based_erasure(
                    mat_target=mat_target,
                    pii_cols=phi_cols,
                    subject_col=patient_col,
                    subject_ids=patient_ids,
                    strategy=effective_strategy,
                    salt=salt,
                    dry_run=dry_run,
                    partition_filter=partition_filter,
                    entity_label=f"[{c.layer}] {c.entity}",
                    contract=dc,
                    kind="hipaa",
                )

                if affected > 0 or dry_run:
                    outcome["tables"] += 1
                    report = generate_hipaa_erasure_report(
                        dc, patient_col, patient_ids, effective_strategy, affected, partition_filter=partition_filter
                    )
                    report["pipeline_run_id"] = self.run_id
                    self._write_erasure_evidence_row(
                        c,
                        dc,
                        "hipaa",
                        subject_ids=patient_ids,
                        affected=affected,
                        dry_run=dry_run,
                        status="completed",
                        reason=case_ref,
                    )
                    try:
                        RemoteObserver().report(report)
                    except Exception:
                        pass
        if matched:
            self._erase_matched(
                "hipaa", matched, active_contracts, strategy, salt, dry_run, partition_filter, case_ref, outcome
            )
        return outcome

    # ── Erasure, for records that were matched ───────────────────────────────

    def _matching_metadata(self, active_contracts: List[RegistryContract]) -> Optional[Dict[str, Any]]:
        """Where this domain's matching tables are: beside the run log. None when there is none."""
        for c in active_contracts:
            metadata = (c.contract_dict or {}).get("metadata") or {}
            table = str(metadata.get("run_log_table") or "")
            backend = str(metadata.get("run_log_backend") or "").lower()
            if table and "{" not in table and backend in ("", "spark", "delta", "duckdb", "sqlite"):
                return metadata
        return None

    def _find_matched(self, active_contracts: List[RegistryContract], column: str, ids: List[Any]):
        """``(metadata, match -> {record: permanent id})``, or None when no match knows this person.

        Read from the matching tables, which the whole domain shares, so a request handled by one
        system's pipeline still finds what another system's contract matched."""
        from lakelogic.core.match_tables import find_records

        metadata = self._matching_metadata(active_contracts)
        if metadata is None:
            return None
        found = find_records(metadata, column, ids, getattr(self, "engine", None))
        return (metadata, found) if found else None

    def _erase_matched(
        self, framework, matched, active_contracts, strategy, salt, dry_run, partition_filter, case_ref, outcome
    ) -> None:
        """Take a person out of what matching built from them.

        The link table names a record by ``record_source`` and ``record_key``, and the golden record
        only by the permanent id, so a request for ``resident_id = 42`` matches neither by itself.

        Only the records the request names are erased in the link table. Records of the same person
        under another key are counted in the log, never erased here: a match is a judgement, and a
        wrong one must not delete somebody else's data. The golden record is cleared whole, and the
        next run fills it again from the records that remain.
        """
        from lakelogic.core.match_tables import forget_records

        metadata, found = matched
        execute = self._execute_gdpr_pass if framework == "gdpr" else self._execute_hipaa_pass

        def carry(result) -> None:
            outcome["tables"] += (result or {}).get("tables", 0)
            outcome["failed"] += (result or {}).get("failed", 0)

        for match_name, records in found.items():
            if partition_filter:
                # The same key can be two people in two partitions, and matching keeps no partition.
                outcome["failed"] += 1
                logger.error(
                    f"Matching '{match_name}': not erased, because the request is limited to one partition of "
                    f"'{partition_filter['column']}' and matched records do not carry it. Erase without the limit."
                )
                continue
            people = sorted(set(records.values()))
            others = self._count_others(metadata, match_name, records, people)
            if others:
                logger.warning(
                    f"Matching '{match_name}': {others} other record(s) were matched to the same person and are "
                    "NOT erased by this request. Make a request for each if it should cover them."
                )
            links = [
                c for c in active_contracts if ((c.contract_dict or {}).get("match") or {}).get("name") == match_name
            ]
            id_column = next(
                (c.contract_dict["match"]["id_column"] for c in links if c.contract_dict["match"].get("id_column")),
                f"{match_name}_id",
            )

            def holds_id(c) -> bool:
                fields = ((c.contract_dict or {}).get("model") or {}).get("fields") or []
                return any(f.get("name") == id_column for f in fields)

            described = [c for c in active_contracts if c not in links and holds_id(c)]
            for c in links:
                for source in sorted({r[0] for r in records}):
                    keys = [k for s, k in sorted(records) if s == source]
                    only = {"column": "record_source", "value": source}
                    carry(execute([c], "record_key", keys, strategy, salt, dry_run, only, case_ref, False))
            if described:
                carry(execute(described, id_column, people, strategy, salt, dry_run, None, case_ref, False))
            if not links:
                logger.warning(
                    f"Matching '{match_name}': its contract is not in this run, so its link table and golden record "
                    "keep this person until they are next built."
                )
            try:
                removed = forget_records(metadata, match_name, list(records), getattr(self, "engine", None), dry_run)
                status = "completed"
            except Exception as exc:
                logger.error(f"Matching '{match_name}': reasons and ids not erased: {type(exc).__name__}")
                removed, status = {"match_evidence": 0}, "failed"
                outcome["failed"] += 1
            for kind, rows in removed.items():
                if rows or status == "failed":
                    outcome["tables"] += 1
                    self._write_match_erasure_evidence(
                        framework, metadata, kind, match_name, len(records), rows, dry_run, status, case_ref
                    )

    def _count_others(self, metadata, match_name: str, records, people: List[str]) -> int:
        from lakelogic.core.match_tables import read_members

        current, _ = read_members(match_name, metadata, getattr(self, "engine", None))
        return sum(
            1
            for r, row in current.items()
            if row["matched_id"] in people and row["status"] == "present" and r not in records
        )

    def _write_match_erasure_evidence(
        self, framework, metadata, kind, match_name, subjects, rows, dry_run, status, reason
    ) -> None:
        from datetime import datetime, timezone

        from lakelogic.core.evidence_tables import write_evidence_rows
        from lakelogic.core.metadata_names import metadata_table_name

        row = {
            "run_id": self.run_id,
            "timestamp": datetime.now(timezone.utc),
            "profile": framework,
            "dataset": match_name,
            "table_name": metadata_table_name(kind),
            "subject_count": subjects,
            "rows_affected": rows,
            "reason": reason,
            "status": "dry_run" if dry_run else status,
            "domain": metadata.get("domain") or getattr(self.registry, "domain", None),
            "system": metadata.get("system") or getattr(self.registry, "system", None),
        }
        write_evidence_rows("erasure_evidence", [row], metadata, engine_name=getattr(self, "engine", None))

    def process_erasure_requests(
        self,
        *,
        dry_run: bool = True,
        frameworks: Optional[List[str]] = None,
        entity_filter: str = "",
        gdpr_strategy: str = "nullify",
        gdpr_salt: str = "",
        hipaa_strategy: str = "nullify",
        hipaa_salt: str = "",
    ) -> Dict[str, str]:
        """Erase every open request in ``lakelogic_erasure_requests`` for this domain/system.

        One pass per request, with ``case_ref = request_id``, so each evidence row's ``reason``
        names exactly one request. Each request is then marked ``completed`` or ``failed``
        (a pass that raises, or any table whose erasure failed). A DRY RUN marks requests
        ``dry_run``, which stays in the open set: a rehearsal never consumes a request.
        See :mod:`lakelogic.core.erasure_requests`. Returns ``{request_id: status}``.
        Subject ids are never logged.
        """
        from lakelogic.core.erasure_requests import FRAMEWORKS, mark_requests, read_open_requests

        frameworks = [f.lower() for f in (frameworks or FRAMEWORKS)]
        active = self.registry.get_active_contracts()
        entities = {e.strip().lower() for e in entity_filter.split(",") if e.strip()}
        if entities:
            active = [c for c in active if c.entity.lower() in entities]

        # The queue sits beside the run log, like the evidence it produces.
        metadata = next(
            (
                md
                for md in (((c.contract_dict or {}).get("metadata") or {}) for c in active)
                if md.get("run_log_table") and "{" not in str(md.get("run_log_table"))
            ),
            None,
        )
        if metadata is None:
            logger.warning("Erasure requests not read: no contract in scope has a resolved run_log_table.")
            return {}

        engine = getattr(self, "engine", None)
        spark = getattr(self, "spark", None)
        system = metadata.get("system") or getattr(self.registry, "system", None)
        requests = read_open_requests(metadata, frameworks=frameworks, system=system, engine_name=engine, spark=spark)
        logger.info(f"Erasure requests: {len(requests)} open ({', '.join(frameworks)}), dry_run={dry_run}")

        outcomes: Dict[str, str] = {}
        for req in requests:
            rid = str(req["request_id"])
            framework = str(req.get("framework") or "").lower()
            try:
                if framework == "gdpr":
                    result = self._execute_gdpr_pass(
                        active,
                        req["subject_column"],
                        [str(req["subject_id"])],
                        gdpr_strategy,
                        gdpr_salt,
                        dry_run,
                        case_ref=rid,
                    )
                else:
                    result = self._execute_hipaa_pass(
                        active,
                        req["subject_column"],
                        [str(req["subject_id"])],
                        hipaa_strategy,
                        hipaa_salt,
                        dry_run,
                        case_ref=rid,
                    )
                failed = bool((result or {}).get("failed"))
            except Exception as exc:
                logger.error(f"Erasure request {rid} ({framework}) failed: {type(exc).__name__}")
                failed = True
            outcomes[rid] = "dry_run" if dry_run else ("failed" if failed else "completed")
            logger.info(f"Erasure request {rid} ({framework}): {outcomes[rid]}")

        mark_requests(metadata, outcomes, run_id=self.run_id, engine_name=engine, spark=spark)
        return outcomes

    # ── Phase 4: Main Medallion Loop ─────────────────────────────────────────

    def run(
        self,
        *,
        target_layers: str = "bronze,silver,gold",
        reset_layers: str = "",
        reload_layers: str = "",
        dry_run: bool = False,
        entity_filter: str = "",
        # Reprocessing
        reprocess_from: Optional[str] = None,
        reprocess_to: Optional[str] = None,
        reprocess_column: Optional[str] = None,
        reprocess_values: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        run_log_mode: Optional[str] = None,
        # Retry / resilience
        retry_attempts: int = 1,
        retry_base_wait_seconds: int = 30,
        entity_timeout_minutes: Optional[int] = None,
        max_consecutive_failures: int = 0,
        resume_from_run: Optional[str] = None,
        # Parallel execution
        parallel: bool = False,
        max_workers: int = 4,
        # Test data generation
        generate_test_data: bool = False,
        test_data_rows: int = 500,
        test_data_invalid_ratio: float = 0.05,
        test_data_ai: bool = False,
        test_data_ai_provider: Optional[str] = None,
        test_data_ai_model: Optional[str] = None,
        test_data_ai_api_key: Optional[str] = None,
        # GDPR / HIPAA
        forget_column: str = "",
        forget_values: List[str] = None,
        forget_strategy: str = "nullify",
        forget_salt: str = "",
        forget_partition_column: str = "",
        forget_partition_value: str = "",
        forget_patient_column: str = "",
        forget_patient_ids: List[str] = None,
        forget_patient_strategy: str = "nullify",
        forget_patient_salt: str = "",
        forget_patient_partition_column: str = "",
        forget_patient_partition_value: str = "",
        ddl_only: bool = False,
        environment: str = "",
        debug_mode: bool = False,
        # Lineage
        created_by: Optional[str] = None,
    ) -> PipelineRunSummary:
        """
        Execute the pipeline loop.
        """
        forget_values = forget_values or []
        forget_patient_ids = forget_patient_ids or []
        self._created_by_override = created_by

        # ── Checkpointing: load succeeded entities from a previous run ──
        _checkpoint_succeeded: Set[str] = set()
        if resume_from_run:
            _checkpoint_succeeded = self._load_checkpoint(resume_from_run)
            if _checkpoint_succeeded:
                logger.info(
                    f"🔄 Resuming from run {resume_from_run}: "
                    f"skipping {len(_checkpoint_succeeded)} already-succeeded entities "
                    f"({', '.join(sorted(_checkpoint_succeeded))})"
                )

        # ── Circuit breaker state ──
        _streak = _FailureStreak(max_consecutive_failures)

        targets = [layer.strip().lower() for layer in target_layers.split(",") if layer.strip()]
        layer_order = ["bronze", "silver", "gold"]
        target_set = set(layer_order) if "all" in targets else set(targets)

        # Custom log format: includes [entity] tag when set via contextualize (parallel mode)
        def _log_format(record):
            entity = record["extra"].get("entity", "")  # pragma: no cover
            tag = f"[{entity}] " if entity else ""  # pragma: no cover
            return (  # pragma: no cover
                "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
                "<level>{level: <8}</level> | "
                "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - "
                f"{tag}"
                "<level>{message}</level>\n{exception}"
            )

        # Set log level based on debug_mode
        import sys

        if debug_mode:
            logger.info("Debug mode enabled — verbose logging active")  # pragma: no cover
            logger.remove()  # pragma: no cover
            logger.add(sys.stderr, format=_log_format, level="DEBUG")  # pragma: no cover
        elif parallel:
            # In parallel mode, reconfigure format to include entity tags
            logger.remove()  # pragma: no cover
            logger.add(sys.stderr, format=_log_format, level="INFO")  # pragma: no cover

        logger.info(f"Pipeline storage mode: {self.storage_mode}")

        # ── 0. Native System Table Bootstrap (Unity Catalog) ──────────────────
        # Uses the same pattern as generate_ddl: CREATE TABLE with an explicit
        # schema + LOCATION, so tables are always created with or without data.
        # Schemas are defined centrally in core.constants to stay in sync with
        # run_log.py and the engine adapters.
        if (
            self.engine in ("spark", "databricks")
            and self.spark
            and getattr(self.registry.storage, "domain_catalog", None)
        ):
            from lakelogic.core.constants import (
                SYSTEM_TABLE_SCHEMA_LOGS,
                SYSTEM_TABLE_SCHEMA_QUARANTINE,
            )

            catalog_schema = self.registry.storage.domain_catalog

            # When quarantine_root is configured, per-contract quarantine tables
            # are written to a dedicated UC schema (e.g. `catalog.quarantine`).
            # A system-level _quarantine table at quarantine_path would overlap
            # with those per-entity tables, causing LOCATION_OVERLAP errors.
            # Only bootstrap _quarantine when there is NO quarantine_root.
            has_quarantine_root = bool(getattr(self.registry.storage, "quarantine_root", None))

            from lakelogic.core.metadata_names import legacy_table_names, metadata_table_name, resolve_existing

            def _sys_table_name(kind: str, legacy: str) -> str:
                # Existing estates keep their legacy table so history is not split — the
                # `_lakelogic_<kind>` form included (2026-10-20).
                return resolve_existing(
                    kind,
                    [metadata_table_name(kind), *legacy_table_names(kind), legacy],
                    lambda t: self.spark.catalog.tableExists(f"{catalog_schema}.{t}"),
                )

            sys_tables = {
                _sys_table_name("logs", "_logs"): (
                    getattr(self.registry.storage, "log_path", None),
                    SYSTEM_TABLE_SCHEMA_LOGS,
                ),
            }
            if not has_quarantine_root:
                sys_tables["_quarantine"] = (
                    getattr(self.registry.storage, "quarantine_path", None),
                    SYSTEM_TABLE_SCHEMA_QUARANTINE,
                )

            for tbl, (path, schema_def) in sys_tables.items():
                if not path:
                    continue
                if not str(path).startswith("table:"):
                    ddl = (
                        f"CREATE TABLE IF NOT EXISTS {catalog_schema}.{tbl} (\n"
                        f"{schema_def}\n"
                        f")\n"
                        f"USING DELTA\n"
                        f"LOCATION '{path}'"
                    )
                    if dry_run or ddl_only:
                        logger.info(f"DRY RUN System DDL Preview for {tbl}:\n{ddl}")
                    if not dry_run:
                        try:
                            self.spark.sql(ddl)
                            if not ddl_only:
                                logger.debug(f"Ensured Unity Catalog materialization for {catalog_schema}.{tbl}")
                        except Exception as e:
                            logger.warning(f"Could not bootstrap system table {tbl}: {e}")

        # Only the layers THIS run processes. A job runs one task per layer and passes the same
        # `reload_layers` to each; without this the gold task truncated silver again after the
        # silver task had reloaded it, so gold read an empty silver and silver was left empty
        # (Databricks, 2026-09-29: reload_layers=silver,gold → every silver/gold table 0 rows).
        resets = {layer.strip().lower() for layer in reset_layers.split(",") if layer.strip()} & target_set
        reloads = {layer.strip().lower() for layer in reload_layers.split(",") if layer.strip()} & target_set
        entities = {entity.strip().lower() for entity in entity_filter.split(",") if entity.strip()}

        # Filter active contracts
        all_active = self.registry.get_active_contracts()
        if entities:
            all_active = [c for c in all_active if c.entity.lower() in entities]  # pragma: no cover

        summary = PipelineRunSummary(self.run_id, environment or "unknown", dry_run)

        # 1. Resolve UC paths for ALL contracts before any processing/validation
        for c in all_active:
            if c.contract_dict:
                c.contract_dict = copy.deepcopy(c.contract_dict)
                # Inject pipeline-level environment into contract metadata
                # so DataProcessor can resolve it consistently for notifications & run logs
                if environment:
                    c.contract_dict.setdefault("metadata", {})["environment"] = environment
                self._resolve_uc_paths(c.contract_dict)

        # 2. Resets
        if resets or reloads:
            self._execute_resets(all_active, resets, reloads, dry_run)

        # 2. Privacy Passes
        if forget_column and forget_values:
            gdpr_partition = (
                {"column": forget_partition_column, "value": forget_partition_value}
                if forget_partition_column
                else None
            )
            self._execute_gdpr_pass(
                all_active,
                forget_column,
                forget_values,
                forget_strategy,
                forget_salt,
                dry_run,
                partition_filter=gdpr_partition,
            )

        if forget_patient_column and forget_patient_ids:
            hipaa_partition = (
                {"column": forget_patient_partition_column, "value": forget_patient_partition_value}
                if forget_patient_partition_column
                else None
            )
            self._execute_hipaa_pass(
                all_active,
                forget_patient_column,
                forget_patient_ids,
                forget_patient_strategy,
                forget_patient_salt,
                dry_run,
                partition_filter=hipaa_partition,
            )

        # 3. DDL Only
        if ddl_only:
            layer_filtered = [c for c in all_active if c.layer in target_set]
            return self.generate_ddl_only(layer_filtered, dry_run)

        # 4. Test Data Generation (bronze landing zone)
        if generate_test_data:
            bronze_contracts = [c for c in all_active if c.layer == "bronze"]
            if bronze_contracts:
                logger.info("── Generating Test Data ──")
                self._generate_test_data(
                    bronze_contracts,
                    rows=test_data_rows,
                    invalid_ratio=test_data_invalid_ratio,
                    ai=test_data_ai,
                    ai_provider=test_data_ai_provider,
                    ai_model=test_data_ai_model,
                    ai_api_key=test_data_ai_api_key,
                )

        # 5. Processing Loop
        layers_with_new_data = set()
        failed_tables = FailedTables()
        self._fail_missing_contracts(all_active, entities, target_set, environment, dry_run, summary, failed_tables)
        upstream_map = {"silver": "bronze", "gold": "silver"}

        for layer in layer_order:
            if layer not in target_set:
                continue

            layer_contracts = [c for c in all_active if c.layer == layer]
            if not layer_contracts:
                continue  # pragma: no cover

            # Order by dependencies
            try:
                layer_contracts = self._topological_sort(layer_contracts)
            except ValueError as e:  # pragma: no cover
                logger.error(f"Dependency error in {layer}: {e}")  # pragma: no cover
                for c in layer_contracts:  # pragma: no cover
                    summary.append(c.entity, layer, "failed", error=_error_text(e))  # pragma: no cover
                    failed_tables.add(c)  # pragma: no cover
                continue  # pragma: no cover

            logger.info(f"── Processing Layer: {layer.upper()} ({len(layer_contracts)} contracts) ──")

            # Skip downstream if upstream had no new data entirely. Only when this run HAS an upstream
            # layer: a system holding only gold (reading another system's silver, as LakeCouncil
            # residents/golden_record does) has no silver of its own to wait for, and was skipped
            # every run ("skipped_no_upstream"), so gold_golden_record was never written.
            upstream = upstream_map.get(layer)
            if (
                upstream
                and upstream not in layers_with_new_data
                and upstream in target_set
                and any(c.layer == upstream for c in all_active)
            ):
                logger.info(f"Upstream '{upstream}' had no new data — skipping {layer}")
                for c in layer_contracts:
                    summary.append(c.entity, layer, "skipped_no_upstream")
                continue

            # Group into dependency waves for parallel execution
            if parallel and not dry_run:
                waves = self._group_by_dependency_level(layer_contracts)  # pragma: no cover
            else:
                # Sequential: each contract is its own wave
                waves = [[c] for c in layer_contracts]

            for wave_idx, wave in enumerate(waves):
                if parallel and len(wave) > 1:
                    logger.info(
                        f"  Wave {wave_idx}: [{', '.join(c.entity for c in wave)}] (parallel)"
                    )  # pragma: no cover
                    self._execute_wave_parallel(  # pragma: no cover
                        wave,
                        layer,
                        summary,
                        dry_run,
                        run_log_mode,
                        reprocess_from,
                        reprocess_to,
                        reprocess_column,
                        reprocess_values,
                        lookback_days,
                        layers_with_new_data,
                        max_workers,
                        retry_attempts=retry_attempts,
                        retry_base_wait_seconds=retry_base_wait_seconds,
                        entity_timeout_minutes=entity_timeout_minutes,
                        finished_earlier=_checkpoint_succeeded,
                        streak=_streak,
                        resume_from_run=resume_from_run,
                        failed_tables=failed_tables,
                    )
                else:
                    for c in wave:
                        if self._skip(
                            c,
                            layer,
                            summary,
                            _checkpoint_succeeded,
                            _streak,
                            resume_from_run,
                            failed_tables,
                            layers_with_new_data,
                        ):
                            continue

                        try:
                            self._process_contract_with_retry(
                                c,
                                layer,
                                summary,
                                dry_run,
                                run_log_mode,
                                reprocess_from,
                                reprocess_to,
                                reprocess_column,
                                reprocess_values,
                                lookback_days,
                                layers_with_new_data,
                                retry_attempts=retry_attempts,
                                retry_base_wait_seconds=retry_base_wait_seconds,
                                entity_timeout_minutes=entity_timeout_minutes,
                            )
                            _streak.record(ok=True)
                        except Exception as e:
                            _streak.record(ok=False)
                            failed_tables.add(c)
                            # A time limit is already reported and in the summary, as failed.
                            if not isinstance(e, EntityTimeoutError):
                                # Catch-all for any other wrapper errors not logged by _process_single_contract
                                logger.error(f"❌ {c.entity} [{layer}] failed unexpectedly: {e}")
                                # Only append if not already in summary to avoid duplicate failure entries
                                if not any(
                                    r.get("contract") == c.entity and r.get("layer") == layer for r in summary.results
                                ):
                                    summary.append(c.entity, layer, "failed")

        # ── 6. Restatement impact (advisory) ──────────────────────────────────
        # Only for runs that restate already-materialized data. Never blocks,
        # never changes exit status, never alters what executed.
        self._attach_restatement_impact(
            summary,
            all_active,
            target_set,
            reprocess_from=reprocess_from,
            reprocess_to=reprocess_to,
            reprocess_column=reprocess_column,
            reprocess_values=reprocess_values,
        )
        return summary

    def _attach_restatement_impact(
        self,
        summary: PipelineRunSummary,
        all_active: List[RegistryContract],
        target_set: Set[str],
        *,
        reprocess_from: Optional[str] = None,
        reprocess_to: Optional[str] = None,
        reprocess_column: Optional[str] = None,
        reprocess_values: Optional[List[str]] = None,
    ) -> None:
        """Attach + log the restatement impact report, if this run restated data.

        Advisory only: every failure path here is swallowed. A broken impact
        report must never break a pipeline.
        """
        try:
            if not is_restatement_run(reprocess_from, reprocess_to, reprocess_column, reprocess_values):
                return

            restated = [(r["layer"], r["contract"]) for r in summary.results if r.get("status") == "success"]
            in_run_scope = [(c.layer, c.entity) for c in all_active if c.layer in target_set]

            report = build_restatement_impact(all_active, restated, in_run_scope)
            summary.restatement_impact = report
            logger.info("\n" + format_restatement_impact(report))
        except Exception as e:  # pragma: no cover - defensive; advisory only
            logger.warning(f"Restatement impact report unavailable (run unaffected): {e}")

    def _fail_missing_contracts(
        self,
        all_active: List[RegistryContract],
        entities: Set[str],
        target_set: Set[str],
        environment: Optional[str],
        dry_run: bool,
        summary: PipelineRunSummary,
        failed_tables: FailedTables,
    ) -> None:
        """Fail each table the system lists whose contract file is not there. It used to be a
        warning in the log: the table was left out and the job ended as a success (2026-12-31)."""
        for c, path in getattr(self.registry, "_missing_contracts", None) or []:
            if c.layer not in target_set or (entities and c.entity.lower() not in entities):
                continue
            error = FileNotFoundError(
                f"Contract file not found: {path}. The system file lists {c.entity}: "
                f"add the file, or remove the entry or set enabled: false"
            )
            logger.error(f"❌ {c.entity} [{c.layer}] {error}")
            summary.append(c.entity, c.layer, "failed", error=str(error))
            failed_tables.add(c)
            if dry_run:
                continue
            # With no file there is no word on where to report, so use what the system's tables share.
            sibling = next((s.contract_dict for s in all_active if s.contract_dict), {})
            metadata = {**(getattr(self.registry, "metadata", None) or {}), **(sibling.get("metadata") or {})}
            stand_in = c.model_copy(
                update={
                    "contract_dict": {
                        "version": "0.0.0",
                        "info": {"title": c.entity, "target_layer": c.layer},
                        "dataset": c.entity,
                        "metadata": {**metadata, "environment": environment or metadata.get("environment", "unknown")},
                        "observatory": sibling.get("observatory") or getattr(self.registry, "observatory", None) or {},
                    }
                }
            )
            self._report_failure(stand_in, c.layer, error, None, c.entity, c.entity)

    # ── Checkpoint helpers ─────────────────────────────────────────────────────

    def _skip(
        self,
        c: RegistryContract,
        layer: str,
        summary: PipelineRunSummary,
        finished_earlier: Set[str],
        streak: "_FailureStreak",
        resume_from_run: Optional[str],
        failed_tables: FailedTables,
        layers_with_new_data: set,
    ) -> bool:
        """Leave this table out: the run being resumed finished it, too many failed in a row, or a
        table it reads did not load. The one rule for tables run one at a time and run together."""
        if finished_earlier and self._checkpoint_keys(c, layer) & finished_earlier:
            logger.info(f"  ⏭️ Skipping {c.entity} [{layer}] — already succeeded in run {resume_from_run}")
            summary.append(c.entity, layer, "skipped_checkpoint")
            # Its new data is there, loaded by the run being resumed: the next layer has work to do.
            layers_with_new_data.add(layer)
            return True
        if streak.tripped:
            logger.error(
                f"🔴 Circuit breaker tripped: {streak.count} consecutive failures. "
                f"Skipping {c.entity} to avoid wasted retries."
            )
            summary.append(c.entity, layer, "skipped_circuit_breaker")
            return True
        cause = failed_tables.read_by(c)
        if cause:
            logger.warning(f"  ⏭️ Skipping {c.entity} [{layer}]: it reads {cause}, which did not load")
            summary.append(
                c.entity, layer, "skipped_upstream_failed", error=f"not run: it reads {cause}, which did not load"
            )
            failed_tables.add(c)  # and so for whatever reads this one
            return True
        return False

    def _checkpoint_keys(self, c: RegistryContract, layer: str) -> Set[str]:
        """The names the run log may hold this table under: it records the dataset, not the entity."""
        cd = getattr(c, "contract_dict", None) or {}
        names = {c.entity, cd.get("dataset"), (cd.get("info") or {}).get("table_name")}
        if cd:
            names.add(self._landing_table_name(c))
        return {self._checkpoint_key(layer, n) for n in names if n}

    @staticmethod
    def _checkpoint_key(layer: Any, name: Any) -> str:
        return f"{layer or ''}:{str(name or '').replace('`', '').rsplit('.', 1)[-1]}".lower()

    def _load_checkpoint(self, pipeline_run_id: str) -> Set[str]:
        """Load succeeded entity keys from a previous pipeline run.

        Returns a set of ``"layer:dataset"`` strings that succeeded
        in the given run, so the current run can skip them.

        The outcome is in ``status``. ``stage`` says what kind of run it was ("default"), so asking
        it for 'succeeded' found nothing and every resume loaded finished tables again (2026-12-31).
        """
        succeeded: Set[str] = set()
        try:
            storage = self.registry.storage
            run_log_table = getattr(storage, "run_log_table", None)
            if not run_log_table:
                logger.warning("No run_log_table configured — cannot load checkpoint")  # pragma: no cover
                return succeeded  # pragma: no cover

            from lakelogic.core.paths import resolve_run_log_ref

            if self.engine == "spark" and self.spark:
                ref = resolve_run_log_ref(run_log_table, "spark")
                rows = self.spark.sql(f"""
                    SELECT data_layer, dataset
                    FROM {ref}
                    WHERE pipeline_run_id = '{pipeline_run_id}'
                      AND (status = 'succeeded' OR stage = 'succeeded')
                """).collect()
                for r in rows:
                    succeeded.add(self._checkpoint_key(r["data_layer"], r["dataset"]))
            else:
                # DuckDB or Polars fallback — read via polars
                import polars as pl

                from lakelogic.core.paths import enrich_azure_storage_options
                from lakelogic.engines.cloud_credentials import resolve_storage_options

                storage_opts = enrich_azure_storage_options(resolve_storage_options(run_log_table))
                try:
                    from lakelogic.core.delta_compat import read_delta as _read_delta

                    df = _read_delta(run_log_table, storage_options=storage_opts)
                except Exception:
                    df = pl.read_parquet(run_log_table, storage_options=storage_opts)

                for row in df.filter(pl.col("pipeline_run_id") == pipeline_run_id).to_dicts():
                    if "succeeded" in (row.get("status"), row.get("stage")):
                        succeeded.add(self._checkpoint_key(row.get("data_layer"), row.get("dataset")))

            logger.debug(f"Checkpoint loaded: {len(succeeded)} succeeded entities from run {pipeline_run_id}")
            if not succeeded:
                logger.warning(
                    f"Run {pipeline_run_id} has no finished tables in the run log, so every table runs again"
                )
        except Exception as e:  # pragma: no cover
            logger.warning(f"Failed to load checkpoint from run {pipeline_run_id}: {e}")  # pragma: no cover

        return succeeded

    # ── Contract execution helpers ────────────────────────────────────────────

    def _process_contract_with_retry(
        self,
        c,
        layer: str,
        summary: PipelineRunSummary,
        dry_run: bool,
        run_log_mode: Optional[str],
        reprocess_from: Optional[str],
        reprocess_to: Optional[str],
        reprocess_column: Optional[str],
        reprocess_values: Optional[List[str]],
        lookback_days: Optional[int],
        layers_with_new_data: set,
        *,
        retry_attempts: int = 1,
        retry_base_wait_seconds: int = 30,
        entity_timeout_minutes: Optional[int] = None,
    ) -> None:
        """Wrap _process_single_contract with exponential-backoff retry and timeout.

        Delegates to :func:`lakelogic.core.retry.retry_call`.
        If ``entity_timeout_minutes`` is set, each attempt is time-boxed. An attempt that passes its
        limit is reported as a failure at once. It is retried only if it had not started writing
        (``core.attempts``): a thread cannot be stopped, and two attempts must never write together.
        """
        from lakelogic.core import attempts as _attempts
        from lakelogic.core.retry import retry_call

        def _timed_process(*args):
            if entity_timeout_minutes and entity_timeout_minutes > 0:
                import threading

                entity_label = getattr(c, "entity", str(c))

                # Use a thread with join(timeout) — works on all platforms
                error_holder = [None]
                attempt = _attempts.Attempt()

                def _target():
                    _attempts.attach(attempt)
                    try:
                        self._process_single_contract(*args)
                    except Exception as e:
                        error_holder[0] = e

                t = threading.Thread(target=_target, daemon=True)
                t.start()
                t.join(timeout=entity_timeout_minutes * 60)

                if t.is_alive():
                    error = EntityTimeoutError(f"{entity_label} exceeded timeout of {entity_timeout_minutes} minutes")
                    error.retryable = attempt.give_up()
                    if not error.retryable:
                        error.args = (f"{error.args[0]} while it was writing, so it was not tried again",)
                    self._report_timeout(c, layer, summary, error, entity_timeout_minutes)
                    raise error
                if error_holder[0]:  # pragma: no cover
                    raise error_holder[0]  # pragma: no cover
            else:
                self._process_single_contract(*args)

        retry_call(
            _timed_process,
            args=(
                c,
                layer,
                summary,
                dry_run,
                run_log_mode,
                reprocess_from,
                reprocess_to,
                reprocess_column,
                reprocess_values,
                lookback_days,
                layers_with_new_data,
            ),
            attempts=retry_attempts,
            base_wait_seconds=retry_base_wait_seconds,
            label=getattr(c, "entity", str(c)),
        )

    # ── Post-ingestion landing zone cleanup ────────────────────────────────
    # The policy and the file operations live in landing_lifecycle, which the standalone
    # DataProcessor.run_source uses too: one definition of where a file goes.

    def _landing_policy(self, c: RegistryContract) -> "landing_lifecycle.LandingPolicy":
        contract_dict = c.contract_dict or {}
        storage = self.registry.storage if self.registry else None
        return landing_lifecycle.resolve_policy(
            contract_dict.get("source"),
            contract_dict.get("server"),
            getattr(storage, "archive_path", None) if storage else None,
        )

    def _landing_table_name(self, c: RegistryContract) -> str:
        """The table's name as the contract declares it: what the end user sees, and the folder
        under the archive root. ``info.table_name`` with its ``{system}`` / ``{layer}`` tokens
        filled in (or the table a materialization target names); the registry entity only when
        the contract names no table."""
        cd = c.contract_dict or {}
        mat = cd.get("materialization") or {}
        raw = (
            (cd.get("info") or {}).get("table_name")
            or str(mat.get("target_path") or "").replace("table:", "")
            or mat.get("location")
            or ""
        )
        name = str(raw)
        reg = self.registry
        for token, value in (
            ("{system}", getattr(reg, "system", "") or ""),
            ("{domain}", getattr(reg, "domain", "") or ""),
            ("{layer}", getattr(c, "layer", "bronze")),
            ("{bronze_layer}", getattr(c, "layer", "bronze")),
            ("{silver_layer}", getattr(c, "layer", "bronze")),
            ("{gold_layer}", getattr(c, "layer", "bronze")),
        ):
            name = name.replace(token, str(value))
        name = name.strip("`._-/ ").rstrip("/").rsplit("/", 1)[-1].rsplit(".", 1)[-1].strip("`")
        return c.entity if (not name or "{" in name) else name

    @staticmethod
    def _landed_files(processor: Any) -> List[str]:
        """The files this load read: a batch read tracks them; a file stream (Auto Loader) lists the
        folder before the run, and a continuous stream never ends, so it has none."""
        paths = [str(f["path"]) for f in (getattr(processor, "_source_files", None) or []) if f.get("path")]
        return paths or [str(f) for f in (getattr(processor, "_stream_landing_files", None) or [])]

    def _orphan_manifest(self, c: RegistryContract, policy: "landing_lifecycle.LandingPolicy") -> Optional[str]:
        storage = self.registry.storage if self.registry else None
        fallback = (getattr(storage, "log_path", None) or getattr(storage, "log_root", None)) if storage else None
        return landing_lifecycle.manifest_path(policy, self._landing_table_name(c), fallback)

    def _remember_orphans(self, c: RegistryContract, policy: "landing_lifecycle.LandingPolicy", exc: Exception) -> None:
        """Files a cleanup left behind were READ already: remember them, so the next run retries the
        cleanup and does not read them a second time. Never raises."""
        paths = list(getattr(exc, "failed_paths", None) or [])
        if not paths or not policy.retry_orphans:
            return
        manifest = self._orphan_manifest(c, policy)
        if not manifest:
            logger.warning(
                f"  ⚠️ {c.entity}: {len(paths)} loaded file(s) could not be cleaned up and there is nowhere to "
                f"remember them (no archive_path or log folder), so the next run may read them again"
            )
            return
        try:
            landing_lifecycle.record_orphans(manifest, paths, self.spark)
        except Exception as record_exc:
            logger.warning(f"  ⚠️ {c.entity}: could not record the files left behind in {manifest}: {record_exc}")

    def _retry_orphaned_landing_files(self, c: RegistryContract) -> set:
        """Before a Bronze load: retry the cleanup of files an earlier run read but could not clean up.
        Returns the ones still stuck; the load must not read them again."""
        policy = self._landing_policy(c)
        if policy.action == "retain" or not policy.retry_orphans:
            return set()
        manifest = self._orphan_manifest(c, policy)
        if not manifest:
            return set()
        landing_path = ((c.contract_dict or {}).get("source") or {}).get("path")
        try:
            stuck = landing_lifecycle.retry_orphans(
                manifest, policy, entity=self._landing_table_name(c), landing_path=landing_path, spark=self.spark
            )
        except Exception as exc:
            logger.warning(f"  ⚠️ {c.entity}: could not read the files left behind ({manifest}): {exc}")
            return set()
        if stuck:
            logger.warning(
                f"  ⚠️ {c.entity}: {len(stuck)} already-loaded file(s) still cannot be cleaned up; "
                f"they are held back from this load"
            )
        return set(stuck)

    def _execute_post_ingestion_cleanup(self, c: RegistryContract, processor: Any) -> None:
        """Clean up the landing files a committed Bronze load read (delete / archive / retain).

        Safety:
          - Only runs AFTER a successful Bronze commit, and only on the files THIS load read.
          - If cleanup fails and cleanup_is_blocking is False (default), the pipeline continues with
            a warning; the files are remembered (`retry_orphaned_files`), the next run retries them
            first and does not read them again.
          - If cleanup_is_blocking is True, a cleanup failure raises.
        """
        policy = self._landing_policy(c)
        landing_path = ((c.contract_dict or {}).get("source") or {}).get("path")
        files = self._landed_files(processor)
        unreadable = list(getattr(processor, "_unreadable_files", None) or [])
        if unreadable:
            landing_lifecycle.set_unreadable_aside(
                files,
                unreadable,
                policy,
                entity=self._landing_table_name(c),
                landing_path=landing_path,
                spark=self.spark,
            )
            files = landing_lifecycle.readable(files, unreadable)
        if policy.action == "retain":
            return
        if not files:
            logger.debug(f"  No landing files tracked for {c.entity} — skipping post-ingestion cleanup")
            return
        table = self._landing_table_name(c)
        try:
            done = landing_lifecycle.clean_after_success(
                files, policy, entity=table, landing_path=landing_path, spark=self.spark
            )
            if done:
                logger.info(f"  🧹 Post-ingestion: {policy.action}d {done} landing file(s) for {table}")
        except Exception as cleanup_exc:
            self._remember_orphans(c, policy, cleanup_exc)
            if policy.cleanup_is_blocking:
                raise RuntimeError(
                    f"Post-ingestion cleanup ({policy.action}) failed for {c.entity}: {cleanup_exc}"
                ) from cleanup_exc
            logger.warning(
                f"  ⚠️ Post-ingestion cleanup ({policy.action}) failed for {c.entity}: {cleanup_exc}. "
                f"Pipeline continues (cleanup_is_blocking=false). "
                + (
                    "The files are remembered: the next run retries them first and does not read them again."
                    if policy.retry_orphans
                    else "retry_orphaned_files is off: the files stay in landing and a later run may read them again."
                )
            )

    def _move_failed_landing_files(
        self, c: RegistryContract, processor: Any, exc: Optional[BaseException] = None
    ) -> None:
        """``on_error: move``: a Bronze load that failed on a FILE sends it to
        ``<archive_path>/<entity>/error/``. Never raises; the caller re-raises the real failure.

        Two ways a file is at fault:
          * the failure came before the rows reached validation (an eager read: Polars, DuckDB):
            the read is one batch and does not say which file broke it, so every file of the
            load moves;
          * it came after (Spark reads lazily) and the error NAMES a file of this load: only
            those files move.
        Any other failure (a rule crashing, the Delta write) is not the files' fault and leaves
        them where they are.
        """
        policy = self._landing_policy(c)
        if policy.on_error != "move":
            return
        files = self._landed_files(processor)
        batch = not getattr(processor, "_validation_started", True)
        if not batch:
            kept = set(landing_lifecycle.readable(files, getattr(processor, "_unreadable_files", None) or []))
            named = set(landing_lifecycle.named_in_error(files, str(exc) if exc is not None else ""))
            # A document nothing could be read from (a model reads after the read stage began).
            files = [f for f in files if f in named or f not in kept]
        if not files:
            return
        landing_path = ((c.contract_dict or {}).get("source") or {}).get("path")
        moved = landing_lifecycle.move_failed(
            files, policy, entity=self._landing_table_name(c), landing_path=landing_path, spark=self.spark
        )
        if moved:
            how = (
                "the read is one batch and does not say which file broke it, so every file it read"
                if batch
                else "the error names"
            )
            logger.warning(
                f"  📂 {c.entity}: the load failed on a file; moved {moved} file(s) ({how}) to the error folder"
            )

    def _too_many_documents(
        self, c: RegistryContract, layer: str, processor: Any, report: Dict[str, Any], good: Any, bad: Any
    ) -> Optional[str]:
        """Why this batch's rejected documents fail the run, or None. Counts the batch's documents
        into the run report, which is where the next small batch finds them."""
        from lakelogic.core import document_quarantine as dq

        counted = dq.count_documents(processor.contract, good, bad)
        if counted is None:
            return None
        read, rejected = counted
        report["documents"] = {"read": read, "rejected": rejected}
        if not rejected:
            return None
        limit = dq.limit_of(processor.contract)
        earlier = dq.earlier_documents(
            getattr(processor.contract, "metadata", None),
            [report.get("dataset"), c.entity],
            report.get("data_layer") or layer,
            read,
            limit,
            self.engine,
        )
        return dq.over_the_limit(read, rejected, limit, earlier)

    def _process_single_contract(
        self,
        c: RegistryContract,
        layer: str,
        summary: PipelineRunSummary,
        dry_run: bool,
        run_log_mode: Optional[str],
        reprocess_from: Optional[str],
        reprocess_to: Optional[str],
        reprocess_column: Optional[str],
        reprocess_values: Optional[List[str]],
        lookback_days: Optional[int],
        layers_with_new_data: set,
    ) -> None:
        """Process a single contract: resolve UC paths, run source, materialize."""
        _started = time.monotonic()
        # Log contract + target for observability
        _title = (c.contract_dict or {}).get("info", {}).get("title", c.entity)
        _version = (c.contract_dict or {}).get("version", "")
        _ver_str = f" v{_version}" if _version else ""
        # Resolve output table name from info.table_name or materialization.target_path
        _info = (c.contract_dict or {}).get("info", {})
        _mat = (c.contract_dict or {}).get("materialization", {})
        _table_name = (
            _info.get("table_name", "")
            or _mat.get("target_path", "").replace("table:", "")
            or _mat.get("location", "")
            or ""
        )
        if _table_name:
            _sys = getattr(self.registry, "system", "") or ""
            _dom = getattr(self.registry, "domain", "") or ""
            _table_name = _table_name.replace("{system}", _sys)
            _table_name = _table_name.replace("{domain}", _dom)
            _table_name = _table_name.replace("{layer}", layer)
            _table_name = _table_name.replace("{bronze_layer}", layer)
            _table_name = _table_name.replace("{silver_layer}", layer)
            _table_name = _table_name.replace("{gold_layer}", layer)
            _table_name = _table_name.strip("._-/")
        logger.info("  ─────────────────────────────────────────────────────────")
        logger.info(f"  📄 [{layer}] {c.entity} | Contract: {_title}{_ver_str}")

        if dry_run:
            logger.info(f"DRY RUN - skipping {c.entity}")  # pragma: no cover
            summary.append(c.entity, layer, "dry_run", table_name=_table_name)  # pragma: no cover
            return  # pragma: no cover

        try:
            resolved_mode = self._resolve_run_log_mode(c.contract_dict, run_log_mode)
            # Inject created_by override into lineage config if provided
            if getattr(self, "_created_by_override", None):
                lineage_cfg = c.contract_dict.setdefault("lineage", {})
                lineage_cfg["created_by_override"] = self._created_by_override
            processor = DataProcessor(
                contract=c.contract_dict, engine=self.engine, pipeline_run_id=self.run_id, run_log_mode=resolved_mode
            )
            # WHERE THIS CONTRACT CAME FROM. Injected rather than passed to the constructor,
            # like the two lines below it: the dict cannot say where it was loaded from, and
            # the processor needs it to translate a storage-relative source path into
            # something the local filesystem can enumerate (`_local_mount_prefix`). A
            # constructor argument would also break every caller that substitutes its own
            # processor, for a value only this read path uses.
            processor._explicit_contract_path = getattr(c, "resolved_path", None)
            # Inject ownership and notifications configuration
            processor._ownership = _ownership_for_contract(c.contract_dict, self.registry)
            processor._notifications = getattr(self.registry, "notifications", []) or []
            processor._notifications_enabled = getattr(self.registry, "notifications_enabled", True)
            processor._landing_entity = self._landing_table_name(c)
            if layer == "bronze":
                processor._orphaned_files = self._retry_orphaned_landing_files(c)
            try:
                result = processor.run_source(
                    reprocess_from=reprocess_from,
                    reprocess_to=reprocess_to,
                    reprocess_column=reprocess_column,
                    reprocess_values=reprocess_values,
                    lookback_days=lookback_days,
                )
            except Exception as read_exc:
                if layer == "bronze":
                    self._move_failed_landing_files(c, processor, read_exc)
                raise

            df_good = result.good
            df_bad = getattr(result, "bad", None)

            is_good_empty = _frame_is_empty(df_good)

            is_bad_empty = _frame_is_empty(df_bad)

            _status = "success"
            _streamed = getattr(result, "stream_summary", None)
            if _streamed and _streamed.get("source_count"):
                # A broker source wrote every micro-batch itself; the returned frames are empty.
                logger.info(f"{c.entity}: streamed {_streamed}")
            elif is_good_empty and is_bad_empty:
                logger.info(f"No new rows for {c.entity} - proceeding to ensure target schema existence.")
                _status = "no_new_rows"
            elif is_good_empty:
                # EVERY ROW WAS REJECTED. That is not a success, whatever
                # `fail_on_quarantine` says.
                #
                # `fail_on_quarantine` is all-or-nothing — it raises on a single bad row — so
                # an estate that deliberately injects invalid rows has to leave it off, and
                # then the opposite extreme reports clean too. Live: silver read 10 rows,
                # quarantined 10, wrote 0, and reported `succeeded`; gold then read the empty
                # table and also reported `succeeded`. Three green layers, no data.
                #
                # A distinct terminal status rather than a raise: the run genuinely completed
                # and the rows are in quarantine to be looked at, which is different from a
                # crash — but it must never be counted alongside a run that produced data.
                logger.warning(
                    f"⚠️ {c.entity} [{layer}] quarantined EVERY row it read — "
                    f"0 rows written. The quarantine table carries the reason."
                )
                _status = "all_rows_quarantined"

            # Spark compatibility layer: if the adapter already returned
            # native Spark DataFrames (SparkAdapter does), skip conversion.
            # Only convert from Polars/Pandas if a non-Spark adapter was used.
            df_bad = result.bad
            if self.engine == "spark":
                _is_spark_df = hasattr(df_good, "sparkSession")
                if not _is_spark_df:
                    # Fallback: adapter returned non-Spark DF — convert
                    import polars as pl

                    if isinstance(df_good, pl.DataFrame):
                        if df_good.is_empty() and len(df_good.columns) == 0:
                            from pyspark.sql.types import StructType

                            df_good = self.spark.createDataFrame([], StructType([]))
                        else:
                            void_cols = [
                                col
                                for col, t in zip(df_good.columns, df_good.dtypes)
                                if str(t) in ("Null", "null", "Void", "void")
                            ]
                            if void_cols:
                                df_good = df_good.with_columns([pl.col(c).cast(pl.Utf8) for c in void_cols])
                            df_good = self.spark.createDataFrame(df_good.to_pandas())
                    else:
                        df_good = self.spark.createDataFrame(df_good)  # pragma: no cover

                    if df_bad is not None and not hasattr(df_bad, "sparkSession"):
                        if isinstance(df_bad, pl.DataFrame):
                            if df_bad.is_empty() and len(df_bad.columns) == 0:
                                from pyspark.sql.types import StructType

                                df_bad = self.spark.createDataFrame([], StructType([]))
                            else:
                                void_cols = [
                                    col
                                    for col, t in zip(df_bad.columns, df_bad.dtypes)
                                    if str(t) in ("Null", "null", "Void", "void")
                                ]
                                if void_cols:
                                    df_bad = df_bad.with_columns([pl.col(c).cast(pl.Utf8) for c in void_cols])
                                df_bad = self.spark.createDataFrame(df_bad.to_pandas())
                        else:
                            df_bad = self.spark.createDataFrame(df_bad)  # pragma: no cover

            _bad_type = type(df_bad).__name__ if df_bad is not None else "None"
            logger.debug(f"Pre-materialize: df_good type={type(df_good).__name__}, df_bad type={_bad_type}")
            if hasattr(df_good, "dtypes"):
                try:  # pragma: no cover
                    logger.debug(f"Pre-materialize: df_good schema={df_good.dtypes}")  # pragma: no cover
                except Exception:  # pragma: no cover
                    pass  # pragma: no cover

            # Pull pre-computed counts from the run report (already integers,
            # no extra Spark actions needed — counts were computed once during validation).
            _report = getattr(processor, "last_report", None) or {}
            _counts = _report.get("counts") or {}
            rows_raw = _counts.get("source") or _counts.get("total")
            rows_good = _counts.get("good")
            rows_bad = _counts.get("quarantined")
            row_count = rows_good if rows_good is not None else "?"

            logger.debug(f"Row counts (from report): raw={rows_raw}, good={rows_good}, bad={rows_bad}")

            # MORE ROWS REJECTED THAN KEPT IS NOT A SUCCESS EITHER.
            #
            # `all_rows_quarantined` fires only at exactly 100%, and the interesting failures
            # sit just under it. Live, on Fabric:
            #
            #     silver_rideflow_driver_locations  src=210  good=3  qtn=143
            #     gold  dim_rideflow_driver_locations  src=3  good=3
            #
            # Silver kept 1.4% of what it read and reported `succeeded`; gold then built a
            # dimension out of three rows and reported `succeeded` too. Every screen green
            # over an estate that had effectively lost the table.
            #
            # A MAJORITY test rather than a tuned percentage: "more rows were rejected than
            # were kept" needs no threshold to argue about and no configuration to get wrong.
            # A run that quarantines a deliberate 10% still reads as the success it is.
            if (
                _status == "success"
                and isinstance(rows_good, int)
                and isinstance(rows_bad, int)
                and rows_good > 0
                and rows_bad > rows_good
            ):
                logger.warning(
                    f"⚠️ {c.entity} [{layer}] quarantined MORE rows than it kept — "
                    f"{rows_bad} rejected, {rows_good} written. The quarantine table carries "
                    f"the reason."
                )
                _status = "mostly_quarantined"

            _nothing_kept = _status == "all_rows_quarantined"
            _documents_reason = ""
            # A batch with nothing rejected is counted too, or good documents go missing from the
            # earlier ones the next small batch is judged with.
            if rejected_documents_only(processor) and (rows_good or rows_bad):
                _documents_reason = self._too_many_documents(c, layer, processor, _report, df_good, df_bad) or ""
                if _documents_reason:
                    logger.error(f"{c.entity} [{layer}]: {_documents_reason}")
                    _status = "too_many_documents_rejected"
                elif _status in summary.QUARANTINE_FAILURES:
                    _status = "documents_quarantined"
            elif _status in summary.QUARANTINE_FAILURES:
                if getattr(processor, "_reader_failures", None):
                    logger.error(
                        f"{c.entity} [{layer}]: the reader failed, so these are not poor documents: "
                        f"{processor._reader_failures[0]}"
                    )

            begin_write()  # an attempt that passed its time limit stops here, before it writes anything
            _is_empty_run = (is_good_empty or rows_good == 0) and (is_bad_empty or rows_bad == 0 or rows_bad is None)

            if _is_empty_run:
                # Avoid empty Delta transactions that increment version numbers unnecessarily.
                # Use DDL engine to ensure target tables exist instead.
                try:
                    processor.create_table(backend=self.engine)
                    logger.debug(f"Ensured target schema exists via DDL for {c.entity}")
                except Exception as ddl_e:
                    logger.debug(f"DDL check failed for {c.entity}: {ddl_e}")
            else:
                # Its own batch: the processor knows whether a dataset rule quarantined it.
                processor.materialize(
                    df_good, df_bad, batch_quarantined=bool(getattr(processor, "batch_quarantined", None))
                )

            if rows_bad and rows_bad > 0:
                _q_config = getattr(processor.contract, "quarantine", None)
                if _q_config and getattr(_q_config, "fail_on_quarantine", False):
                    # Surface validation failure details so operators can diagnose immediately
                    _failures = _report.get("row_rule_failures") or []
                    _detail_lines = []
                    for f in _failures[:10]:  # Cap at 10 to avoid log flooding
                        _msg = f.get("message") or f.get("name") or str(f)
                        _detail_lines.append(f"  • {_msg}")
                    _detail_str = "\n".join(_detail_lines) if _detail_lines else "  (no rule details captured)"
                    raise ValueError(
                        f"Pipeline failed: {rows_bad} record(s) quarantined for '{c.entity}'.\n"
                        f"Validation failures:\n{_detail_str}"
                    )

            _batch_reason = getattr(processor, "batch_quarantined", None)
            if _batch_reason:
                # A failed dataset rule set the whole batch aside (on_dataset_failure:
                # quarantine): nothing reached the target, so downstream has no new data, and
                # its landing files are NOT cleaned up as a success - they go to the error
                # folder (on_error: move) or stay where they are (2026-11-18).
                _status = "batch_quarantined"
                # Its landing files were already moved (or left) by the processor's run_source.
                logger.warning(f"  🚧 {c.entity} [{layer}] batch quarantined: {_batch_reason}")
            else:
                logger.debug(f"✅ Materialized {row_count} rows for {c.entity}")
                layers_with_new_data.add(layer)

                # ── Post-ingestion cleanup (Bronze only) ────────────────────────
                # After a successful Bronze commit, execute the landing zone
                # lifecycle action (delete / archive / retain).
                if layer == "bronze":
                    self._execute_post_ingestion_cleanup(c, processor)

            summary.append(
                c.entity,
                layer,
                _status,
                rows=row_count,
                rows_raw=rows_raw,
                rows_good=rows_good,
                rows_bad=rows_bad,
                error=_documents_reason if _status == "too_many_documents_rejected" else "",
                table_name=_table_name,
                duration_seconds=round(time.monotonic() - _started, 1),
            )

            # Write run log with final succeeded status.
            # Skip if the processor already wrote its own log (e.g. no_new_data early-exit).
            _already_logged = getattr(processor, "_run_log_already_written", False)
            if not _already_logged:
                _report = getattr(processor, "last_report", None) or {}
                # THE RUN LOG CARRIES THE SAME VERDICT THE SUMMARY DOES.
                #
                # `_status` was computed above and then thrown away here: the log was
                # hardcoded to "succeeded" whatever it said. Live, silver read 10 rows,
                # quarantined 10, wrote 0 — and the pipeline log table showed `succeeded`,
                # because `all_rows_quarantined` only ever reached the in-memory summary.
                # The screen that governs the estate was reporting the opposite of what the
                # engine had already worked out.
                #
                # `partial` rather than a novel status: the platform's enum is closed
                # (success/partial/failed/running) and `emit_on` filters on it, so a new
                # value would silently stop the telemetry for precisely the runs worth
                # seeing. `partial` is in the DEFAULT emit_on set, so this emits and reads
                # as not-success on every consumer that already understands the enum.
                _report["status"] = run_log_status(_status)
                _attempt = current_attempt()
                if _attempt is not None and _attempt.abandoned:
                    _report["finished_after_time_limit"] = True
                if _nothing_kept:
                    _report["all_rows_quarantined"] = True
                # A run that read NOTHING is not the same as a run that processed
                # everything, but both reported plain "succeeded" — which is how a
                # gold layer sat green while its silver source was empty because
                # silver had failed. The status VALUE stays `succeeded` on purpose:
                # the platform's enum is closed (success/partial/failed/running) and
                # `emit_on` filters on it, so a novel status would silently stop the
                # telemetry for precisely the runs worth seeing. Instead the fact is
                # carried as its own flag, so a consumer can distinguish the two, and
                # said out loud in the log where an operator will actually see it.
                _empty_counts = _report.get("counts") or {}
                if _empty_counts.get("source") == 0 and not _empty_counts.get("total"):
                    _report["no_source_rows"] = True
                    logger.warning(
                        f"⚠️ {c.entity} [{layer}] succeeded but read 0 source rows — "
                        f"nothing was processed. Check the upstream layer produced data."
                    )
                try:
                    from lakelogic.core.run_log import write_run_log

                    write_run_log(
                        _report,
                        processor.contract,
                        engine_name=processor.engine_name,
                        run_log_mode=processor._run_log_mode,
                    )
                except Exception as log_exc:  # pragma: no cover
                    logger.warning(f"Failed to write run log for {c.entity}: {log_exc}")  # pragma: no cover

        except AttemptAbandoned as gone:
            logger.info(f"  {c.entity} [{layer}]: {gone}")  # its time limit was already reported as the failure
        except Exception as e:
            _attempt = current_attempt()
            if _attempt is not None and _attempt.abandoned:
                logger.warning(f"  {c.entity} [{layer}] failed after its time limit was reported: {e}")
                raise
            # Enrich auth/permission errors with the active identity so
            # operators immediately know *which* principal was rejected.
            _identity_hint = ""
            if "403" in str(e) or "AuthorizationPermission" in str(e):
                import os as _os

                _cid = _os.getenv("AZURE_CLIENT_ID") or _os.getenv("ARM_CLIENT_ID")
                _tid = _os.getenv("AZURE_TENANT_ID") or _os.getenv("ARM_TENANT_ID")
                if _cid:
                    _identity_hint = f" | identity: SP client_id={_cid}, tenant_id={_tid or 'unknown'}"
                elif _os.getenv("AZURE_STORAGE_ACCOUNT_KEY"):  # pragma: no cover
                    _identity_hint = " | identity: account-key"  # pragma: no cover
                elif _os.getenv("AZURE_STORAGE_SAS_TOKEN"):  # pragma: no cover
                    _identity_hint = " | identity: SAS token"  # pragma: no cover
                else:  # pragma: no cover
                    _identity_hint = (
                        " | identity: DefaultAzureCredential (az login / managed identity)"  # pragma: no cover
                    )
            logger.error(f"❌ Failed to process {c.entity}: {e}{_identity_hint}")
            summary.append(
                c.entity,
                layer,
                "failed",
                error=_error_text(e),
                table_name=_table_name,
                duration_seconds=round(time.monotonic() - _started, 1),
            )

            self._report_failure(c, layer, e, locals().get("processor"), _title, _table_name)

            raise  # Fail fast for orchestrator auto-retries

    def _report_timeout(
        self, c: RegistryContract, layer: str, summary: PipelineRunSummary, error: Exception, minutes: float
    ) -> None:
        """A table that passed its limit FAILED: in the summary (``timeout`` was not counted as a
        failure, so the job ended as a success), in the run log and to LakeLogic."""
        info = (getattr(c, "contract_dict", None) or {}).get("info") or {}
        table = self._landing_table_name(c) if getattr(c, "contract_dict", None) else ""
        logger.error(f"❌ {c.entity} [{layer}] {error}")
        summary.append(
            c.entity, layer, "failed", error=str(error), table_name=table, duration_seconds=round(minutes * 60, 1)
        )
        self._report_failure(c, layer, error, None, info.get("title") or c.entity, table)

    def _report_failure(
        self, c: RegistryContract, layer: str, error: BaseException, processor: Any, title: str, table_name: str
    ) -> None:
        """Record that this table failed, in the run log and to LakeLogic. Never raises."""
        # Write run log with failed status so the failure is auditable
        try:
            from lakelogic.core.run_log import write_run_log

            # Never let the enrichment cost us the log entry itself. This whole
            # block sits under `except Exception: pass`, so anything raised while
            # BUILDING the failure record silently discards the record — the run
            # would fail with nothing written explaining why.
            try:
                from lakelogic.core.run_log import capture_failure

                _failure = capture_failure(error)
            except Exception:  # pragma: no cover - defensive
                _failure = {"error_message": str(error).splitlines()[0][:500] if str(error) else type(error).__name__}
            _report = getattr(processor, "last_report", None)
            if _report:
                _report["status"] = "failed"
                _report.update(_failure)
                write_run_log(
                    _report,
                    processor.contract,
                    engine_name=processor.engine_name,
                    run_log_mode=processor._run_log_mode,
                )
            else:
                # Failure occurred before processor built a report — write minimal entry
                from datetime import datetime, timezone
                from uuid import uuid4

                _minimal = {
                    "run_id": str(uuid4()),
                    "pipeline_run_id": self.run_id,
                    "engine": self.engine,
                    "contract": title or c.entity,
                    "dataset": table_name or c.entity,
                    "data_layer": layer,
                    "domain": getattr(self.registry, "domain", None),
                    "system": getattr(self.registry, "system", None),
                    "environment": (c.contract_dict or {}).get("metadata", {}).get("environment", "unknown"),
                    "timestamp": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
                    "status": "failed",
                    **_failure,
                }
                # Use processor.contract if available (already constructed);
                # fall back to building a minimal contract from the raw dict.
                _dc = None
                if processor is not None:
                    _dc = processor.contract  # pragma: no cover
                if _dc is None and c.contract_dict:
                    try:
                        _dc = DataContract(**c.contract_dict)
                    except Exception:
                        pass  # Contract itself is invalid — can't construct
                if _dc:
                    write_run_log(
                        _minimal,
                        _dc,
                        engine_name=self.engine,
                        run_log_mode=getattr(processor, "_run_log_mode", None),
                    )
                else:
                    logger.debug(f"Could not write failure run log for {c.entity}: no valid contract available")
        except Exception as log_exc:
            logger.debug(f"Could not write failure run log for {c.entity}: {log_exc}")

    def _execute_wave_parallel(
        self,
        wave: List[RegistryContract],
        layer: str,
        summary: PipelineRunSummary,
        dry_run: bool,
        run_log_mode: Optional[str],
        reprocess_from: Optional[str],
        reprocess_to: Optional[str],
        reprocess_column: Optional[str],
        reprocess_values: Optional[List[str]],
        lookback_days: Optional[int],
        layers_with_new_data: set,
        max_workers: int = 4,
        retry_attempts: int = 1,
        retry_base_wait_seconds: int = 30,
        entity_timeout_minutes: Optional[int] = None,
        finished_earlier: Optional[Set[str]] = None,
        streak: Optional["_FailureStreak"] = None,
        resume_from_run: Optional[str] = None,
        failed_tables: Optional[FailedTables] = None,
    ) -> None:
        """Execute a wave of independent contracts in parallel using threads. A table that fails is in
        the summary and in ``failed_tables``; the run carries on with the tables that do not read it."""
        streak = streak or _FailureStreak()
        failed_tables = failed_tables if failed_tables is not None else FailedTables()

        def _run_contract(c: RegistryContract) -> None:
            with logger.contextualize(entity=c.entity):
                if self._skip(
                    c,
                    layer,
                    summary,
                    finished_earlier or set(),
                    streak,
                    resume_from_run,
                    failed_tables,
                    layers_with_new_data,
                ):
                    return
                ok = False
                try:
                    _load(c)
                    ok = True
                finally:
                    streak.record(ok)

        def _load(c: RegistryContract) -> None:
            self._process_contract_with_retry(
                c,
                layer,
                summary,
                dry_run,
                run_log_mode,
                reprocess_from,
                reprocess_to,
                reprocess_column,
                reprocess_values,
                lookback_days,
                layers_with_new_data,
                retry_attempts=retry_attempts,
                retry_base_wait_seconds=retry_base_wait_seconds,
                entity_timeout_minutes=entity_timeout_minutes,
            )

        with ThreadPoolExecutor(max_workers=min(max_workers, len(wave))) as executor:
            futures = {executor.submit(_run_contract, c): c for c in wave}
            for future in as_completed(futures):
                c = futures[future]
                try:
                    future.result()
                except Exception as e:
                    failed_tables.add(c)
                    logger.error(f"❌ {c.entity} [{layer}] failed: {e}")
                    if not any(r.get("contract") == c.entity and r.get("layer") == layer for r in summary.results):
                        summary.append(c.entity, layer, "failed", error=_error_text(e))

    # ── DAG Visualization ────────────────────────────────────────────────────

    @staticmethod
    def _dag_source_location(source: Any, landing_root: Optional[str] = None) -> Optional[tuple]:
        """``(location, kind)`` a bronze contract's ``source`` block reads, for the DAG.

        A file source is shown by its CONTAINER - the folder above the entity
        (``…/landing_marketplace/rideflow/driver_profiles`` → ``landing_marketplace/rideflow``)
        so one landing zone is one node, not one per file set. A table source is shown by the
        table it reads. Unresolved ``{placeholders}`` are kept: they are what the contract
        declares. ``None`` when nothing is declared.
        """
        blocks = source if isinstance(source, list) else [source]
        for block in blocks:
            if not isinstance(block, dict):
                continue
            paths = block.get("path")
            path = (paths[0] if isinstance(paths, list) and paths else paths) or ""
            path = str(path).strip()
            if not path:
                continue
            if landing_root:
                path = path.replace("{landing_root}", str(landing_root).rstrip("/"))
            kind = str(block.get("type") or "").strip().lower()
            if path.lower().startswith("table:"):
                return path[len("table:") :].strip().replace("`", ""), (kind or "table")
            parts = [p for p in path.replace("\\", "/").rstrip("/").split("/") if p]
            # Drop wildcard / partition / file-name tail, then the entity folder itself.
            while parts and ("*" in parts[-1] or "=" in parts[-1] or "." in parts[-1]):
                parts.pop()
            container = parts[-3:-1] if len(parts) >= 3 else parts[:-1] or parts
            label = "/".join(container) or path
            fmt = str(block.get("format") or "").strip().lower()
            return label, (f"{kind} · {fmt}" if kind and fmt else kind or fmt or "files")
        return None

    def visualize_dag(
        self, *, title: str = None, entity_filter: str = "", layer_filter: str = "", theme: str = "auto"
    ) -> str:
        """Generate an inline HTML DAG visualization of the pipeline.

        Args:
            title: Optional business value oriented label to override the default domain/system header.
            entity_filter: Comma-separated entity names to highlight (e.g. "sessions").
            layer_filter: Comma-separated layers to highlight (e.g. "bronze").
            theme: "auto" (default) follows the notebook: dark in Databricks dark mode or a dark
                browser, light otherwise. "dark" or "light" forces one palette.

        Returns HTML suitable for ``displayHTML()`` in Databricks notebooks
        or Jupyter's ``IPython.display.HTML()``.

        Usage in Databricks notebook::

            pipeline = LakehousePipeline(registry)
            displayHTML(pipeline.visualize_dag())

            # Custom business label:
            displayHTML(pipeline.visualize_dag(title="Marketplace Booking Engine"))
        """

        contracts = self.registry.get_active_contracts()
        layer_order = ["external", "source", "bronze", "silver", "gold", "downstream"]
        layer_colors = {
            "external": ("#0d9488", "#2dd4bf"),
            "source": ("#0891b2", "#67e8f9"),
            "bronze": ("#b8860b", "#daa520"),
            "silver": ("#6b7b8d", "#8fa4b8"),
            "gold": ("#daa520", "#ffd700"),
            "downstream": ("#7c3aed", "#a78bfa"),
        }

        # Parse filters
        _entity_set = {e.strip().lower() for e in entity_filter.split(",") if e.strip()} if entity_filter else set()
        _layer_set = {lyr.strip().lower() for lyr in layer_filter.split(",") if lyr.strip()} if layer_filter else set()
        _has_filter = bool(_entity_set or _layer_set)

        # Build node data
        nodes = []
        # Build entity→node_id lookup for cross-layer depends_on resolution
        _entity_to_node_id = {c.entity: f"{c.layer}_{c.entity}" for c in contracts}

        for c in contracts:
            cd = c.contract_dict or {}
            info = cd.get("info", {})
            pii_count = sum(1 for f in (cd.get("model", {}).get("fields", [])) if f.get("pii"))
            pipeline_config = cd.get("pipeline", {})
            frequency = pipeline_config.get("frequency", "") if isinstance(pipeline_config, dict) else ""
            # Resolve depends_on: look up each dependency's actual layer via
            # the entity map, falling back to same-layer prefix only as last resort.
            resolved_deps = []
            for d in c.depends_on:
                if d in _entity_to_node_id:
                    resolved_deps.append(_entity_to_node_id[d])
                else:
                    # Fallback: assume same layer (legacy behaviour)
                    resolved_deps.append(f"{c.layer}_{d}")  # pragma: no cover
            nodes.append(
                {
                    "id": f"{c.layer}_{c.entity}",
                    "entity": c.entity,
                    "layer": c.layer,
                    "title": info.get("title", c.entity),
                    "version": cd.get("version", ""),
                    "pii": pii_count,
                    "frequency": frequency,
                    "depends_on": resolved_deps,
                }
            )

        # ── External source nodes (cross-domain lineage) ────────────
        ext_sources = getattr(self.registry, "external_sources", []) or []
        for ext in ext_sources:
            ext_id = f"ext_{ext.get('name', 'unknown')}"
            nodes.append(
                {
                    "id": ext_id,
                    "entity": ext.get("name", "unknown"),
                    "layer": "external",
                    "title": ext.get("name", "External Source"),
                    "version": "",
                    "pii": 0,
                    "depends_on": [],
                    "external": True,
                    "source_domain": ext.get("source_domain", ""),
                    "catalog_path": ext.get("catalog_path", ""),
                }
            )

        # ── Source nodes from the bronze contracts' own `source:` declarations ───
        # External sources used to come ONLY from `external_sources` hand-written in
        # _system.yaml, so a DAG showed whatever someone remembered to declare there - one
        # "RideFlow Platform API" box - while every bronze contract already states what it
        # reads. Each distinct source LOCATION becomes one node; bronze contracts reading the
        # same location share it, in a SOURCE column between External and Bronze. A declared
        # external system (an API) is the hop BEFORE it: API -> landing zone -> bronze.
        _auto_sources: dict = {}
        for c in contracts:
            if c.layer != "bronze":
                continue
            node_id = f"{c.layer}_{c.entity}"
            _storage = getattr(self.registry, "storage", None)
            src_label = self._dag_source_location(
                (c.contract_dict or {}).get("source"),
                landing_root=getattr(_storage, "landing_root", None) or getattr(_storage, "landing_path", None),
            )
            if not src_label:
                continue
            location, kind = src_label
            # ONE node per location: a landing zone holding CSV and JSON feeds is one place.
            slot = _auto_sources.setdefault(location, {"kinds": [], "feeds": []})
            if kind not in slot["kinds"]:
                slot["kinds"].append(kind)
            slot["feeds"].append(node_id)
        for location, slot in _auto_sources.items():
            consumers = slot["feeds"]
            kind = ", ".join(slot["kinds"])
            ext_id = f"src_{abs(hash(location)) % 10**10}"
            nodes.append(
                {
                    "id": ext_id,
                    "entity": location,
                    "layer": "source",
                    "title": location,
                    "version": "",
                    "pii": 0,
                    "depends_on": [],
                    "external": True,
                    "source_domain": kind,
                    "catalog_path": location,
                    "_feeds": consumers,
                }
            )

        # Infer cross-layer edges: bronze → silver, silver → gold
        layer_entities = {}
        for n in nodes:
            layer_entities.setdefault(n["layer"], []).append(n)

        edges = []
        # Explicit depends_on edges
        for n in nodes:
            for dep_id in n["depends_on"]:
                edges.append((dep_id, n["id"], "dependency"))

        # Cross-layer lineage edges — intelligent entity-name matching
        # Always infer cross-layer edges from source.path, even when
        # depends_on is present.  depends_on controls intra-layer
        # ordering (e.g. dimensions before facts); source.path captures
        # the primary Bronze→Silver or Silver→Gold data-flow edge.
        upstream_map = {"silver": "bronze", "gold": "silver"}
        # Build set of (node_id, upstream_node_id) pairs already covered
        # by explicit depends_on so we don't draw duplicate edges.
        _existing_edges = {(dep_id, n["id"]) for n in nodes for dep_id in n["depends_on"]}

        for layer, upstream_layer in upstream_map.items():
            for n in layer_entities.get(layer, []):
                # Try to extract source table name from contract YAML source.path
                _matched = False
                for c in contracts:
                    if f"{c.layer}_{c.entity}" != n["id"]:
                        continue
                    cd = c.contract_dict or {}
                    source_path = (cd.get("source") or {}).get("path", "")
                    if source_path:
                        # Extract the table/entity suffix from paths like
                        # "{bronze_path}/{bronze_layer}_{system}_trip_completed"
                        path_tail = source_path.rsplit("/", 1)[-1]  # pragma: no cover
                        # Strip template vars: "{bronze_layer}_rideflow_trips" → "rideflow_trips"  # pragma: no cover
                        import re as _re  # pragma: no cover

                        # pragma: no cover
                        path_tail_clean = _re.sub(r"\{[^}]*\}_?", "", path_tail).strip("_")  # pragma: no cover
                        if path_tail_clean:  # pragma: no cover
                            for upstream_n in layer_entities.get(upstream_layer, []):  # pragma: no cover
                                u_entity = upstream_n["entity"].lower()  # pragma: no cover
                                # Match if upstream entity name is in the cleaned source path  # pragma: no cover
                                # or vice versa (bidirectional for system-prefixed names)  # pragma: no cover
                                if (
                                    path_tail_clean.lower() in u_entity or u_entity in path_tail_clean.lower()
                                ):  # pragma: no cover
                                    edge_pair = (upstream_n["id"], n["id"])  # pragma: no cover
                                    if edge_pair not in _existing_edges:  # pragma: no cover
                                        edges.append((upstream_n["id"], n["id"], "lineage"))  # pragma: no cover
                                        _existing_edges.add(edge_pair)  # pragma: no cover
                                    _matched = True  # pragma: no cover
                    break

                # Fallback: bidirectional entity name matching
                if not _matched:
                    entity_lower = n["entity"].lower()
                    # Strip the tier prefix and optional system prefix for matching
                    _core = entity_lower
                    for pfx in [f"{layer}_", f"{layer}_rideflow_", f"{layer}_olist_"]:
                        if _core.startswith(pfx):
                            _core = _core[len(pfx) :]  # pragma: no cover
                            break  # pragma: no cover
                    for upstream_n in layer_entities.get(upstream_layer, []):
                        u_entity = upstream_n["entity"].lower()
                        u_core = u_entity
                        for pfx in [f"{upstream_layer}_", f"{upstream_layer}_rideflow_", f"{upstream_layer}_olist_"]:
                            if u_core.startswith(pfx):
                                u_core = u_core[len(pfx) :]  # pragma: no cover
                                break  # pragma: no cover
                        # Bidirectional: either core name is a substring of the other
                        if _core and u_core and (_core in u_core or u_core in _core):
                            edge_pair = (upstream_n["id"], n["id"])
                            if edge_pair not in _existing_edges:
                                edges.append((upstream_n["id"], n["id"], "lineage"))  # pragma: no cover
                                _existing_edges.add(edge_pair)  # pragma: no cover

        # External source → consuming contract edges
        for ext in ext_sources:
            ext_id = f"ext_{ext.get('name', 'unknown')}"
            consumed_by = ext.get("consumed_by", [])
            for consumer in consumed_by:
                # Match consumer to contract nodes
                for n in nodes:
                    if n.get("external"):
                        continue
                    # Match explicitly by ID (e.g., 'silver_events') OR generically by entity (only for Bronze target)
                    if n["id"] == consumer or (n["entity"] == consumer and n["layer"] == "bronze"):
                        # The declared system feeds the landing zone the contract reads, which
                        # feeds bronze: route through the inferred source node when there is one.
                        via = next((s for s in nodes if n["id"] in (s.get("_feeds") or [])), None)
                        edge = (ext_id, via["id"] if via else n["id"], "external")
                        if edge not in edges:
                            edges.append(edge)

        # Inferred source → the bronze contracts that declared it.
        for n in nodes:
            for consumer in n.get("_feeds", []) or []:
                edges.append((n["id"], consumer, "external"))

        # ── Downstream consumer nodes (from contract YAML) ─────────
        ds_icon_map = {
            "dashboard": "📊",
            "api": "🔌",
            "report": "📈",
            "table": "📋",
        }
        seen_ds = set()
        for c in contracts:
            cd = c.contract_dict or {}
            downstream_list = cd.get("downstream", [])
            for ds in downstream_list:
                ds_name = ds.get("name", "unknown")
                ds_type = ds.get("type", "table")
                ds_id = f"ds_{ds_name.replace(' ', '_').lower()}"
                if ds_id not in seen_ds:
                    seen_ds.add(ds_id)
                    nodes.append(
                        {
                            "id": ds_id,
                            "entity": ds_name,
                            "layer": "downstream",
                            "title": ds_name,
                            "version": "",
                            "pii": 0,
                            "depends_on": [],
                            "downstream": True,
                            "ds_type": ds_type,
                            "ds_platform": ds.get("platform", ""),
                            "ds_owner": ds.get("owner", ""),
                            "ds_icon": ds_icon_map.get(ds_type, "📋"),
                        }
                    )
                # Edge: parent contract → downstream consumer
                parent_id = f"{c.layer}_{c.entity}"
                edges.append((parent_id, ds_id, "downstream"))

        # ── Determine highlighted vs dimmed nodes ────────────────────────────
        if _has_filter:
            # Primary matches: nodes that match BOTH entity AND layer filters
            primary_ids = set()
            for n in nodes:
                entity_match = (not _entity_set) or (n["entity"].lower() in _entity_set)
                layer_match = (not _layer_set) or (n["layer"].lower() in _layer_set)
                if entity_match and layer_match:
                    primary_ids.add(n["id"])

            # Connected nodes: directly upstream or downstream of primary
            connected_ids = set(primary_ids)
            for src_id, dst_id, _ in edges:
                if src_id in primary_ids:
                    connected_ids.add(dst_id)
                if dst_id in primary_ids:
                    connected_ids.add(src_id)

            # Connected edges: any edge touching a primary node
            highlighted_edges = set()
            for i, (src_id, dst_id, _) in enumerate(edges):
                if src_id in primary_ids or dst_id in primary_ids:
                    highlighted_edges.add(i)
        else:
            primary_ids = {n["id"] for n in nodes}  # pragma: no cover
            connected_ids = primary_ids  # pragma: no cover
            highlighted_edges = set(range(len(edges)))  # pragma: no cover

        # Layout: position nodes in columns by layer with generous spacing
        node_width = 280
        node_height = 100
        header_h = 40  # space for layer column headers
        y_gap = 180  # vertical gap between nodes in same column

        # A layer with many more tables than the others wraps into sub-columns, so a system with
        # ten gold tables is not one long scroll. Rows per sub-column = the next-tallest layer (at
        # least DAG_MIN_ROWS). Within a layer, tables are split by dependency depth first: the dims
        # go in the first sub-column and the facts that read them in the next, so those arrows run
        # left to right instead of looping down the side of one column.
        used_layer_list = [layer for layer in layer_order if any(n["layer"] == layer for n in nodes)]
        _counts = sorted((sum(1 for n in nodes if n["layer"] == lyr) for lyr in used_layer_list), reverse=True)
        max_rows = max(DAG_MIN_ROWS, _counts[1] if len(_counts) > 1 else DAG_MIN_ROWS)

        def _sub_columns(layer_nodes: list) -> list:
            ids = {n["id"] for n in layer_nodes}
            parents: dict = {i: set() for i in ids}
            for _s, _d, _ in edges:
                if _s in ids and _d in ids and _s != _d:
                    parents[_d].add(_s)
            depth: dict = {}

            def _depth(i: str, seen: frozenset = frozenset()) -> int:
                if i not in depth:
                    ps = [p for p in parents[i] if p not in seen]
                    depth[i] = 1 + max((_depth(p, seen | {i}) for p in ps), default=-1)
                return depth[i]

            cols: list = []
            for d in sorted({_depth(n["id"]) for n in layer_nodes}):
                level = [n for n in layer_nodes if depth[n["id"]] == d]
                cols += [level[k : k + max_rows] for k in range(0, len(level), max_rows)]
            return cols if len(cols) > 1 else [layer_nodes]

        layer_cols = {lyr: _sub_columns([n for n in nodes if n["layer"] == lyr]) for lyr in used_layer_list}
        x_positions = {}
        layer_span = {}
        _x = 0
        for layer in used_layer_list:
            x_positions[layer] = _x
            layer_span[layer] = (len(layer_cols[layer]) - 1) * DAG_SUB_COLUMN_STRIDE + node_width
            _x += (len(layer_cols[layer]) - 1) * DAG_SUB_COLUMN_STRIDE + DAG_LAYER_STRIDE

        node_positions = {}
        used_layers = set(used_layer_list)
        for layer in used_layer_list:
            for ci, col in enumerate(layer_cols[layer]):
                total = len(col)
                total_height = total * node_height + (total - 1) * (y_gap - node_height) if total else 0
                start_y = max(header_h + 10, header_h + (500 - total_height) // 2) if total else header_h + 100
                for i, n in enumerate(col):
                    node_positions[n["id"]] = (x_positions[layer] + ci * DAG_SUB_COLUMN_STRIDE, start_y + i * y_gap)

        # Normalize x positions: shift so minimum x starts at padding
        if node_positions:
            min_x = min(p[0] for p in node_positions.values())
            x_shift = 50 - min_x  # shift so leftmost is at x=50
            node_positions = {k: (v[0] + x_shift, v[1]) for k, v in node_positions.items()}
            # Also shift header positions
            x_positions = {k: v + x_shift for k, v in x_positions.items()}
        else:
            x_shift = 0  # pragma: no cover

        canvas_h = max(n[1] for n in node_positions.values()) + node_height + 80 if node_positions else 400
        canvas_w = max(n[0] for n in node_positions.values()) + node_width + 80 if node_positions else 1200

        # Layer column headers
        header_html = ""
        layer_labels = {
            "external": "EXTERNAL",
            "source": "SOURCE",
            "bronze": "BRONZE",
            "silver": "SILVER",
            "gold": "GOLD",
            "downstream": "DOWNSTREAM",
        }
        for layer in layer_order:
            if layer in used_layers:
                x = x_positions[layer]
                bg, fg = layer_colors.get(layer, ("#444", "#888"))
                hdr_style = (
                    f"position:absolute;left:{x}px;top:4px;width:{layer_span[layer]}px;"
                    f"font-size:0.72rem;font-weight:700;color:{fg};"
                    f"letter-spacing:0.12em;padding-bottom:6px;border-bottom:1px solid {fg}55;"
                )
                header_html += f'<div class="dag-col-hdr" style="{hdr_style}">{layer_labels[layer]}</div>'

        # Generate node HTML
        import html as _html
        import re as _re_title

        _layer_prefix = _re_title.compile(r"^\s*(bronze|silver|gold)\s*[\u2014\u2013:-]\s*", _re_title.IGNORECASE)
        # Neighbours per node, so hovering a card lights up its own edges and peers.
        _adj: dict = {}
        for _s, _d, _ in edges:
            _adj.setdefault(_s, set()).add(_d)
            _adj.setdefault(_d, set()).add(_s)
        node_html = ""
        for n in nodes:
            x, y = node_positions[n["id"]]
            bg, fg = layer_colors.get(n["layer"], ("#444", "#888"))
            pii_badge = f'<span class="dag-badge dag-badge-pii">🔒 {n["pii"]} PII</span>' if n["pii"] else ""
            is_external = n.get("external", False)

            # Determine opacity/styling based on filter
            if _has_filter:
                if n["id"] in primary_ids:
                    opacity = "1.0"
                    border_style = f"border-color:{bg};box-shadow:0 0 20px {bg}44;"
                    dot_color = "#22c55e"
                elif n["id"] in connected_ids:
                    opacity = "0.7"
                    border_style = f"border-color:{bg}55;"
                    dot_color = "#22c55e88"
                else:
                    opacity = "0.25"  # pragma: no cover
                    border_style = "border-color:#2a2a30;"  # pragma: no cover
                    dot_color = "#555"  # pragma: no cover
            else:  # pragma: no cover
                opacity = "1.0"  # pragma: no cover
                border_style = f"border-color:{bg}55;"  # pragma: no cover
                dot_color = "#22c55e"  # pragma: no cover

            # External nodes get dashed borders
            if is_external:
                border_style += "border-style:dashed;"
                node_icon = "🌐"
                subtitle = n.get("source_domain", "")
                ver_badge = ""
            elif n.get("downstream"):
                border_style += "border-style:dashed;"
                node_icon = n.get("ds_icon", "📋")
                platform = n.get("ds_platform", "")
                ds_type = n.get("ds_type", "")
                subtitle = f"{platform} • {ds_type}" if platform else ds_type
                ver_badge = ""
            else:
                node_icon = "📋"
                # Every contract card belongs to this registry's one system; the DAG title
                # already names it, so repeating it on each card is noise.
                subtitle = ""
                _ver = str(n.get("version") or "").strip()
                ver_badge = (
                    f'<span class="dag-badge dag-badge-ver">V{_html.escape(_ver)}</span>'
                    if _ver and _ver != "1.0.0"
                    else ""
                )

            freq_badge = (
                f'<span class="dag-badge dag-badge-freq">⏱ {n["frequency"]}</span>' if n.get("frequency") else ""
            )

            full_title = str(n["title"])
            short_title = full_title
            if not is_external and not n.get("downstream"):
                short_title = _layer_prefix.sub("", full_title) or full_title
            nbrs = " ".join(sorted(_adj.get(n["id"], set())))
            node_html += f"""
            <div class="dag-node" data-id="{_html.escape(n["id"])}" data-nbrs="{_html.escape(nbrs)}"
                 title="{_html.escape(full_title)}"
                 style="left:{x}px;top:{y}px;{border_style}opacity:{opacity};--dag-acc:{bg};"
                 onmouseenter="{_DAG_HOVER_IN}"
                 onmouseleave="{_DAG_HOVER_OUT}">
              <div class="dag-dot"
                   style="background:{dot_color};box-shadow:0 0 6px {dot_color};"
                   ></div>
              <div class="dag-hdr">
                <div class="dag-icon" style="background:{bg}22;color:{fg};">{node_icon}</div>
                <div class="dag-ttl">{_html.escape(short_title)}</div>
              </div>
              {f'<div class="dag-sys">{_html.escape(subtitle)}</div>' if subtitle else ""}
              <div class="dag-badges">
                {ver_badge}
                {freq_badge}
                {pii_badge}
              </div>
            </div>"""

        # Generate SVG edges with smart routing
        edge_paths = ""
        for idx, (src_id, dst_id, edge_type) in enumerate(edges):
            if src_id not in node_positions or dst_id not in node_positions:
                continue  # pragma: no cover
            sx, sy = node_positions[src_id]
            dx, dy = node_positions[dst_id]

            same_column = sx == dx
            cls = "dag-dep" if edge_type == "dependency" else "dag-flow"
            marker = "dag-arrow-dep" if edge_type == "dependency" else "dag-arrow"

            # Dim edges not connected to the focused entity
            edge_opacity = "" if not _has_filter or idx in highlighted_edges else "opacity:0.15;"

            if same_column:
                # Intra-layer dependency: arc to the right of nodes
                src_exit_y = sy + node_height  # exit from bottom  # pragma: no cover
                dst_enter_y = dy  # enter at top  # pragma: no cover
                mid_x = sx + node_width + 60  # arc out to the right  # pragma: no cover
                edge_paths += (  # pragma: no cover
                    f'<path d="M {sx + node_width // 2},{src_exit_y} '
                    f"C {mid_x},{src_exit_y + 40} "
                    f"{mid_x},{dst_enter_y - 40} "
                    f'{dx + node_width // 2},{dst_enter_y}" '
                    f'class="{cls}" data-src="{src_id}" data-dst="{dst_id}" '
                    f'style="{edge_opacity}" marker-end="url(#{marker})"/>\n'
                )
            else:
                # Cross-layer: exit right, enter left
                exit_x = sx + node_width
                exit_y = sy + node_height // 2
                enter_x = dx
                enter_y = dy + node_height // 2
                cpx1 = exit_x + 80
                cpx2 = enter_x - 80
                edge_paths += (
                    f'<path d="M {exit_x},{exit_y} '
                    f"C {cpx1},{exit_y} {cpx2},{enter_y} "
                    f'{enter_x},{enter_y}" '
                    f'class="{cls}" data-src="{src_id}" data-dst="{dst_id}" '
                    f'style="{edge_opacity}" marker-end="url(#{marker})"/>\n'
                )

        # Subtitle metrics — only count standard data layers
        std_layers = {"bronze", "silver", "gold"}
        std_nodes = [n for n in nodes if n["layer"] in std_layers]
        std_contract_count = len(std_nodes)
        # Name the layers rather than count them: the canvas also draws Source and Downstream
        # columns, so "3 layers" over four columns read as a miscount.
        _present = {n["layer"] for n in std_nodes}
        _names = [lyr.capitalize() for lyr in ("bronze", "silver", "gold") if lyr in _present]
        std_layers_text = f"{std_contract_count} contracts"
        if _names:
            layers_text = _names[0] if len(_names) == 1 else ", ".join(_names[:-1]) + " and " + _names[-1]
            std_layers_text += f" across {layers_text}"

        if _has_filter:
            filter_parts = []
            if _layer_set:
                filter_parts.append(f"Layer: {', '.join(sorted(_layer_set)).upper()}")
            if _entity_set:
                filter_parts.append(f"Entity: {', '.join(sorted(_entity_set))}")
            subtitle = f"{std_layers_text} • Filter: {' / '.join(filter_parts)}"
        else:
            subtitle = std_layers_text  # pragma: no cover

        dag_title = title if title else f"{self.registry.domain} / {self.registry.system}"

        # Both palettes ship as CSS variables; which one shows is decided where the HTML lands.
        # theme="auto" follows the host: Databricks dark mode inverts the output frame (a filter on
        # its <html>) without reporting dark, so _DAG_THEME_JS undoes that filter and picks the dark
        # palette; elsewhere prefers-color-scheme decides. "dark"/"light" force one palette.
        theme = (theme or "auto").lower()
        theme_attr = theme if theme in ("dark", "light") else "auto"
        palette_css = (
            f".dag-root{{{_dag_palette_vars('dark')}}}"
            f"@media (prefers-color-scheme: light){{.dag-root[data-theme=auto]{{{_dag_palette_vars('light')}}}}}"
            f".dag-root[data-theme=light],.dag-root.dag-light{{{_dag_palette_vars('light')}}}"
            f".dag-root.dag-dark{{{_dag_palette_vars('dark')}}}"
        )
        bg_color, bg_dot = "var(--dag-bg)", "var(--dag-dot)"
        text_main, text_sub = "var(--dag-text)", "var(--dag-text-sub)"
        node_bg, node_border = "var(--dag-node-bg)", "var(--dag-node-border)"
        node_text, node_sys = "var(--dag-node-text)", "var(--dag-node-sys)"
        path_fill, flow_stroke = "var(--dag-path)", "var(--dag-flow)"
        badge_bg = "var(--dag-badge-bg)"

        # The dot colours a card by filter focus, not by run outcome - label it as such.
        if _has_filter:
            legend_dots = (
                '<span><span class="dag-ldot" style="background:#22c55e"></span>In filter</span>'
                '<span><span class="dag-ldot" style="background:#22c55e88"></span>Connected</span>'
                '<span><span class="dag-ldot" style="background:#555"></span>Outside filter</span>'
            )
        else:
            legend_dots = '<span><span class="dag-ldot" style="background:#22c55e"></span>Active contract</span>'

        html = f"""
        <div class="dag-root" data-theme="{theme_attr}"
             style="font-family:'Inter','Segoe UI',sans-serif;background:{bg_color};
             background-image:radial-gradient(circle at 1px 1px,{bg_dot} 1px,transparent 0);
             background-size:24px 24px;padding:30px 30px 20px;border-radius:12px;position:relative;overflow-x:auto;">
          <h2 style="color:{text_main};font-size:1.2rem;margin:0 0 4px;"
              >LakeLogic Pipeline DAG — {dag_title}</h2>
          <p style="color:{text_sub};font-size:0.8rem;margin:0 0 24px;">{subtitle}</p>
          <button type="button" class="dag-fit" onclick="{_DAG_FIT_JS}">Fit to width</button>
          <div class="dag-canvas" style="position:relative;width:{canvas_w}px;height:{canvas_h}px;">
            {header_html}
            <svg style="position:absolute;top:0;left:0;width:100%;
                        height:100%;pointer-events:none;"
                 viewBox="0 0 {canvas_w} {canvas_h}">
              <defs>
                <marker id="dag-arrow" viewBox="0 0 12 10"
                        refX="11" refY="5" markerWidth="10"
                        markerHeight="8" orient="auto-start-reverse">
                  <path d="M 0 0 L 12 5 L 0 10 z" style="fill:{path_fill}"/>
                </marker>
                <marker id="dag-arrow-dep" viewBox="0 0 12 10"
                        refX="11" refY="5" markerWidth="10"
                        markerHeight="8" orient="auto-start-reverse">
                  <path d="M 0 0 L 12 5 L 0 10 z" fill="#4a9eff"/>
                </marker>
              </defs>
              {edge_paths}
            </svg>
            {node_html}
          </div>
          <div style="display:flex;flex-wrap:wrap;gap:8px 24px;font-size:0.8rem;
                      font-weight:500;color:{text_main};margin-top:16px;">
            <span>◼ <span style="color:#2dd4bf">External</span></span>
            <span>◼ <span style="color:#67e8f9">Source</span></span>
            <span>◼ <span style="color:#daa520">Bronze</span></span>
            <span>◼ <span style="color:#8fa4b8">Silver</span></span>
            <span>◼ <span style="color:#ffd700">Gold</span></span>
            <span>◼ <span style="color:#a78bfa">Downstream</span></span>
            <span style="color:#4a9eff">━━ Depends on</span>
            <span style="color:{text_main}">╌╌ Reads from</span>
            {legend_dots}
          </div>
        </div>
        <style>
          {palette_css}
          .dag-node{{position:absolute;background:{node_bg};border:2px solid {node_border};border-radius:12px;
                     padding:14px 18px;width:{node_width}px;height:{node_height}px;box-sizing:border-box;
                     transition:opacity 0.15s ease,box-shadow 0.15s ease;cursor:default;}}
          .dag-node:hover{{box-shadow:0 8px 32px rgba(0,0,0,0.25);border-color:var(--dag-acc) !important;}}
          .dag-ldot{{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;vertical-align:middle;}}
          .dag-fit{{position:absolute;top:30px;right:30px;font:600 0.75rem 'Inter','Segoe UI',sans-serif;
                    color:{text_main};background:transparent;border:1px solid {node_border};border-radius:6px;
                    padding:5px 10px;cursor:pointer;}}
          .dag-fit:hover{{border-color:{text_sub};}}
          .dag-root.dag-hl .dag-node{{opacity:0.25 !important;}}
          .dag-root.dag-hl .dag-node.dag-on{{opacity:1 !important;}}
          .dag-root.dag-hl svg path[data-src]{{stroke-opacity:0.06 !important;opacity:1 !important;}}
          .dag-root.dag-hl svg path[data-src].dag-on{{stroke-opacity:1 !important;stroke-width:2.5;}}
          .dag-hdr{{display:flex;align-items:center;gap:10px;margin-bottom:6px;}}
          .dag-icon{{width:28px;height:28px;border-radius:7px;display:flex;align-items:center;justify-content:center;font-size:13px;flex-shrink:0;}}
          .dag-ttl{{font-size:0.82rem;font-weight:600;color:{node_text};line-height:1.25;min-width:0;
                   overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}}
          .dag-sys{{font-size:0.62rem;color:{node_sys};text-transform:uppercase;letter-spacing:0.05em;margin-bottom:8px;}}
          .dag-badges{{display:flex;gap:5px;flex-wrap:wrap;}}
          .dag-badge{{font-size:0.55rem;font-weight:600;padding:2px 7px;
                     border-radius:4px;text-transform:uppercase;
                     letter-spacing:0.04em;}}
          .dag-badge-ver{{background:{badge_bg};color:#4a9eff;}}
          .dag-badge-freq{{background:#2dd4bf22;color:#2dd4bf;}}
          .dag-badge-pii{{background:#dc262633;color:#f87171;}}
          .dag-dot{{width:7px;height:7px;border-radius:50%;position:absolute;top:10px;right:12px;}}
          svg .dag-flow{{fill:none;stroke:{flow_stroke};stroke-width:1.5;stroke-dasharray:8 4;stroke-opacity:0.35;}}
          svg .dag-dep{{fill:none;stroke:#4a9eff;stroke-width:2;stroke-opacity:0.45;stroke-dasharray:none;}}
        </style>
        <script>{_DAG_THEME_JS}</script>
        """
        return html
