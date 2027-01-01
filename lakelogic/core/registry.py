"""
Registry Management for Lakehouse Domains.

Parses and validates domain-level `_registry.yaml` files.
Provides typed access to storage paths, SLOs, and active contracts.
Can also scaffold a registry from a directory of loose contracts.
"""

from __future__ import annotations

import os
import re as _re
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from lakelogic.core.yaml_utils import load_yaml

#: A folder that stands in for the declared landing location on a local run: each system reads its
#: landed files from `<root>/<domain>/<system>`. Unset = the declared landing (every platform run).
LOCAL_LANDING_ROOT_ENV = "LAKELOGIC_LANDING_ROOT"


class SLOFreshnessConfig(BaseModel):
    """Freshness thresholds and the timestamp columns used to measure them.

    ``check_columns`` is an ORDERED candidate list: the first column present
    in the table being measured wins, and the same list serves both the table check
    and the source-delay check. Estates are heterogeneous — one system calls it
    ``updated_at``, the next ``last_modified`` — so a single column was never
    enough, which is why a second list field grew alongside the first.

    Order matters and is business-first, because freshness measures how stale the
    DATA is. A business timestamp answers that; an audit column only records when WE
    last wrote, which is trivially fresh on every run — as a leading candidate it
    would make the check unfailable. Audit columns therefore belong last, as the
    fallback for tables carrying no business timestamp at all.
    """

    # A typo'd key here used to be accepted and ignored: `sorce_check_columns` left
    # the check silently on its defaults while looking configured. Freshness config
    # is small and fully enumerated, so an unknown key is a mistake, not forward
    # compatibility. This is what makes the deprecated aliases below safe to retire
    # later — once unknown keys fail, removing an alias fails loudly instead of
    # silently reverting someone's registry to defaults.
    model_config = ConfigDict(extra="forbid")

    max_delay_minutes: int
    check_columns: List[str] = Field(default_factory=lambda: ["_lakelogic_processed_at", "_lakelogic_loaded_at"])
    # Scope. Both accept exact names or fnmatch patterns (``dim_*``, ``ref_*``), so
    # a whole family of reference tables is one entry rather than a maintained list.
    # `include_tables` empty = every table; non-empty = ONLY these. `exclude_tables`
    # always subtracts, so include+exclude together reads as "these, except those".
    #
    # This exists because freshness is meaningless for non-volatile data: a currency
    # or country reference table is correct precisely because it has not changed, and
    # checking it manufactures a breach every run until someone mutes the whole layer.
    include_tables: List[str] = Field(default_factory=list)
    exclude_tables: List[str] = Field(default_factory=list)

    def covers(self, entity: str) -> bool:
        """Whether this freshness SLO applies to ``entity``."""
        from fnmatch import fnmatch

        def _hit(pats: List[str]) -> bool:
            return any(entity == p or fnmatch(entity, p) for p in pats)

        if self.include_tables and not _hit(self.include_tables):
            return False
        return not _hit(self.exclude_tables)

    # Deprecated. There is one measurement — the newest timestamp on this table —
    # so there is one threshold. `max_source_delay_minutes` was the limit for a
    # second check that resolved a timestamp from a different candidate list on the
    # SAME table; once the lists merged, the two checks became identical.
    max_source_delay_minutes: Optional[int] = None

    # ── Deprecated spelling, still accepted ─────────────────────────────────
    # Both fold into `check_columns`. `check_column` was the single-column form;
    # `source_check_columns` named the same list after its most common use, but the
    # columns need not come from the source — the user simply lists the columns to
    # check, in preference order.
    check_column: Union[str, List[str], None] = None
    source_check_columns: Optional[List[str]] = None

    @model_validator(mode="after")
    def _merge_legacy_source_delay(self) -> "SLOFreshnessConfig":
        """Fold the deprecated second threshold into the single one.

        The SOURCE limit wins, not the pipeline one. The surviving measurement is
        "how stale is the data", which is what `max_source_delay_minutes` bounded;
        `max_delay_minutes` bounded how long OUR write took. Keeping the pipeline
        limit would apply a write-latency budget to data age and fire constantly.
        """
        if self.max_source_delay_minutes is None:
            return self
        if self.max_source_delay_minutes != self.max_delay_minutes:
            logger.warning(
                "SLO freshness: `max_source_delay_minutes` is deprecated — there is one "
                f"measurement, so one threshold. Using `max_delay_minutes: "
                f"{self.max_source_delay_minutes}` (the source/data-staleness limit, "
                f"replacing the pipeline limit of {self.max_delay_minutes})."
            )
        self.max_delay_minutes = self.max_source_delay_minutes
        return self

    @model_validator(mode="after")
    def _merge_legacy_check_column(self) -> "SLOFreshnessConfig":
        if self.check_column is None:
            return self

        old = [self.check_column] if isinstance(self.check_column, str) else list(self.check_column or [])
        # Seed ONLY from an explicitly declared list. `source_check_columns` defaults
        # to the audit columns, so seeding from the field unconditionally would put
        # an audit column first — and an audit column is written by us on every run,
        # so it is always fresh and the check could never fail.
        merged: List[str] = list(self.check_columns) if "check_columns" in self.model_fields_set else []
        for col in old:
            if col and col not in merged:
                merged.append(col)
        if merged:
            self.check_columns = merged
            logger.warning(
                "SLO freshness: `check_column` is deprecated — use "
                f"`check_columns: {merged}` (one ordered list, first present wins, "
                "business timestamps before audit columns)."
            )
        return self

    @model_validator(mode="after")
    def _merge_legacy_source_check_columns(self) -> "SLOFreshnessConfig":
        if self.source_check_columns is None:
            return self
        merged = list(self.source_check_columns)
        if "check_columns" in self.model_fields_set:
            for col in self.check_columns:
                if col not in merged:
                    merged.append(col)
        self.check_columns = merged
        logger.warning(
            "SLO freshness: `source_check_columns` is deprecated — use "
            f"`check_columns: {merged}` (the columns need not be source columns)."
        )
        return self


class SLORowCountAnomalyConfig(BaseModel):
    """Anomaly detection against historical run log baselines."""

    enabled: bool = False
    lookback_runs: int = 14
    min_ratio: float = 0.5
    max_ratio: float = 2.0
    #: "median" | "rolling_average" over the last `lookback_runs`, or "seasonal_median" — the
    #: same-weekday median over `lookback_days`, falling back to the trailing median of that
    #: window when there are too few same-weekday runs. See `core/volume_baseline.py`.
    method: str = "median"
    min_runs_before_enforcement: int = 5
    #: History window for `seasonal_median`, in days. Ignored by the run-count methods.
    lookback_days: int = 35
    #: A drop below this × expected is CRITICAL (so is zero rows against a positive baseline).
    #: Unset = a drop is only ever a warning. Carried as `anomaly_severity` on the result.
    critical_ratio: Optional[float] = None
    #: Which run-log column (or SQL expression) to baseline. `None` inherits the
    #: parent SLORowCountConfig.check_field. The detector previously read this off
    #: THIS object while it only existed on the parent, so `hasattr` was always
    #: False and every configuration silently fell back to `counts_good` — a knob
    #: that looked wired and was not.
    #:
    #: On the Spark and DuckDB paths this is interpolated into the SELECT, so an
    #: expression works and is usually what you want for drift: a raw
    #: `counts_deduplicated` grows with volume, whereas
    #: `counts_deduplicated / NULLIF(counts_source, 0)` is the RATIO — "this
    #: contract normally dedups 31%, today it removed 68%" — which is the signal
    #: that separates a healthy at-least-once source from a broken upstream join.
    check_field: Optional[str] = None


class SLORowCountConfig(BaseModel):
    """Per-layer row count thresholds checked against run log entries."""

    min_rows: Optional[int] = None
    max_rows: Optional[int] = None
    check_field: str = "counts_good"  # run log column to check
    warn_only: bool = False  # true = log warning instead of failing
    anomaly: Optional[SLORowCountAnomalyConfig] = None
    exclude_tables: List[str] = Field(default_factory=list)


class SLOQualitySeverityThreshold(BaseModel):
    min_good_ratio: float = 0.95


class SLOQualityConfig(BaseModel):
    min_good_ratio: float = 0.95
    max_quarantine_ratio: float = 0.05
    by_severity: Dict[str, SLOQualitySeverityThreshold] = Field(default_factory=dict)


class SLOAlertingConfig(BaseModel):
    """SLO alerting — emits events through the existing notifications system."""

    emit_events: bool = True
    min_severity: str = "medium"  # only emit events for this severity and above
    suppress_duplicate_alerts_minutes: int = 30
    notify_on_recovery: bool = True


class RegistrySLO(BaseModel):
    freshness: Dict[str, SLOFreshnessConfig] = Field(default_factory=dict)
    row_count: Dict[str, SLORowCountConfig] = Field(default_factory=dict)
    quality: Optional[SLOQualityConfig] = None
    alerting: Optional[SLOAlertingConfig] = None

    @model_validator(mode="before")
    @classmethod
    def _drop_retired_schedule(cls, data: Any) -> Any:
        # `slo.schedule` (an expected run window) was retired: hard to capture and harder to
        # keep true. An old file still loads; the block is dropped, and said so, rather than
        # silently evaluated or silently ignored.
        if isinstance(data, dict) and "schedule" in data:
            logger.warning("slo.schedule is no longer supported and is ignored — remove it from the domain file.")
            data = {k: v for k, v in data.items() if k != "schedule"}
        return data


class RegistryStorage(BaseModel):
    # Unity Catalog table config — pipeline derives targets from info.table_name
    domain_catalog: Optional[str] = None  # e.g. "`catalog`.domain"
    quarantine_root: Optional[str] = None  # e.g. "`catalog`.quarantine"
    # Name of a contract's quarantine table under quarantine_root / quarantine_path.
    # Placeholders: {domain}, {system}, {table}. The default is the historical name, so existing
    # estates keep their tables; a domain-centric estate sets quarantine_root to the domain's own
    # schema and this to "quarantine_{table}" (rejects sort together, apart from the data tables).
    quarantine_table_name: str = "{domain}_{table}"
    # Name of a contract's superseded table (rows a `deduplicate: {superseded: keep}` removed),
    # beside the quarantine table under the same root/path. Same placeholders. Not quarantine:
    # those rows failed nothing (docs/specs/superseded-rows.md).
    superseded_table_name: str = "superseded_{table}"
    run_log_table: Optional[str] = None  # e.g. "`catalog`.domain._run_logs"
    external_location_root: Optional[str] = None  # e.g. "abfss://domain@acct.dfs.core.windows.net"
    # Databricks Volume / operational roots
    landing_root: Optional[str] = None
    contract_root: Optional[str] = None
    # WHERE A LAYER'S TABLES LIVE, when each layer has its own schema: "`catalog`.bronze".
    # Set, a contract's table is `{<layer>_root}.{table_name}`; unset, it is
    # `{domain_catalog}.{table_name}` (one schema per domain, layer in the table name).
    # A catalog per domain is these three plus `domain_catalog: "`catalog`.lakelogic"` for the
    # engine's own tables. See `table_root`.
    bronze_root: Optional[str] = None
    silver_root: Optional[str] = None
    gold_root: Optional[str] = None
    log_root: Optional[str] = None
    # Cloud storage paths (e.g. abfss://, s3://, gs://)
    landing_path: Optional[str] = None
    contract_path: Optional[str] = None
    bronze_path: Optional[str] = None
    silver_path: Optional[str] = None
    gold_path: Optional[str] = None
    log_path: Optional[str] = None
    quarantine_path: Optional[str] = None
    slo_checks_path: Optional[str] = None  # cloud/local path for _slo_checks table
    slo_checks_table: Optional[str] = None  # UC table name (e.g. "`catalog`.domain._slo_checks")


def table_root(storage: Any, layer: Optional[str]) -> Optional[str]:
    """The catalog.schema a layer's tables are written to and read from.

    ``storage.<layer>_root`` when the estate gives each layer its own schema, else
    ``storage.domain_catalog``. THE definition: the pipeline (target, source, reset) and the
    SLO checks all name a table through it. Before 2026-10-13 only the SLO checks read
    ``<layer>_root``; the pipeline wrote every layer to ``domain_catalog``, so a schema per
    layer could be measured but not built.
    """
    if storage is None:
        return None
    root = getattr(storage, f"{(layer or '').strip().lower()}_root", None) if layer else None
    return root or getattr(storage, "domain_catalog", None)


class RegistryContract(BaseModel):
    model_config = ConfigDict(extra="allow")

    layer: str
    entity: str
    path: str
    depends_on: List[str] = Field(default_factory=list)  # entity names within the same layer
    contract_version: str = "1.0"
    enabled: bool = True
    # Injected fields after resolution
    resolved_path: Optional[str] = None
    contract_dict: Optional[Dict[str, Any]] = None


def _resolve_env_or_secret(val: str) -> str:
    """Resolve environment variables or Databricks secrets from strings."""
    if not isinstance(val, str):
        return val

    # Environment variables: ${ENV_VAR}
    if val.startswith("${") and val.endswith("}"):
        env_var = val[2:-1]
        return os.environ.get(env_var, "")

    # Databricks secrets: {{secrets/scope/key}}
    if val.startswith("{{secrets/") and val.endswith("}}"):  # pragma: no cover
        parts = val[10:-2].split("/")
        if len(parts) == 2:
            scope, key = parts
            try:
                import builtins

                dbutils = getattr(builtins, "dbutils", None)
                if not dbutils:
                    try:
                        from IPython import get_ipython

                        ip = get_ipython()
                        if ip:
                            dbutils = ip.user_ns.get("dbutils")
                    except Exception:
                        pass
                if dbutils:
                    return dbutils.secrets.get(scope=scope, key=key)
                else:
                    # Fallback to Azure Key Vault directly when running locally (not in Databricks notebook)
                    # For a Databricks KV-backed scope, the scope name is often the vault name.
                    # Alternatively, set KV_<SCOPE_NAME> env var to point to the vault.
                    try:
                        from azure.identity import DefaultAzureCredential
                        from azure.keyvault.secrets import SecretClient

                        vault_name = os.environ.get(f"KV_{scope.upper()}", scope)
                        if ".vault.azure.net" in vault_name:
                            vault_url = f"https://{vault_name}"
                        else:
                            vault_url = f"https://{vault_name}.vault.azure.net"

                        credential = DefaultAzureCredential()
                        client = SecretClient(vault_url=vault_url, credential=credential)
                        secret = client.get_secret(key)
                        if secret and secret.value:
                            return secret.value
                    except ImportError:
                        pass
                    except Exception as fallback_exc:
                        logger.debug(f"Direct Azure Key Vault fallback failed for '{scope}/{key}': {fallback_exc}")
            except Exception as exc:
                logger.debug(f"Failed to fetch secret '{scope}/{key}': {exc}")
        return ""

    return val


_ISO_PERIOD_RE = _re.compile(
    r"^P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$",
    _re.IGNORECASE,
)


def _iso_period_to_minutes(period: str) -> Optional[int]:
    """Convert an ISO 8601 duration string (e.g. 'P7D', 'P90D', 'P7Y') to minutes."""
    m = _ISO_PERIOD_RE.fullmatch(period.strip())
    if not m:
        return None
    years, months, weeks, days, hours, mins, secs = (int(x) if x else 0 for x in m.groups())
    total = (
        years * 365 * 24 * 60
        + months * 30 * 24 * 60
        + weeks * 7 * 24 * 60
        + days * 24 * 60
        + hours * 60
        + mins
        + secs // 60
    )
    return total or None


class CloudReporting(BaseModel):
    enabled: bool = False
    report_url: Optional[str] = None
    api_key: Optional[str] = None

    @field_validator("api_key", "report_url", mode="before")
    def resolve_env_vars(cls, v: Optional[str]) -> Optional[str]:
        if not v:
            return v
        return _resolve_env_or_secret(v)


class EnvironmentConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    catalog: str
    storage_account: Optional[str] = None
    region: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def resolve_all_env_vars(cls, values: Any) -> Any:
        if not isinstance(values, dict):
            return values

        resolved = {}
        for k, v in values.items():
            if isinstance(v, str) and v.startswith("${") and v.endswith("}"):
                env_var = v[2:-1]
                resolved[k] = os.environ.get(env_var, "")
            else:
                resolved[k] = v
        return resolved


# The domain → system merge (and ``_deep_merge``) live in the dependency-free
# ``registry.merge`` module so the runtime here and the standalone provenance resolver share
# ONE implementation of the inheritance rules. Imported after the sub-models above (which
# ``registry.models`` re-uses) but before ``DomainRegistry`` — this ordering keeps the
# import graph acyclic. ``_deep_merge`` is re-exported for in-repo back-compat callers.
from lakelogic.registry.merge import _deep_merge, merge_domain_system, merge_scope  # noqa: E402,F401


def _resolve_placeholders(obj: Any, vars_map: Dict[str, str]) -> Any:
    """
    Recursively walk a dict/list structure and resolve ``{key}`` placeholders
    in any string values using *vars_map*.

    Unresolvable placeholders (no matching key) are left as-is.
    """
    if isinstance(obj, str) and "{" in obj:
        # Partial format — replace only known keys, leave unknown {placeholders} as-is.
        # Repeated until nothing changes: a value may itself carry a placeholder
        # (`ls_folder: landing_{domain}`), and one pass resolved it only when `domain`
        # happened to come after `ls_folder` in the map. Bounded, so a self-reference stops.
        for _ in range(5):
            before = obj
            for k, v in vars_map.items():
                obj = obj.replace(f"{{{k}}}", str(v))
            if obj == before or "{" not in obj:
                break
        return obj
    elif isinstance(obj, dict):
        return {k: _resolve_placeholders(v, vars_map) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_resolve_placeholders(item, vars_map) for item in obj]
    return obj


_VALID_EMIT_ON = {"success", "partial", "failed"}
_EMIT_ON_ALIASES = {"succeeded": "success", "succeed": "success"}


def _validate_observatory_config(
    cfg: Dict[str, Any], source: str = "_system.yaml"
) -> Dict[str, Any]:  # pragma: no cover
    """
    Validate and normalise the ``observatory`` configuration block.

    Called at registry load time so that misconfigurations surface early
    (before the first pipeline run completes) rather than silently preventing
    telemetry pushes.

    Returns the (potentially normalised) config dict.
    """
    if not cfg or not isinstance(cfg, dict):
        return cfg

    enabled = cfg.get("enabled")
    if enabled is not None and not isinstance(enabled, bool):
        logger.warning(
            f"⚠ Observatory ({source}): 'enabled' should be true/false, "
            f"got {type(enabled).__name__} '{enabled}'. Treating as {bool(enabled)}."
        )
        cfg["enabled"] = bool(enabled)

    if not cfg.get("enabled"):
        return cfg  # remaining fields don't matter when disabled

    # -- Resolve environment variables ------------------------------------
    # The same resolution the run log uses, so the check and the push cannot disagree.
    from lakelogic.core.observatory_spool import resolve_observatory_config

    cfg = resolve_observatory_config(cfg)

    # -- endpoint ---------------------------------------------------------
    endpoint = cfg.get("endpoint")
    if not endpoint or not isinstance(endpoint, str):
        logger.info(
            f"ℹ Observatory ({source}): 'enabled' is true but no 'endpoint' URL provided (or env var missing). "
            f"Telemetry will be disabled for this run."
        )
        cfg["enabled"] = False
    elif not endpoint.startswith(("http://", "https://")):
        logger.warning(
            f"⚠ Observatory ({source}): endpoint '{endpoint}' does not look like a valid HTTP(S) URL. "
            f"Telemetry will be disabled."
        )
        cfg["enabled"] = False

    # -- api_key ----------------------------------------------------------
    api_key = cfg.get("api_key")
    if not api_key:
        logger.warning(
            f"⚠ Observatory ({source}): no 'api_key' configured. "
            f"The ingest endpoint will likely reject unauthenticated requests."
        )

    # -- emit_on ----------------------------------------------------------
    emit_on = cfg.get("emit_on")
    if emit_on is not None:
        if not isinstance(emit_on, list):
            logger.warning(
                f"⚠ Observatory ({source}): 'emit_on' should be a list, got {type(emit_on).__name__}. Wrapping in list."
            )
            emit_on = [emit_on] if isinstance(emit_on, str) else list(emit_on)

        normalised = []
        for val in emit_on:
            val_lower = str(val).lower()
            mapped = _EMIT_ON_ALIASES.get(val_lower, val_lower)
            if mapped not in _VALID_EMIT_ON:
                logger.warning(
                    f"⚠ Observatory ({source}): emit_on value '{val}' is not recognised. "
                    f"Valid values: {sorted(_VALID_EMIT_ON)}. This status will never match."
                )
            normalised.append(mapped)
        cfg["emit_on"] = normalised

    # -- environments -----------------------------------------------------
    envs = cfg.get("environments")
    if envs is not None and not isinstance(envs, list):
        logger.warning(f"⚠ Observatory ({source}): 'environments' should be a list, got {type(envs).__name__}.")

    # -- layers -----------------------------------------------------------
    layers = cfg.get("layers")
    if layers is not None and not isinstance(layers, list):
        logger.warning(f"⚠ Observatory ({source}): 'layers' should be a list, got {type(layers).__name__}.")

    # -- include_quarantine_sample ----------------------------------------
    iqs = cfg.get("include_quarantine_sample")
    if iqs is not None and not isinstance(iqs, bool):
        logger.warning(
            f"⚠ Observatory ({source}): 'include_quarantine_sample' should be true/false, "
            f"got {type(iqs).__name__} '{iqs}'."
        )
        cfg["include_quarantine_sample"] = bool(iqs)

    logger.info(
        f"✅ Observatory ({source}): config validated\n"
        f"    ↳ endpoint     : {cfg.get('endpoint', 'MISSING')}\n"
        f"    ↳ emit_on      : {cfg.get('emit_on', ['success', 'partial', 'failed'])}\n"
        f"    ↳ environments : {cfg.get('environments', [])}\n"
        f"    ↳ layers       : {cfg.get('layers', [])}"
    )
    return cfg


# ── Storage addressing modes ─────────────────────────────────────────────────
# How a contract's targets are ADDRESSED, which is a property of the addressing
# scheme rather than of any one platform:
#
#   "catalog" — catalog-addressed (`catalog.schema.table`). True of Unity Catalog,
#               Snowflake, BigQuery, Fabric and DuckLake alike.
#   "path"    — location-addressed (`abfss://`, `s3://`, or a local directory).
#
# The former names were "uc" and "direct". "uc" named ONE vendor's product for a
# behaviour every warehouse shares, so a Snowflake user had to pick an option
# referring to a Databricks catalog they do not have; "direct" named no scheme at
# all. Both still work — see `normalize_storage_mode`.
STORAGE_MODES: Tuple[str, ...] = ("catalog", "path")

_STORAGE_MODE_ALIASES: Dict[str, str] = {
    "uc": "catalog",
    "unity_catalog": "catalog",
    "direct": "path",
}


def normalize_storage_mode(value: Optional[str]) -> str:
    """Resolve a storage mode to its canonical name.

    Accepts the legacy ``uc``/``direct`` spellings (with a deprecation warning) and
    is case-insensitive. Anything else RAISES: the previous code compared with
    ``== "uc"`` and ``== "direct"``, so an unrecognised value such as ``"UC"`` matched
    neither branch and silently took a third, undefined path — resolving every target
    the wrong way while looking correct in the config.
    """
    if value is None:
        return "catalog"
    cleaned = str(value).strip().lower()
    if cleaned in STORAGE_MODES:
        return cleaned
    if cleaned in _STORAGE_MODE_ALIASES:
        canonical = _STORAGE_MODE_ALIASES[cleaned]
        logger.warning(
            f"storage_mode='{value}' is deprecated - use '{canonical}'. "
            f"'{canonical}' names how targets are addressed rather than one vendor's "
            f"catalog, so it reads correctly on every supported platform."
        )
        return canonical
    raise ValueError(
        f"Unknown storage_mode '{value}'. Valid values: {', '.join(STORAGE_MODES)} "
        f"(deprecated aliases: {', '.join(sorted(_STORAGE_MODE_ALIASES))})."
    )


class DomainRegistry(BaseModel):
    """
    Typed representation of a Data Mesh Domain Registry (e.g., _registry.yaml).
    """

    domain: str
    system: str
    storage_mode: str = "catalog"  # "catalog" (catalog.schema.table) | "path" (storage URI)
    # Layer aliases — override to rename medallion layers (e.g. bronze_layer: "raw")
    bronze_layer: str = "bronze"
    silver_layer: str = "silver"
    gold_layer: str = "gold"
    ownership: Dict[str, Any] = Field(default_factory=dict)
    slo: RegistrySLO = Field(default_factory=RegistrySLO)
    storage: RegistryStorage = Field(default_factory=RegistryStorage)
    contracts: List[RegistryContract] = Field(default_factory=list)
    cloud: CloudReporting = Field(default_factory=CloudReporting)
    environments: Dict[str, EnvironmentConfig] = Field(default_factory=dict)
    # System-level defaults — inherited by contracts that don't define their own
    compliance: Dict[str, Any] = Field(default_factory=dict)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    lineage: Dict[str, Any] = Field(default_factory=dict)
    quarantine: Dict[str, Any] = Field(default_factory=dict)
    materialization: Dict[str, Any] = Field(default_factory=dict)  # per-layer defaults
    notifications_enabled: bool = True  # global switch to disable all system/domain/contract notifications
    notifications: List[Dict[str, Any]] = Field(default_factory=list)  # system-wide notification channels
    server: Dict[str, Any] = Field(default_factory=dict)  # per-layer server config
    cost: Dict[str, Any] = Field(default_factory=dict)  # cost observability config
    observatory: Dict[str, Any] = Field(default_factory=dict)  # observatory telemetry config
    retention: Dict[str, str] = Field(default_factory=dict)  # ISO 8601 periods per layer, e.g. {bronze: P7D}
    # Cross-domain lineage: upstream tables not managed by this registry
    external_sources: List[Dict[str, Any]] = Field(default_factory=list)
    # What the system IS: name, kind, vendor, formats (OLC `source_system`). Read, not acted on.
    source_system: Dict[str, Any] = Field(default_factory=dict)

    # Internal state
    _registry_dir: Optional[Path] = None
    # entity -> {dotted path: Provenance} for the system -> contract ownership fold.
    # Populated by from_yaml; lets a caller explain why a contract has the owner it has.
    _ownership_provenance: Dict[str, Any] = {}
    _inferred_dependencies: Dict[str, List[str]] = {}
    # Contracts listed and enabled whose file is not there, with the path looked for. Tools that
    # only read the registry carry on without them; a pipeline run fails them by name.
    _missing_contracts: List[Tuple[RegistryContract, str]] = []

    @model_validator(mode="after")
    def validate_unique_entities(self) -> "DomainRegistry":
        entity_layers = {}
        for c in self.contracts:
            if c.entity in entity_layers:
                raise ValueError(
                    f"Duplicate contract entity found: '{c.entity}'. "
                    f"Entities must be globally unique across the contract list. "
                    f"Found in layer '{entity_layers[c.entity]}' and '{c.layer}'."
                )
            entity_layers[c.entity] = c.layer
        return self

    @classmethod
    def from_yaml(cls, path: str, environment: str = "dev", storage_mode: str = "catalog") -> "DomainRegistry":
        """
        Load a registry from a YAML file, resolving environment tokens and contract paths.

        Parameters
        ----------
        path : str
            Path to the registry YAML file.
        environment : str
            Environment name to resolve (e.g. "dev", "staging", "prod").
        storage_mode : str
            ``"catalog"`` — targets are catalog-addressed (``catalog.schema.table``),
            as on Unity Catalog, Snowflake, BigQuery or Fabric.  ``"path"`` — targets
            are location-addressed under ``storage.external_location_root``
            (``abfss://``, ``s3://`` or a local directory).
            The legacy ``"uc"``/``"direct"`` spellings still work, with a warning.
        """
        # Canonicalise before anything reads it: the legacy uc/direct spellings and
        # any casing all collapse here, so no downstream comparison has to know about
        # aliases and an unknown value fails loudly rather than matching no branch.
        storage_mode = normalize_storage_mode(storage_mode)

        yaml_path = Path(path)
        if not yaml_path.exists():
            raise FileNotFoundError(f"Registry not found: {yaml_path}")

        with open(yaml_path, "r", encoding="utf-8") as f:
            raw = load_yaml(f)

        # ── Domain-level inheritance ──────────────────────────────────────
        # Walk up to a sibling _domain.yaml and fold its defaults under this system.
        # The merge rules (inheritable deep-merge/concat, identity-scalar domain-lock,
        # cost.currency authority) live in the shared `registry.merge` module so the
        # runtime and the standalone provenance resolver can never drift. Trial-validation
        # against this model is passed through, so an incompatible domain default is
        # skipped and the system value retained — identical to the previous inline logic.
        from lakelogic.registry.keys import IDENTITY_SCALARS_ORDER

        domain_yaml_path = yaml_path.parent.parent / "_domain.yaml"
        if domain_yaml_path.exists():
            with open(domain_yaml_path, "r", encoding="utf-8") as df:
                domain_raw = load_yaml(df) or {}
            logger.info(f"Domain config inherited from {domain_yaml_path}")

            def _accepts(candidate: Dict[str, Any]) -> bool:
                try:
                    cls.model_validate(candidate)
                    return True
                except Exception:
                    return False

            # Preserve the operator-facing mismatch warnings (the resolution behaviour
            # itself is inside merge_domain_system).
            for key in IDENTITY_SCALARS_ORDER:
                dv, sv = domain_raw.get(key), raw.get(key)
                if dv is not None and sv is not None and dv != sv:
                    logger.warning(
                        f"  ⚠ Config mismatch: _system.yaml has {key}='{sv}' "
                        f"but _domain.yaml has {key}='{dv}'. Domain value takes precedence."
                    )
            d_cur = (domain_raw.get("cost") or {}).get("currency")
            s_cur = (raw.get("cost") or {}).get("currency")
            if d_cur and s_cur and d_cur != s_cur:
                logger.warning(
                    f"  ⚠ Cost currency mismatch: system '{s_cur}' vs domain '{d_cur}'. "
                    f"Domain currency '{d_cur}' used for roll-ups; system rates still apply."
                )

            raw, _ = merge_domain_system(
                raw,
                domain_raw,
                system_file=str(yaml_path),
                domain_file=str(domain_yaml_path),
                validate=_accepts,
            )

        # ── Validate observatory config early ──────────────────────────
        if raw.get("observatory") and isinstance(raw["observatory"], dict):
            raw["observatory"] = _validate_observatory_config(raw["observatory"], source=str(yaml_path.name))

        # Parse into typed model
        registry = cls.model_validate(raw)
        registry.storage_mode = storage_mode
        registry._registry_dir = yaml_path.parent

        # 1. Resolve environment bindings
        env_config = registry.environments.get(environment)
        if not env_config:
            logger.warning(f"Environment '{environment}' not defined in registry; skipping dynamic substitutions.")
            sub_map = {}
        else:
            sub_map = env_config.model_dump(exclude_none=True)

        # 2. Inject environment tokens + registry-level vars into storage paths
        sub_map.setdefault("domain", registry.domain)
        sub_map.setdefault("system", registry.system)
        sub_map.setdefault("bronze_layer", registry.bronze_layer)
        sub_map.setdefault("silver_layer", registry.silver_layer)
        sub_map.setdefault("gold_layer", registry.gold_layer)

        # Self-resolve: allow env values to reference each other,
        # e.g. storage_root: "abfss://nondelta@{storage_account}.dfs..."
        #      data_root:    "abfss://{domain}@{storage_account}.dfs..."
        for _pass in range(2):  # two passes handles chained refs
            sub_map = {
                k: v.format_map(defaultdict(lambda: None, **sub_map)) if isinstance(v, str) and "{" in v else v
                for k, v in sub_map.items()
            }
        if sub_map:
            # Per-contract placeholders (`{table}`, `{entity}`, `{dataset}`) are filled when each
            # contract runs (e.g. `runner.quarantine_table_name`), so they are kept as written
            # here, not reported as unresolvable: "{domain}_{table}" is valid, not a mistake.
            _per_contract = {"table", "entity", "dataset"}

            class _Keep(dict):
                def __missing__(self, key):
                    if key not in _per_contract:
                        raise KeyError(key)
                    return "{" + key + "}"

            for field, val in registry.storage.model_dump().items():
                if isinstance(val, str) and "{" in val:
                    try:
                        new_val = val.format_map(_Keep(sub_map))
                        setattr(registry.storage, field, new_val)
                    except KeyError as e:
                        logger.warning(f"Could not resolve template var {e} in storage.{field}: {val}")

        # 2a. A local run reads its landed files from a local folder: with LAKELOGIC_LANDING_ROOT set,
        #     a system lands at <root>/<domain>/<system>, whatever the declared (cloud) landing is.
        #     Unset (every platform run) = untouched. Pairs with LAKELOGIC_TABLE_ROOT.
        _local_landing = os.environ.get(LOCAL_LANDING_ROOT_ENV, "").strip()
        if _local_landing:
            _sys_landing = _local_landing.rstrip("/\\") + f"/{registry.domain}/{registry.system}"
            registry.storage.landing_root = _sys_landing
            if registry.storage.landing_path:
                registry.storage.landing_path = _sys_landing
            # Logs and stream checkpoints ({log_root}) go local too. Left on the cloud path, a
            # checkpoint lands in one shared folder and every later run reads nothing.
            _local_logs = (
                os.environ.get("LAKELOGIC_CHECKPOINT_ROOT", "").strip()
                or os.environ.get("LAKELOGIC_TABLE_ROOT", "").strip()
                or _local_landing
            )
            registry.storage.log_root = _local_logs.rstrip("/\\") + f"/_logs/{registry.domain}/{registry.system}"

        # 2b. Resolve template vars in system-level quarantine, metadata, lineage
        #     These may reference resolved storage fields (e.g. {quarantine_path}).
        _full_vars = dict(sub_map)
        for field, val in registry.storage.model_dump().items():
            if val is not None:
                _full_vars[field] = val
        for section_name in ("quarantine", "metadata", "lineage", "compliance", "observatory"):
            section = getattr(registry, section_name, None)
            if section and isinstance(section, dict):
                setattr(registry, section_name, _resolve_placeholders(section, _full_vars))
        # Resolve notifications list (URLs may contain placeholders)
        if registry.notifications:
            registry.notifications = _resolve_placeholders(registry.notifications, _full_vars)

        # 3. Resolve actual DataContracts and absolute paths
        _ownership_provenance: Dict[str, Any] = {}
        registry._missing_contracts = []

        for c in registry.contracts:
            if not c.enabled:
                continue

            # Resolve {domain}/{system}/{*_layer} placeholders in the contract path.
            # IMPORTANT: Layer aliases (bronze_layer, silver_layer, gold_layer) control
            # table and storage naming — NOT file discovery.  Contract paths on disk use
            # the canonical layer names (bronze, silver, gold), so we resolve {*_layer}
            # placeholders to those literals here.  The alias values are still applied
            # inside contract *content* (e.g. info.table_name) at the storage_vars step.
            resolved_contract_path = c.path
            if "{" in resolved_contract_path:
                resolved_contract_path = resolved_contract_path.replace("{domain}", registry.domain)
                resolved_contract_path = resolved_contract_path.replace("{system}", registry.system)
                resolved_contract_path = resolved_contract_path.replace("{bronze_layer}", "bronze")
                resolved_contract_path = resolved_contract_path.replace("{silver_layer}", "silver")
                resolved_contract_path = resolved_contract_path.replace("{gold_layer}", "gold")

            # Resolve the absolute path relative to the registry file
            c_path = Path(resolved_contract_path)
            if not c_path.is_absolute() and registry._registry_dir:
                c_path = registry._registry_dir / c_path

            if not c_path.exists():
                logger.warning(f"Contract file not found: {c_path}")
                c.enabled = False
                registry._missing_contracts.append((c, str(c_path)))
                continue

            c.resolved_path = str(c_path)

            # Load the actual contract content
            with open(c_path, "r", encoding="utf-8") as rf:
                c_dict = load_yaml(rf)
                c_dict["__file__"] = str(c_path)  # Inject original path

                # Resolve storage placeholders ({landing_root}, {bronze_root}, etc.)
                # in all string values within the contract dict.
                # Prefer _path (cloud) over _root (Databricks Volume) when available.
                storage_vars = {}
                for field, val in registry.storage.model_dump().items():
                    if val is not None:
                        storage_vars[field] = val
                # Include registry-level vars so contract content
                # (e.g. info.table_name: "{silver_layer}_{system}_sessions")
                # gets fully resolved.
                storage_vars["domain"] = registry.domain
                storage_vars["system"] = registry.system
                storage_vars["bronze_layer"] = registry.bronze_layer
                storage_vars["silver_layer"] = registry.silver_layer
                storage_vars["gold_layer"] = registry.gold_layer
                # Inject lineage column names so contracts can reference them
                # as {timestamp_column_name}, {source_column_name}, etc.
                if registry.lineage:
                    for lk, lv in registry.lineage.items():
                        if isinstance(lv, str):
                            storage_vars.setdefault(lk, lv)
                storage_vars.update(sub_map)  # env vars (catalog, storage_account, etc.)
                # In "path" mode (Azure Functions / non-Spark), override catalog
                # _root variables with their ADLS _path equivalents so that
                # contracts resolve to cloud storage URIs.
                # In "catalog" mode (Databricks et al), keep _root values as-is.
                if storage_mode == "path":
                    _root_to_path = {
                        "landing_root": "landing_path",
                        "contract_root": "contract_path",
                        "bronze_root": "bronze_path",
                        "silver_root": "silver_path",
                        "gold_root": "gold_path",
                        "log_root": "log_path",
                    }
                    for root_key, path_key in _root_to_path.items():
                        path_val = storage_vars.get(path_key)
                        if path_val:
                            storage_vars[root_key] = path_val

                c_dict = _resolve_placeholders(c_dict, storage_vars)

                # Inject system-level compliance defaults and validate residency
                if registry.compliance:
                    if not c_dict.get("compliance"):
                        c_dict["compliance"] = dict(registry.compliance)
                    else:
                        c_dict["compliance"] = _deep_merge(dict(registry.compliance), c_dict["compliance"])

                # Check data residency against environment region
                c_compliance = c_dict.get("compliance", {})
                c_residency = c_compliance.get("data_residency")
                if c_residency and env_config and getattr(env_config, "region", None):
                    if c_residency.upper() != env_config.region.upper():
                        logger.warning(
                            f"⚠ Compliance Violation [{c.entity}]: Requires '{c_residency.upper()}' data residency, "
                            f"but target environment '{environment}' is '{env_config.region.upper()}'."
                        )

                # Inject system-level metadata defaults (e.g. run_log_dir)
                if not c_dict.get("metadata"):
                    c_dict["metadata"] = {}

                # Propagate the registry's active environment into each
                # contract's metadata so the processor's _resolved_environment
                # picks it up (was None → "unknown" otherwise, which broke
                # observatory environment-filter matches like
                # `environments: [dev, prod, staging, local, local_polars]`).
                # setdefault so per-contract overrides still win.
                if environment:
                    c_dict["metadata"].setdefault("environment", environment)

                if registry.metadata:
                    for k, v in registry.metadata.items():
                        c_dict["metadata"].setdefault(k, v)

                # Inject system-level cost config into metadata so the processor can access it
                if registry.cost:
                    if not c_dict["metadata"].get("cost"):
                        c_dict["metadata"]["cost"] = dict(registry.cost)
                    else:
                        c_dict["metadata"]["cost"] = _deep_merge(dict(registry.cost), c_dict["metadata"]["cost"])

                # Resolve any remaining placeholders in metadata values
                c_dict["metadata"] = _resolve_placeholders(c_dict["metadata"], storage_vars)

                # Inject system-level lineage, quarantine, and observatory defaults
                for section in ("lineage", "quarantine", "observatory"):
                    sys_cfg = getattr(registry, section, None)
                    if sys_cfg:
                        if not c_dict.get(section):
                            c_dict[section] = dict(sys_cfg)
                        else:
                            for k, v in sys_cfg.items():
                                c_dict[section].setdefault(k, v)

                # Inject registry-level ownership — the third step of the ownership
                # chain (domain -> system -> data product). Unlike the sections above this
                # is a DEEP merge: a contract that names its own business_owner.user must
                # still inherit the domain's business_owner.group, so a shallow setdefault
                # on the `ownership` key would silently drop the inherited siblings.
                if registry.ownership:
                    c_dict["ownership"], _own_prov = merge_scope(
                        dict(registry.ownership),
                        c_dict.get("ownership") or {},
                        key="ownership",
                        declared_file=f"contract:{c.entity}",
                    )
                    _ownership_provenance[c.entity] = _own_prov

                # Ensure the contract's own observatory block resolves env vars
                # and normalizes correctly.
                if "observatory" in c_dict and isinstance(c_dict["observatory"], dict):
                    c_dict["observatory"] = _validate_observatory_config(
                        c_dict["observatory"], source=f"Contract: {c.entity}"
                    )

                # Inject system-level materialization defaults
                # 1. Global defaults (materialization._all) — apply to all layers
                # 2. Per-layer defaults (materialization.{layer}) — override globals
                if registry.materialization:
                    _global_mat = registry.materialization.get("_all", {})
                    _layer_mat = registry.materialization.get(c.layer, {})

                    # Merge: global base ← layer overrides
                    _combined = {**_global_mat, **_layer_mat}

                    if _combined:
                        if not c_dict.get("materialization"):
                            c_dict["materialization"] = dict(_combined)
                        else:
                            for k, v in _combined.items():
                                c_dict["materialization"].setdefault(k, v)

                # Inject arbitrary extra fields from _system.yaml's contract array
                # (e.g. pipeline configs like schedule/frequency)
                extras = c.model_extra or {}
                for k, v in extras.items():
                    if k not in c_dict:
                        c_dict[k] = _resolve_placeholders(v, storage_vars)
                    elif isinstance(v, dict) and isinstance(c_dict[k], dict):
                        for sub_k, sub_v in v.items():
                            c_dict[k].setdefault(sub_k, _resolve_placeholders(sub_v, storage_vars))

                c.contract_dict = c_dict

        # A contract's `source` and `links` already say what it reads; `depends_on` need only
        # state what they do not. Inferred here, once, so ordering, parallel waves and the
        # impact report all see the same dependencies.
        from lakelogic.pipeline.impact import infer_dependencies

        inferred = infer_dependencies(registry.contracts)
        registry._inferred_dependencies = inferred
        for entity, names in sorted(inferred.items()):
            logger.debug("depends_on inferred from source/links: {} -> {}", entity, ", ".join(names))

        registry._ownership_provenance = _ownership_provenance

        return registry

    def get_active_contracts(self, layer: Optional[str] = None) -> List[RegistryContract]:
        """
        Return the list of enabled contracts, optionally filtered by medallion layer.
        """
        active = [c for c in self.contracts if c.enabled and c.contract_dict]
        if layer:
            active = [c for c in active if c.layer == layer]
        return active
