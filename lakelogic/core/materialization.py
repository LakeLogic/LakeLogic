from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from collections.abc import Mapping
from copy import copy
from typing import Any, Dict, Iterable, List, Optional, Tuple
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import uuid4
import os
import re
import shutil

from loguru import logger

from lakelogic.engines.duckdb_version import first_row

# Canonical SCD2 "beginning-of-time" sentinel: a record's FIRST version opens here
# unless the contract overrides ``effective_from_default``. Date-only (no time) so it
# is represented identically on every engine — Spark stores SCD2 dates as timestamps
# and a pre-1970 sub-day value loses its time under LMT/timezone conversion, whereas a
# plain date round-trips cleanly. A new record's first version starts at this default,
# NOT at its own event timestamp.
SCD2_DEFAULT_EFFECTIVE_FROM = "1900-01-01"


def _is_remote_path(path) -> bool:
    """Return True if the path is a cloud storage URI (ADLS, S3, GCS).

    Delegates to :func:`lakelogic.core.paths.is_uri_path`.
    """
    from lakelogic.core.paths import is_uri_path

    return is_uri_path(str(path))


def _holds_data(target: Any) -> bool:
    """Whether a write target already holds data, asked of the storage itself.

    Append, merge and SCD2 read what is there before writing. A cloud target used to answer
    "no" without looking (``URIPath.exists`` is always False), so on Polars/DuckDB an append or
    merge to a Parquet/CSV/JSON file in ADLS/S3/GCS REPLACED it with only the new rows (found
    2026-10-14). A cloud path is checked through fsspec; if the storage cannot be asked, the run
    stops, because "could not tell" must never be read as "empty".
    """
    uri = str(target)
    # A local folder can arrive wrapped as URIPath (a `table:` target resolved under
    # LAKELOGIC_TABLE_ROOT). Ask the disk: fsspec is an optional extra, and without it a
    # plain local merge stopped with "could not tell whether ... holds data".
    if not isinstance(target, URIPath) or not _is_remote_path(uri):
        return Path(uri).exists()
    try:
        import fsspec

        fs, path = fsspec.core.url_to_fs(uri)
        return bool(fs.exists(path))
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(
            f"Could not tell whether {uri} already holds data ({type(exc).__name__}: {exc}). The run "
            f"stopped rather than risk overwriting it; check the storage credentials for fsspec."
        ) from exc


class URIPath:
    """Lightweight Path-compatible wrapper for cloud URIs and table: references.

    Prevents ``pathlib.Path`` from corrupting forward slashes to backslashes
    on Windows while supporting all Path-like operations used by the
    materialization pipeline (``/``, ``str()``, ``exists()``, ``mkdir()``, etc.).
    """

    def __init__(self, uri: str) -> None:
        self._uri = str(uri)

    # ── Path-like interface ──────────────────────────────────────────────────
    def __str__(self) -> str:
        return self._uri

    def __repr__(self) -> str:
        return f"URIPath({self._uri!r})"

    def __fspath__(self) -> str:
        return self._uri

    def __truediv__(self, other) -> "URIPath":
        # Join with forward slash (preserving URI format)
        return URIPath(self._uri.rstrip("/") + "/" + str(other).lstrip("/"))

    @property
    def suffix(self) -> str:
        last = self._uri.rsplit("/", 1)[-1]
        if "." in last:
            return "." + last.rsplit(".", 1)[-1]
        return ""

    @property
    def parent(self) -> "URIPath":
        if "/" in self._uri:
            return URIPath(self._uri.rsplit("/", 1)[0])
        return self

    @property
    def name(self) -> str:
        return self._uri.rsplit("/", 1)[-1]

    def exists(self) -> bool:
        return False  # Cloud paths require fsspec; assume not local

    def is_dir(self) -> bool:
        return False

    def mkdir(self, **kwargs) -> None:
        pass  # Cloud dirs are created on write

    def joinpath(self, *args) -> "URIPath":
        result = self
        for a in args:
            result = result / a
        return result

    def with_suffix(self, suffix: str) -> "URIPath":
        if self.suffix:
            base = self._uri[: -len(self.suffix)]
        else:
            base = self._uri
        return URIPath(base + suffix)


def _build_storage_options(
    storage_options: Optional[Dict[str, str]] = None,
) -> Optional[Dict[str, str]]:
    """
    Build cloud storage_options from environment variables if not provided.

    Supports three cloud providers:

    **Azure ADLS** (abfss://, abfs://):
        AZURE_STORAGE_ACCOUNT      — storage account name
        AZURE_CLIENT_ID            — service principal app/client ID
        AZURE_CLIENT_SECRET        — service principal secret
        AZURE_TENANT_ID            — Azure AD tenant ID
        AZURE_STORAGE_ACCOUNT_KEY  — (alternative) account key auth

    **AWS S3** (s3://, s3a://):
        AWS_ACCESS_KEY_ID      — IAM access key
        AWS_SECRET_ACCESS_KEY  — IAM secret key
        AWS_SESSION_TOKEN      — (optional) STS session token
        AWS_REGION             — (optional) AWS region

    **Google Cloud Storage** (gs://, gcs://):
        GOOGLE_SERVICE_ACCOUNT_KEY     — path to JSON service account key file
        GOOGLE_APPLICATION_CREDENTIALS — (alternative) path to JSON key file

    If ``storage_options`` is already provided, it is returned as-is.
    If required env vars are missing, returns None (local mode).
    """
    if storage_options:
        return storage_options

    opts: Dict[str, str] = {}

    # ── Azure ADLS ────────────────────────────────────────────────
    account = os.getenv("AZURE_STORAGE_ACCOUNT")
    client = os.getenv("AZURE_CLIENT_ID")
    secret = os.getenv("AZURE_CLIENT_SECRET")
    tenant = os.getenv("AZURE_TENANT_ID")
    account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")

    if client and secret and tenant:
        opts = {
            "client_id": client,
            "client_secret": secret,
            "tenant_id": tenant,
        }
        if account:
            opts["account_name"] = account
        return opts
    if account_key:
        opts = {"account_key": account_key}
        if account:
            opts["account_name"] = account
        return opts


def _get_pyarrow_schema(dt) -> Any:
    """Robustly extract a native PyArrow Schema from a DeltaTable across all deltalake versions.

    - deltalake < 0.18: dt.schema().to_pyarrow() returns native pyarrow types.
    - deltalake >= 0.18: dt.schema().to_pyarrow() returns incompatible arro3 types,
      but dt.schema() implements the PyCapsule API (__arrow_c_schema__) so pa.schema() works.
    - dt.to_pyarrow_dataset().schema works in all versions but requires fsspec setup for remote.
    """
    import pyarrow as pa

    raw = dt.schema()

    if hasattr(raw, "to_pyarrow"):
        s = raw.to_pyarrow()
        if s and getattr(s.field(0).type, "__module__", "").startswith("pyarrow"):
            return s

    try:
        return pa.schema(raw)
    except TypeError:
        pass

    return dt.to_pyarrow_dataset().schema

    # ── AWS S3 ────────────────────────────────────────────────────
    aws_key = os.getenv("AWS_ACCESS_KEY_ID")
    aws_secret = os.getenv("AWS_SECRET_ACCESS_KEY")
    if aws_key and aws_secret:
        opts = {
            "AWS_ACCESS_KEY_ID": aws_key,
            "AWS_SECRET_ACCESS_KEY": aws_secret,
        }
        aws_token = os.getenv("AWS_SESSION_TOKEN")
        if aws_token:
            opts["AWS_SESSION_TOKEN"] = aws_token
        aws_region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
        if aws_region:
            opts["AWS_REGION"] = aws_region
        return opts

    # ── Google Cloud Storage ──────────────────────────────────────
    gcs_key = os.getenv("GOOGLE_SERVICE_ACCOUNT_KEY") or os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if gcs_key:
        return {"service_account_key": gcs_key}

    return None


def _resolve_external_location(location: Optional[str]) -> Optional[str]:
    """
    Resolve an external location value, expanding env-var placeholders.

    Args:
        location: Raw location string, may use ``env:VAR`` or ``${ENV:VAR}`` syntax.

    Returns:
        Resolved location string, or None.
    """
    if not location:
        return None
    resolved = _resolve_env_value(location)
    return resolved if resolved else location


def _spark_save_as_table(  # pragma: no cover
    writer,
    table_name: str,
    mode: str,
    location: Optional[str] = None,
) -> None:
    """
    Write a Spark DataFrame to a Unity Catalog table, optionally at an external location.

    For external locations, data is written directly to the path via ``save()``
    then the table is registered in UC via ``CREATE TABLE ... USING DELTA LOCATION``.
    This avoids issues with ``saveAsTable`` + ``option("path")`` on Unity Catalog
    which fails when the table doesn't exist or has inconsistent metadata.

    Args:
        writer: Spark DataFrameWriter (already configured with format, partitionBy, etc.)
        table_name: Fully qualified UC table name (catalog.schema.table).
        mode: Spark write mode ('append', 'overwrite').
        location: Optional external storage URI.
    """
    if location:
        resolved_loc = _resolve_external_location(location)
        logger.debug(f"Writing to external location for `{table_name}`")

        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()

        # Ensure the UC schema exists
        parts = table_name.split(".")
        if len(parts) >= 2:
            schema_ref = ".".join(parts[:-1])
            try:
                spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_ref}")
            except Exception as e:
                logger.debug(f"Schema creation skipped: {e}")

        # Write data directly to the external storage path.
        #
        # DISABLE DELETION VECTORS AT WRITE TIME so the Delta protocol never advertises the
        # `deletionVectors` reader feature.
        #
        # THE ORIGINAL REASON IS NO LONGER THE REASON. This was added because delta-rs
        # (Polars/DuckDB) could not read such tables at all. Re-measured on deltalake 1.6.3
        # / polars 1.40.1, that is fixed: `pl.read_delta` and duckdb's `delta_scan` both
        # read a table with materialised deletion vectors correctly.
        #
        # What still breaks is `DeltaTable.to_pyarrow_table()` / `.to_pyarrow_dataset()` —
        # "requires reader feature 'deletionVectors' ... not supported using pyarrow
        # Datasets". This framework calls those in ~17 places across materialization,
        # processor, run_log, delta_adapter, the duckdb/polars engines and runner, and
        # exactly ONE of them (`core/delta_compat`) catches the failure and falls back. The
        # other sixteen would raise. The SaaS reader hits the same wall on its run-log
        # tables (`medallion_verify`, `medallion_lakehouse_run_log`).
        #
        # WHEN THIS CAN GO: once those call sites move off `to_pyarrow_*`, or delta-rs
        # supports DVs there AND the `deltalake` floor in pyproject is raised past the
        # first version that does. Re-testing only Polars will show a green light that
        # the other sixteen callers do not share.
        #
        # A writer-level option is honoured on serverless, where the session-default conf
        # (spark.databricks.delta.properties.defaults.enableDeletionVectors) is silently
        # ignored.
        writer.option("delta.enableDeletionVectors", "false").mode(mode).save(resolved_loc)

        # Register (or confirm) the table in UC pointing to that location
        try:
            spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{resolved_loc}'")
        except Exception as e:
            logger.debug(f"Table registration skipped (may already exist): {e}")
    else:
        # Same DV-disable for managed-table writes, same reasoning (see external branch).
        writer.option("delta.enableDeletionVectors", "false").mode(mode).saveAsTable(table_name)


def _spark_partition_columns(  # pragma: no cover
    spark, df: Any, target: str, partition_by: Optional[List[str]], output_format: str
) -> List[str]:
    """The ``partitionBy`` columns a Spark write should use for ``target``.

    Two things went wrong without this:

    * Columns the data lacks are pruned (``_system.yaml`` declares a superset shared across
      contracts) — as the append/overwrite path always did.
    * An EXISTING Delta table keeps the layout it was created with. Delta refuses a write whose
      ``partitionBy`` differs from the table's (``Partition columns do not match``), for append
      AND overwrite, so declaring ``partition_by`` on a live table used to fail every write
      until someone dropped it. The table's own layout is used instead, with a warning naming
      the rebuild that applies the new one.
    """
    wanted = [str(c) for c in (partition_by or []) if c]
    if not wanted and str(output_format or "").lower() != "delta":
        return []
    columns = set(df.columns)
    missing = [c for c in wanted if c not in columns]
    if missing:
        logger.warning(
            f"Partition columns not present in data (pruned): {', '.join(missing)}. "
            f"This is expected when _system.yaml defines a superset of partition columns "
            f"shared across multiple contracts."
        )
        wanted = [c for c in wanted if c in columns]
    if str(output_format or "").lower() != "delta":
        return wanted

    is_table = target.startswith("table:")
    ref = target[len("table:") :] if is_table else target
    try:
        if is_table:
            if not spark.catalog.tableExists(ref):
                return wanted
            from lakelogic.core.clustering import _quote

            rows = spark.sql(f"DESCRIBE DETAIL {_quote(ref)}").collect()
        else:
            rows = spark.sql(f"DESCRIBE DETAIL delta.`{ref}`").collect()
    except Exception:
        return wanted  # nothing there yet — the write creates it with the declared layout
    detail = rows[0].asDict() if rows else {}
    if str(detail.get("format") or "").lower() != "delta":
        return wanted
    existing = [str(c) for c in (detail.get("partitionColumns") or [])]
    if not wanted:
        # Nothing declared, but the table HAS a layout (created by DDL or an earlier run):
        # an overwrite without it is refused (DELTA_METADATA_MISMATCH), so keep it.
        return existing if all(c in columns for c in existing) else []
    if existing == wanted or not all(c in columns for c in existing):
        return wanted
    logger.warning(
        f"{ref} is partitioned by [{', '.join(existing) or 'nothing'}] but the contract declares "
        f"partition_by [{', '.join(wanted)}]. Delta cannot change the partitioning of an existing "
        f"table in place, so this write keeps the table's layout. To apply the new one, rebuild the "
        f"table (drop it and reprocess) — or, on Databricks, prefer cluster_by, which is applied "
        f"to existing tables."
    )
    return existing


def _deltars_partition_columns(existing_dt: Any, partition_by: List[str], label: str) -> List[str]:
    """The ``partition_by`` a delta-rs write should use for a table that may already exist.

    delta-rs refuses a write whose partitioning differs from the table's ("Specified table
    partitioning does not match table partitioning"), for append AND overwrite alike — the same
    defect as Spark's, measured against deltalake 1.6.3. So declaring ``partition_by`` on a table
    a pipeline had already created failed every later run. The table's own layout is used
    instead, with a warning naming the rebuild that applies the new one.
    """
    wanted = [str(c) for c in (partition_by or []) if c]
    if not wanted or existing_dt is None:
        return wanted
    try:
        existing = [str(c) for c in (existing_dt.metadata().partition_columns or [])]
    except Exception:  # pragma: no cover - an unreadable table is the write's problem, not ours
        return wanted
    if existing == wanted:
        return wanted
    logger.warning(
        f"{label} is partitioned by [{', '.join(existing) or 'nothing'}] but the contract declares "
        f"partition_by [{', '.join(wanted)}]. Delta cannot change the partitioning of an existing "
        f"table in place, so this write keeps the table's layout. To apply the new one, rebuild the "
        f"table (delete it and reprocess)."
    )
    return existing


def _spark_cluster_path_table(spark, target: str, output_format: str, contract) -> None:  # pragma: no cover
    """Apply the contract's descriptions, then reconcile ``cluster_by``, on a Delta table Spark
    just wrote BY PATH.

    ``_spark_apply_table_metadata`` covers catalog (``table:``) targets only, so a Delta table
    written to a storage path never got its declared clustering. Spark-written tables only: a
    path table created by delta-rs (DDL mode, non-Spark engines) is left alone, because enabling
    liquid clustering adds a writer feature older delta-rs writers cannot write through.
    """
    if str(output_format or "").lower() != "delta" or not contract:
        return
    # A path table (every Fabric lakehouse table) never got the contract's descriptions.
    from lakelogic.core.table_descriptions import apply_spark_descriptions

    apply_spark_descriptions(spark, f"delta.`{target}`", contract, label=target)
    mat = getattr(contract, "materialization", None)
    cluster_by = list(getattr(mat, "cluster_by", None) or []) if mat else []
    if cluster_by:
        from lakelogic.core.clustering import reconcile_delta_clustering

        reconcile_delta_clustering(spark, f"delta.`{target}`", cluster_by, table_label=target)


def _spark_apply_table_metadata(spark, table_name: str, contract) -> None:  # pragma: no cover
    """
    Apply column comments and table properties to a Spark/Databricks table.

    Reads field descriptions from ``contract.model.fields`` and emits
    ``ALTER TABLE ... ALTER COLUMN ... COMMENT`` for each field with a
    description.  Also applies ``materialization.table_properties`` as
    ``ALTER TABLE ... SET TBLPROPERTIES``.

    This is a best-effort operation; failures are logged but do not
    prevent the materialization from succeeding.

    Args:
        spark: SparkSession.
        table_name: Fully qualified table name.
        contract: DataContract instance.
    """
    # ── Table description + column comments (only what differs) ────────────
    from lakelogic.core.table_descriptions import apply_spark_descriptions

    apply_spark_descriptions(spark, table_name, contract)

    # ── Table properties ────────────────────────────────────────────────────
    mat = getattr(contract, "materialization", None)
    table_props = getattr(mat, "table_properties", None) if mat else None
    if table_props:
        props = ", ".join(f"'{k}' = '{v}'" for k, v in table_props.items())
        sql = f"ALTER TABLE {table_name} SET TBLPROPERTIES ({props})"
        try:
            spark.sql(sql)
            logger.info(f"Applied table properties to {table_name}: {list(table_props.keys())}")
        except Exception as exc:
            logger.debug(f"Could not set table properties on {table_name}: {exc}")

    # ── Liquid clustering ───────────────────────────────────────────────────
    # This runs after every Spark write to a catalog table, which is the only point a table is
    # guaranteed to exist. `cluster_by` otherwise reached Databricks only through DDL mode's
    # CREATE TABLE — a table created by its first write, or one that already existed, was never
    # clustered. Reconciles and never raises; see lakelogic/core/clustering.py.
    cluster_by = list(getattr(mat, "cluster_by", None) or []) if mat else []
    if cluster_by:
        from lakelogic.core.clustering import reconcile_delta_clustering

        reconcile_delta_clustering(spark, table_name, cluster_by)


def _coerce_declared_temporal(table, contract, existing_schema=None):
    """Text columns the contract declares ``timestamp`` / ``date`` become that type.

    The pandas/polars SCD2 path builds ``effective_from`` / ``effective_to`` as text
    ("1900-01-01", "9999-12-31", an ISO "now" with a ``+00:00`` offset) and the partitioned
    write converted the frame straight to Arrow, so the dimension landed with STRING dates
    where the contract — and the Spark path — have timestamps. A fact joining it on
    ``dropoff_at >= effective_from`` then failed on every row.

    Per column, and only when every non-null value parses: a column that will not parse is
    left as it was rather than nulled. A column the EXISTING table holds as text is left as
    text, so a table an older version wrote keeps accepting writes.
    """
    import pyarrow as pa

    if contract is None:
        return table
    try:
        from lakelogic.core.ddl import _get_fields, _resolve_arrow_type

        declared = {f.name: _resolve_arrow_type(f.type) for f in (_get_fields(contract) or []) if f.type}
    except Exception:  # noqa: BLE001 - no usable field list: nothing to coerce
        return table
    # SCD2's own interval columns are timestamps even though no contract declares them: they
    # landed as STRING (mixed "1900-01-01" / "2026-02-01T00:00:00") on the polars/pandas path,
    # so `_version` and any `>= effective_from` join sorted text (fresh-agent test, 2026-11-18).
    for name in _scd2_interval_columns(contract):
        declared.setdefault(name, pa.timestamp("us"))
    existing = {f.name: f.type for f in existing_schema} if existing_schema is not None else {}
    for i, field in enumerate(table.schema):
        target = declared.get(field.name)
        if target is None or not (pa.types.is_timestamp(target) or pa.types.is_date32(target)):
            continue
        if not (pa.types.is_string(field.type) or pa.types.is_large_string(field.type)):
            continue
        if field.name in existing and (
            pa.types.is_string(existing[field.name]) or pa.types.is_large_string(existing[field.name])
        ):
            continue
        # Parsed one value at a time with the standard library, NOT pandas: pandas holds
        # nanoseconds, which end in 2262, so the open-ended "9999-12-31" every current SCD2
        # row carries came back NaT and the whole column was left as text (2026-10-23).
        parsed = [_parse_iso_temporal(v) for v in table.column(i).to_pylist()]
        raw = table.column(i).to_pylist()
        if sum(p is None for p in parsed) != sum(v is None for v in raw):
            logger.warning(
                f"Column '{field.name}' is declared {target} but holds values that do not parse; left as text"
            )
            continue
        if pa.types.is_date32(target):
            col = pa.array([p.date() if p else None for p in parsed], type=pa.date32())
        else:
            col = pa.array(parsed, type=target)
        table = table.set_column(i, pa.field(field.name, col.type), col)
    return table


def _cast_rounding(column: Any, target: Any) -> Any:
    """``column`` cast to ``target``; a decimal with more places than the target holds is rounded
    (half up, as Spark and SQL databases store it). Arrow's own cast refuses it ("would cause data
    loss"), so a tax of 2.15950 could not be written to a ``decimal(18,2)`` column at all."""
    import pyarrow as pa
    import pyarrow.compute as pc

    if pa.types.is_decimal(column.type) and pa.types.is_decimal(target) and target.scale < column.type.scale:
        if pa.types.is_decimal128(column.type):
            # Room for the digit a round-up can add: 9.995 -> 10.00.
            column = column.cast(pa.decimal128(38, column.type.scale))
        column = pc.round(column, ndigits=target.scale, round_mode="half_towards_infinity")
    return column.cast(target)


def _decimals_as_stored(table: Any, stored: Any, contract: Any) -> Any:
    """Decimal columns of ``table`` in the decimal type they have in the ``stored`` table.

    Says so when digits are dropped from a column the contract does not declare: the table's type
    came from its first write, and declaring the column is how to keep the digits. Values that do
    not fit the stored type are left for the writer to report.
    """
    import pyarrow as pa

    if stored is None:
        return table
    types = {f.name: f.type for f in stored}
    declared = {getattr(f, "name", None) for f in getattr(getattr(contract, "model", None), "fields", None) or []}
    for i, field in enumerate(table.schema):
        want = types.get(field.name)
        if want is None or want == field.type or not pa.types.is_decimal(want):
            continue
        is_float = pa.types.is_floating(field.type)
        if not (is_float or pa.types.is_decimal(field.type)):
            continue
        try:
            table = table.set_column(i, pa.field(field.name, want), _cast_rounding(table.column(i), want))
        except Exception as exc:  # noqa: BLE001 - the writer reports the mismatch
            logger.debug(f"Column '{field.name}' does not fit {want}: {exc}")
            continue
        if field.name not in declared and (is_float or want.scale < field.type.scale):
            logger.warning(
                f"Column '{field.name}' was computed with more decimal places than the {want.scale} this table "
                "keeps: stored rounded. Declare it in the contract's model to choose its type."
            )
    return table


def _scd2_interval_columns(contract) -> List[str]:
    """``effective_from`` / ``effective_to`` column names of an SCD2 contract, else []."""
    mat = getattr(contract, "materialization", None)
    if mat is None or str(getattr(mat, "strategy", "") or "").lower() != "scd2":
        return []
    cfg = getattr(mat, "scd2", None) or {}
    if not isinstance(cfg, dict):
        cfg = cfg.model_dump() if hasattr(cfg, "model_dump") else dict(cfg)
    return [cfg.get("effective_from_field") or "effective_from", cfg.get("effective_to_field") or "effective_to"]


def _parse_iso_temporal(value):
    """An ISO date or timestamp as a naive UTC ``datetime`` (any year), or None.

    Accepts "1900-01-01", "9999-12-31", "2026-10-23 08:00:00", "2026-10-23T08:00:00+00:00"
    and a trailing "Z". A value with an offset is converted to UTC; None stays None.
    """
    from datetime import datetime, timezone

    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _sanitize_arrow_nulls(table):
    """
    Replace any Arrow ``null``-typed columns with ``utf8`` (string) nulls.

    Delta Lake doesn't support the Arrow ``Null`` data type.  An all-NULL
    column can end up with this type when:
      - A Pandas DataFrame goes through ``pa.Table.from_pandas`` and the
        column has dtype ``object`` with only ``None`` values.
      - A DuckDB relation with ``CAST(NULL AS VARCHAR)`` is collected to
        Pandas first, losing the SQL type information.

    This is a lossless transformation: the values stay null, only the
    schema type changes so Delta's writer accepts them.
    """
    import pyarrow as pa

    new_fields = []
    changed = False
    for i, field in enumerate(table.schema):
        if pa.types.is_null(field.type):
            new_fields.append(field.with_type(pa.utf8()))
            changed = True
        else:
            new_fields.append(field)
    if not changed:
        return table
    new_schema = pa.schema(new_fields)
    return table.cast(new_schema)


def _safe_partition_value(value: Any) -> str:
    """
    Normalize partition values to safe filesystem-friendly strings.

    Args:
        value: Partition value.

    Returns:
        A sanitized string suitable for directory names.
    """
    if value is None:
        return "null"
    text = str(value)
    # Replace BOTH separators explicitly (not os.sep/os.altsep) so partition dir
    # names are identical and filesystem-safe on every OS — on Linux os.altsep is
    # None, which would otherwise leave backslashes in the value.
    safe = text.replace("/", "_").replace("\\", "_").replace(" ", "_").replace(":", "_")
    return safe


def _resolve_path(raw_path: str, base_path: Optional[Path]) -> Path:
    """
    Resolve a path, honoring the contract base path for relative values.

    Args:
        raw_path: Raw path string from the contract.
        base_path: Base path to resolve relative paths against.

    Returns:
        A resolved Path.
    """
    path = Path(raw_path)
    if not path.is_absolute() and base_path:
        path = base_path / path
    return path


_ENV_PATTERN = re.compile(r"^\${ENV:([A-Z0-9_]+)}$")


def sftp_credentials(options: Dict[str, Any], uri_username: Optional[str] = None) -> Dict[str, Optional[str]]:
    """The SFTP login for a source (``source.options``) or a delivery (``storage_options``) -
    ONE reading for both directions.

    ``env:VAR`` / ``${ENV:VAR}`` is resolved here. Until 1.82 both directions passed the option
    on as written, so the documented ``password: env:VAR`` sent the literal text "env:VAR" to
    the server and the login could never succeed. A password must be a reference: a literal
    one in a contract is refused. Unset fields fall back to ``LAKELOGIC_SFTP_*``.
    """

    def _option(key: str, *, secret: bool = False) -> Optional[str]:
        raw = options.get(key)
        if raw is None:
            return None
        text = str(raw).strip()
        is_ref = text.startswith(("env:", "${ENV:"))
        if secret and not is_ref:
            raise ValueError(
                f"SFTP {key} must reference an environment variable (env:VAR) - "
                "secrets are never written into a contract"
            )
        if not is_ref:
            return text
        val = _resolve_env_value(text)
        if not val or val == text:
            raise ValueError(f"SFTP {key}: the environment variable in {text!r} is not set")
        return val

    return {
        "username": uri_username or _option("username") or os.getenv("LAKELOGIC_SFTP_USER"),
        "password": _option("password", secret=True) or os.getenv("LAKELOGIC_SFTP_PASSWORD"),
        "private_key_path": _option("private_key_path") or os.getenv("LAKELOGIC_SFTP_KEY"),
    }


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


def _resolve_target(contract, override_path: Optional[Path] = None) -> Tuple[Optional[Path], Optional[str]]:
    """
    Resolve the output target path and format from contract metadata.

    Args:
        contract: DataContract instance.
        override_path: Optional override path.

    Returns:
        Tuple of (target_path, output_format).
    """
    if override_path:
        target = override_path
    else:
        mat = contract.materialization if contract else None
        mat_path = None
        if mat is not None:
            mat_path = getattr(mat, "target_path", None) or getattr(mat, "path", None)
        # Resolve environment-aware server (respects LAKELOGIC_ENV / environments block)
        eff_server = contract.effective_server() if contract else None
        server_path = eff_server.path if eff_server else None
        target = mat_path or server_path

    if not target:
        return None, None

    # Storage targets are fully resolved by the registry at load time via
    # {storage_root}/{bronze_path}/etc placeholders — they're not relative
    # to the contract YAML's directory. `_base_path` is for contract-local
    # files (external scripts, fixtures). Passing it here used to prefix
    # CWD-relative storage paths like `./lakehouse_polars/...` with the
    # contract YAML dir, producing nonsense paths.
    target_str = str(target)
    if target_str.startswith("table:") or _is_remote_path(target_str):
        # Don't wrap cloud URIs or table: paths in Path() — it corrupts
        # forward slashes to backslashes on Windows.
        target_path = URIPath(target_str)
    else:
        target_path = _resolve_path(target_str, None)

    output_format = None
    if contract and contract.materialization:
        output_format = getattr(contract.materialization, "format", None)
    if not output_format:
        # Use environment-aware server format
        eff_server = contract.effective_server() if contract else None
        if eff_server and eff_server.format:
            output_format = eff_server.format
    if not output_format:
        output_format = "parquet"
    output_format = output_format.lower()

    return target_path, output_format


def _arrow_to_pandas_exact(table: Any) -> Any:
    """Arrow -> pandas with integer columns as nullable pandas integers (exact, null-safe)."""
    import pandas as pd
    import pyarrow as pa

    ints = {
        pa.int8(): pd.Int8Dtype(),
        pa.int16(): pd.Int16Dtype(),
        pa.int32(): pd.Int32Dtype(),
        pa.int64(): pd.Int64Dtype(),
        pa.uint8(): pd.UInt8Dtype(),
        pa.uint16(): pd.UInt16Dtype(),
        pa.uint32(): pd.UInt32Dtype(),
        pa.uint64(): pd.UInt64Dtype(),
    }
    nullable_ints = {f.name for f in table.schema if f.type in ints and table.column(f.name).null_count}
    if not nullable_ints:
        return table.to_pandas()  # nothing to protect: keep the ordinary numpy dtypes
    return table.to_pandas(types_mapper=lambda t: ints.get(t))


def _delta_to_pandas(dt: Any, **kwargs: Any) -> Any:
    """A Delta table as pandas with whole numbers kept whole. deltalake's own ``to_pandas`` makes a
    column holding one blank a float, so rewriting the table changed large numbers in rows nobody
    touched (1152921504606846977 became ...976)."""
    if not hasattr(dt, "to_pyarrow_table"):
        return dt.to_pandas(**kwargs)
    return _arrow_to_pandas_exact(dt.to_pyarrow_table(**kwargs))


def _to_pandas(df: Any) -> Any:
    """
    Convert a dataframe-like object into a pandas DataFrame.

    Args:
        df: Engine dataframe.

    Returns:
        pandas.DataFrame
    """
    try:
        import pandas as pd
    except ImportError as exc:
        raise ImportError("pandas is required for materialization output.") from exc

    if isinstance(df, pd.DataFrame):
        return df
    if isinstance(df, (list, tuple)):
        return pd.DataFrame(df)
    if isinstance(df, dict):
        return pd.DataFrame([df])
    if hasattr(df, "to_arrow") and hasattr(df, "to_pandas"):
        # Integer columns stay INTEGER (pandas' nullable Int64 & co.). The default conversion turns
        # an integer column holding a null into float64, which cannot hold every 64-bit integer:
        # 2**53 + 1 was written to Delta as 2**53 on append, merge and overwrite
        # whenever the batch had a null in that column (type matrix, 2026-11-19).
        return _arrow_to_pandas_exact(df.to_arrow())
    if hasattr(df, "to_pandas"):
        return df.to_pandas()
    if hasattr(df, "toPandas"):
        return df.toPandas()
    if hasattr(df, "df"):
        return df.df()
    if hasattr(df, "collect"):
        collected = df.collect()
        if hasattr(collected, "to_pandas"):
            return collected.to_pandas()
    raise TypeError(f"Unsupported dataframe type for materialization: {type(df)}")


def _safe_write_deltalake(path, data, **kwargs):
    """Safely execute write_deltalake handling across v0.17+ and v1.0+ engine signatures."""
    try:
        from deltalake import write_deltalake
    except ImportError as e:
        raise ImportError("Delta materialization requires the deltalake package: pip install deltalake") from e

    # Empty dataframes initialized into new Delta tables do not need schema merging
    # and dropping it prevents 'rust' engine errors in older deltalake versions.
    if hasattr(data, "__len__") and len(data) == 0:
        kwargs.pop("schema_mode", None)
        kwargs.pop("engine", None)

    # Strip schema_mode=None — passing None explicitly can cause unexpected
    # behaviour in some deltalake versions; omitting the arg entirely lets
    # Delta-RS enforce strict schema matching (the desired default).
    if "schema_mode" in kwargs and kwargs["schema_mode"] is None:
        del kwargs["schema_mode"]

    import inspect

    sig = inspect.signature(write_deltalake)
    if "engine" in sig.parameters:
        if kwargs.get("schema_mode") == "merge":
            kwargs["engine"] = "rust"
    elif "engine" in kwargs:
        del kwargs["engine"]

    try:
        return write_deltalake(path, data, **kwargs)
    except Exception as e:
        err_msg = str(e).lower()

        # Handle "Cannot merge types X and Y" — PyArrow raises this during schema
        # unification when schema_mode='merge' is requested but column types conflict
        # (e.g. existing=string, incoming=int64/long). Cast incoming columns to match
        # the committed table schema and retry.
        if "cannot merge types" in err_msg:
            try:
                from deltalake import DeltaTable
                import pyarrow as pa

                dt = DeltaTable(path, storage_options=kwargs.get("storage_options"))
                existing_schema = _get_pyarrow_schema(dt)
                if hasattr(data, "schema"):
                    new_arrays = []
                    new_fields = []
                    cast_log = []
                    for i in range(len(data.schema)):
                        field = data.schema.field(i)
                        existing_idx = existing_schema.get_field_index(field.name)
                        if existing_idx >= 0 and field.type != existing_schema.field(existing_idx).type:
                            target_type = existing_schema.field(existing_idx).type
                            try:
                                new_arrays.append(data.column(i).cast(target_type))
                                new_fields.append(existing_schema.field(existing_idx))
                                cast_log.append(f"'{field.name}': {field.type}→{target_type}")
                            except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as cast_err:
                                raise ValueError(
                                    f"Schema merge failed: column '{field.name}' has type "
                                    f"{field.type} in incoming data but {target_type} in the "
                                    f"existing table, and the cast is not safe. "
                                    f"Fix the source data or update schema_policy.evolution. "
                                    f"Cast error: {cast_err}"
                                ) from e
                        else:
                            new_arrays.append(data.column(i))
                            new_fields.append(field)
                    if cast_log:
                        logger.debug(f"Schema merge type conflict auto-resolved by casting: {', '.join(cast_log)}")
                        data = pa.table(
                            {f.name: arr for f, arr in zip(new_fields, new_arrays)},
                            schema=pa.schema(new_fields),
                        )
                        return write_deltalake(path, data, **kwargs)
            except ValueError:
                raise
            except Exception:
                pass  # Fall through to original error if resolution itself fails

        if "schema" in err_msg and ("mismatch" in err_msg or "does not match" in err_msg):
            try:
                from deltalake import DeltaTable

                dt = DeltaTable(path, storage_options=kwargs.get("storage_options"))
                existing_schema = _get_pyarrow_schema(dt)
                existing_cols = {f.name: str(f.type) for f in existing_schema}

                incoming_cols = {}
                if hasattr(data, "schema"):
                    for field in data.schema:
                        incoming_cols[field.name] = str(field.type)

                if incoming_cols and existing_cols:
                    new_cols = [c for c in incoming_cols if c not in existing_cols]
                    dropped_cols = [c for c in existing_cols if c not in incoming_cols]
                    type_mismatches = [
                        f"{c} (table: {existing_cols[c]}, data: {incoming_cols[c]})"
                        for c in incoming_cols
                        if c in existing_cols and existing_cols[c] != incoming_cols[c]
                    ]

                    diff_parts = []
                    if new_cols:
                        diff_parts.append(f"New columns in data not in table: {', '.join(new_cols)}")
                    if dropped_cols:
                        diff_parts.append(f"Columns in table missing from data: {', '.join(dropped_cols)}")
                    if type_mismatches:
                        diff_parts.append(f"Type mismatches: {', '.join(type_mismatches)}")

                    if diff_parts:
                        friendly_msg = " | ".join(diff_parts)
                        raise ValueError(
                            f"Schema Evolution Blocked (policy=strict): {friendly_msg}. Original error: {str(e)}"
                        ) from e
            except ValueError:
                raise  # Re-raise our enriched error
            except Exception:
                pass  # Fallback to original error if diff parsing itself fails
        raise e


_SFTP_DELIVERY_FORMATS = {"csv", "parquet", "json"}


def _write_frame_sftp(
    df,
    path_str: str,
    output_format: str,
    storage_options: Optional[Dict[str, str]] = None,
) -> None:
    """Deliver a frame to an SFTP server declared as ``sftp://user@host/dir/name.csv``.

    Outbound file delivery to a partner, which is a different problem from writing to
    a lakehouse:

    * **Atomic.** The file is uploaded as ``<name>.tmp`` and renamed into place, so a
      partner polling the folder never reads a half-written file.
    * **Deterministic name.** The target names the file, so a re-run after a failure
      REPLACES that delivery instead of adding a second copy. A timestamped name
      would make every retry a duplicate order file.
    * Column-oriented formats only where the partner can read them: csv, json,
      parquet. Anything else is refused rather than silently delivered as parquet.
    """
    import os
    import tempfile
    from urllib.parse import urlparse

    from lakelogic.engines.integration_connectors import SFTPConnector

    fmt = (output_format or "csv").lower()
    if fmt not in _SFTP_DELIVERY_FORMATS:
        raise ValueError(
            f"SFTP delivery does not support format '{fmt}'. Supported: "
            f"{sorted(_SFTP_DELIVERY_FORMATS)}. Refusing rather than delivering a "
            "file the recipient cannot read."
        )

    parsed = urlparse(path_str)
    if not parsed.hostname:
        raise ValueError(f"SFTP target '{path_str}' has no host. Expected sftp://user@host/dir/name.csv")
    if parsed.password:
        raise ValueError(
            "Do not put a password in the target path — it reaches logs and run "
            "metadata. Use storage_options/env instead."
        )

    remote_path = parsed.path or "/"
    remote_dir, name = os.path.split(remote_path)
    if not name:
        raise ValueError(
            f"SFTP target '{path_str}' names a directory, not a file. Give the "
            "delivery a deterministic filename so a retry replaces it rather than "
            "adding a duplicate (e.g. sftp://host/outbound/orders.csv)."
        )

    opts = dict(storage_options or {})
    connector = SFTPConnector(
        host=parsed.hostname,
        port=parsed.port or 22,
        **sftp_credentials(opts, parsed.username),
        known_hosts=opts["known_hosts"] if "known_hosts" in opts else "",
    )

    staging = Path(tempfile.mkdtemp(prefix="lakelogic-sftp-out-")) / name
    _write_frame(df, staging, fmt)  # reuse the ordinary local writers

    connector.put_files([str(staging)], remote_dir or "/", atomic=True)
    logger.info(f"Delivered {name} to sftp://{parsed.hostname}{remote_dir or '/'} ({fmt})")


def _write_frame(
    df,
    path,
    output_format: str,
    storage_options: Optional[Dict[str, str]] = None,
    mode_override: Optional[str] = None,
) -> None:
    """
    Write a DataFrame-like object to disk or remote storage (ADLS/S3/GCS).

    Args:
        df: pandas/polars DataFrame to write.
        path: Destination path.
        output_format: csv or parquet.
    """
    path_str = str(path)

    # ── SFTP delivery ────────────────────────────────────────────────────────
    # Handled before the format dispatch because the destination is a server, not a
    # filesystem the writers can address. Without this branch an `sftp://` target
    # fell through to the parquet default and attempted a LOCAL write to a directory
    # literally named "sftp:", which succeeds quietly and delivers nothing.
    if path_str.startswith("sftp://"):
        _write_frame_sftp(df, path_str, output_format, storage_options)
        return

    is_remote = _is_remote_path(path_str)
    opts = _build_storage_options(storage_options) if is_remote else None

    if output_format == "csv":
        if hasattr(df, "write_csv"):
            df = _csv_safe(df)
            df.write_csv(path_str)
        elif hasattr(df, "to_csv"):
            df.to_csv(path_str, index=False)
        else:
            raise ValueError("Unsupported dataframe type for CSV materialization.")
    elif output_format == "parquet":
        if is_remote and hasattr(df, "write_parquet"):
            # Polars native write to remote (ADLS/S3/GCS) via storage_options
            logger.info(f"Writing Parquet to remote: {path_str}")
            df.write_parquet(path_str, storage_options=opts)
            return
        if hasattr(df, "write_parquet"):
            df.write_parquet(path)
        elif hasattr(df, "to_parquet"):
            try:
                df.to_parquet(path, index=False)
            except Exception as exc:
                # Fallback to DuckDB COPY for parquet without pyarrow/fastparquet.
                try:
                    import duckdb

                    owns_connection = False
                    con = None
                    if hasattr(df, "connection") and hasattr(df, "sql_query"):
                        con = df.connection
                    else:
                        con = duckdb.connect()
                        owns_connection = True

                    try:
                        if hasattr(df, "sql_query"):
                            con.execute(f"COPY ({df.sql_query()}) TO '{path}' (FORMAT PARQUET)")
                        else:
                            con.register("incoming_df", df)
                            con.execute(f"COPY incoming_df TO '{path}' (FORMAT PARQUET)")
                    finally:
                        if owns_connection and con is not None:
                            con.close()
                    return
                except Exception as duckdb_exc:
                    # Use a distinct name so we don't shadow the outer `exc` —
                    # the final `raise ... from exc` below needs the ORIGINAL
                    # to_parquet failure as the cause, not this fallback failure.
                    logger.debug(f"DuckDB parquet write fallback failed: {duckdb_exc}")
                try:
                    import polars as pl

                    pl.from_pandas(df).write_parquet(path)
                except Exception:
                    raise ValueError(
                        "Parquet materialization requires pyarrow/fastparquet, duckdb, or polars as a fallback."
                    ) from exc
        else:
            raise ValueError("Unsupported dataframe type for Parquet materialization.")
    elif output_format == "iceberg":
        raise IcebergNeedsCatalog(
            f"Iceberg target '{path}' is a path. Iceberg tables are written through a catalog: set the "
            "target to `table:<catalog>.<namespace>.<table>`."
        )
    elif output_format == "delta":
        try:
            import deltalake  # noqa: F401  # availability probe — raises ImportError if not installed

            # Polars native write_delta for remote paths
            if is_remote and hasattr(df, "write_delta"):
                logger.info(f"Writing Delta to remote: {path_str}")
                df.write_delta(
                    path_str,
                    mode="overwrite",
                    storage_options=opts,
                )
                return

            # Convert to Arrow without pandas — Polars, DuckDB and PyArrow all
            # support zero-copy Arrow conversion. Never route through pandas.
            import pyarrow as pa

            data = df
            if hasattr(df, "to_arrow"):  # Polars DataFrame
                data = df.to_arrow()
            elif hasattr(df, "to_arrow_table"):  # DuckDB relation
                data = df.to_arrow_table()
            elif "pandas" in type(df).__module__:
                # Pandas DataFrame — convert to Arrow so the empty-table
                # fallback below isn't accidentally hit for non-empty input.
                # Without this branch a 1-row pandas frame became an empty
                # pa.Table.from_pydict({}) which then triggered
                # _safe_write_deltalake's empty-data schema_mode strip.
                data = pa.Table.from_pandas(df, preserve_index=False)

            if not isinstance(data, pa.Table):
                data = pa.Table.from_pydict({})  # last resort empty table
            if isinstance(data, pa.Table):
                data = _sanitize_arrow_nulls(data)

            delta_mode = mode_override or "overwrite"
            _engine = "rust" if is_remote else "pyarrow"
            # deltalake 1.x: schema_mode='overwrite' is only valid with
            # mode='overwrite'. For append we use 'merge' so new columns can be
            # added without rewriting existing data.
            _schema_mode = "overwrite" if delta_mode == "overwrite" else "merge"
            _safe_write_deltalake(
                path_str if is_remote else path,
                data,
                mode=delta_mode,
                schema_mode=_schema_mode,
                engine=_engine,
                storage_options=opts,
            )
        except ImportError:
            raise ValueError("Delta materialization requires 'deltalake' installed (pip install deltalake).")
        except Exception as e:
            raise ValueError(f"Delta materialization failed: {e}")
    elif output_format == "duckdb":
        try:
            import duckdb
            import re

            db_path = str(path_str) if not is_remote else path_str
            # Use path.stem as table name, stripping non-alphanumeric
            table_name = re.sub(r"[^a-zA-Z0-9_]", "_", Path(path).stem)
            if not table_name:
                table_name = "data"

            owns_connection = False
            if hasattr(df, "connection") and hasattr(df, "sql_query"):
                con = df.connection
            else:
                con = duckdb.connect()
                owns_connection = True

            try:
                # If path doesn't exist, duckdb creates it when we connect. Here we attach.
                con.execute(f"ATTACH '{db_path}' AS target_db")
                if hasattr(df, "sql_query"):
                    con.execute(f"CREATE OR REPLACE TABLE target_db.{table_name} AS SELECT * FROM ({df.sql_query()})")
                else:
                    con.register("incoming_df", df)
                    con.execute(f"CREATE OR REPLACE TABLE target_db.{table_name} AS SELECT * FROM incoming_df")
            finally:
                try:
                    con.execute("DETACH target_db")
                except Exception:
                    pass
                if owns_connection and con is not None:
                    con.close()
        except ImportError:
            raise ValueError("DuckDB materialization requires 'duckdb' installed.")
        except Exception as e:
            raise ValueError(f"DuckDB materialization failed: {e}")
    elif output_format == "dlt":
        # Low-level path (no contract): settings may ride on the path object. The contract
        # path is materialize_dataframe → dlt_sink.write_dlt, which reads the contract itself.
        from lakelogic.core.dlt_sink import write_dlt

        config = dict(getattr(path, "_dlt_config", {}) or {})
        table = getattr(path, "_dlt_table", None) or Path(path).stem
        write_dlt(
            df,
            table_name=table,
            config=config,
            strategy=config.get("write_disposition", "append"),
            primary_key=config.get("primary_key"),
        )
    else:
        raise ValueError(f"Unsupported output format: {output_format}")


def _pandas_available() -> bool:
    try:
        import pandas  # noqa: F401
    except Exception:
        return False
    return True


def _row_count(df: Any) -> Optional[int]:
    try:
        if hasattr(df, "height"):
            return int(df.height)
        return int(len(df))
    except Exception:
        return None


def _is_polars_frame(df: Any) -> bool:
    try:
        import polars as pl
    except Exception:
        return False
    return isinstance(df, (pl.DataFrame, pl.LazyFrame))


def _frame_has_columns(df: Any) -> bool:
    """
    Best-effort check whether a frame has defined columns.
    Used to avoid writing empty/invalid files (e.g., 0-column parquet).
    """
    if df is None:
        return False
    try:
        if hasattr(df, "columns"):
            return len(df.columns) > 0
    except Exception:
        pass
    try:
        if hasattr(df, "schema"):
            schema = df.schema
            if schema is not None:
                return len(schema) > 0
    except Exception:
        pass
    try:
        if hasattr(df, "collect_schema"):
            schema = df.collect_schema()
            return len(schema) > 0
    except Exception:
        pass
    if isinstance(df, dict):
        return len(df) > 0
    if isinstance(df, (list, tuple)):
        if not df:
            return False
        first = df[0]
        if isinstance(first, dict):
            return len(first) > 0
        return True
    return True


def _csv_safe(df: Any) -> Any:
    """CSV has no lists or structs: write them as JSON text. Every CSV quarantine failed on its
    list of reasons ("CSV format does not support nested data", found 2026-11-19)."""
    try:
        import json

        import polars as pl

        if isinstance(df, pl.DataFrame):
            nested = [c for c, t in df.schema.items() if isinstance(t, (pl.List, pl.Array, pl.Struct))]
            if nested:
                return df.with_columns(
                    [
                        pl.Series(
                            c,
                            [None if v is None else json.dumps(v, default=str) for v in df[c].to_list()],
                            dtype=pl.String,
                        )
                        for c in nested
                    ]
                )
    except ImportError:  # pragma: no cover
        pass
    return df


def _append_without_pandas(df: Any, target_file: Path, output_format: str) -> int:
    try:
        import polars as pl
    except Exception as exc:
        raise ValueError("Append without pandas requires polars installed.") from exc

    if isinstance(df, pl.LazyFrame):
        df = df.collect()
    if not isinstance(df, pl.DataFrame):
        raise ValueError("Append without pandas requires a Polars DataFrame.")

    if _holds_data(target_file):
        # A cloud file (ADLS/S3/GCS) is read by its URI with the same credentials the writer uses.
        # Reading the URIPath object with none failed every second run of an append to a landing
        # zone (`Object does not have a .read() method`, found 2026-10-22 on ADLS).
        remote = _is_remote_path(target_file)
        read_from = str(target_file) if remote else target_file
        read_opts = {"storage_options": _build_storage_options(None)} if remote else {}
        if output_format == "csv":
            existing = pl.read_csv(read_from, **read_opts)
            # The file holds lists as JSON text; the new rows must too before they can stack.
            # A column added since (e.g. _lakelogic_batch_key) is not a failure.
            combined = pl.concat([existing, _csv_safe(df)], how="diagonal_relaxed")
            _write_frame(combined, target_file, output_format)
            return int(combined.height)
        elif output_format == "parquet":
            existing = pl.read_parquet(read_from, **read_opts)
            combined = pl.concat([existing, df], how="diagonal_relaxed")
            _write_frame(combined, target_file, output_format)
            return int(combined.height)
        elif output_format == "delta":
            # Delta append: write_deltalake with mode="append" handles this natively
            _write_frame(df, target_file, output_format, mode_override="append")
            return int(df.height)
        else:
            raise ValueError(f"Unsupported output format: {output_format}")

    _write_frame(df, target_file, output_format)
    return int(df.height)


def _read_frame(path: Path, output_format: str):
    """
    Read a pandas DataFrame from disk.

    Args:
        path: Source path.
        output_format: csv or parquet.

    Returns:
        pandas.DataFrame
    """
    import pandas as pd

    if output_format == "csv":
        return pd.read_csv(path)
    if output_format == "parquet":
        try:
            return pd.read_parquet(path)
        except Exception as exc:
            try:
                import duckdb

                return duckdb.read_parquet(str(path)).df()
            except Exception as exc:
                logger.debug(f"DuckDB parquet read fallback failed: {exc}")
            try:
                import polars as pl

                return _to_pandas(pl.read_parquet(path))
            except Exception:
                raise ValueError("Parquet reads require pyarrow/fastparquet, duckdb, or polars as a fallback.") from exc
    if output_format == "delta":
        try:
            import polars as pl

            from lakelogic.core.delta_compat import read_delta as _read_delta

            return _to_pandas(_read_delta(str(path)))
        except (ImportError, Exception):
            from deltalake import DeltaTable

            return DeltaTable(path).to_pandas()
    if output_format == "iceberg":
        import duckdb

        from lakelogic.engines.duckdb_version import ExtensionUnavailable, load_extension

        con = duckdb.connect()
        try:
            load_extension(con, "iceberg", "httpfs")
            return con.execute(f"SELECT * FROM iceberg_scan('{path}')").to_df()
        except (ExtensionUnavailable, duckdb.Error) as exc:
            # No extension, or a table without a version-hint file (pyiceberg writes none), which
            # DuckDB refuses to read by path.
            from lakelogic.core.processor import _read_iceberg_table_dir

            try:
                return _to_pandas(_read_iceberg_table_dir(str(path)))
            except ImportError:
                raise RuntimeError(f'{exc} Or read it without DuckDB: pip install "lakelogic[iceberg]"') from exc
        finally:
            con.close()
    if output_format == "duckdb":
        import duckdb
        import re

        db_path = str(path)
        table_name = re.sub(r"[^a-zA-Z0-9_]", "_", path.stem)
        if not table_name:
            table_name = "data"

        con = duckdb.connect(db_path, read_only=True)
        try:
            return con.execute(f"SELECT * FROM {table_name}").df()
        finally:
            con.close()
    raise ValueError(f"Unsupported output format: {output_format}")


def _seed_soft_delete_columns_pandas(
    df,
    soft_delete_col: Optional[str] = None,
    soft_delete_time_col: Optional[str] = None,
    soft_delete_reason_col: Optional[str] = None,
    cdc_op_field: Optional[str] = None,
    cdc_delete_values: Optional[List[Any]] = None,
    soft_delete_val: Any = True,
    cdc_timestamp_field: Optional[str] = None,
):
    """Ensure soft-delete metadata columns exist in a pandas DataFrame.

    On the **first write** (no existing table) the merge path is skipped,
    so these columns would otherwise be absent from the output schema.
    This function adds them with sensible defaults (``False`` / ``None``),
    and — when CDC delete values are present — populates them for rows
    flagged as deletes.
    """
    if df is None or not soft_delete_col:
        return df

    df = df.copy()

    # Add columns if not present
    if soft_delete_col not in df.columns:
        df[soft_delete_col] = False
    if soft_delete_time_col and soft_delete_time_col not in df.columns:
        df[soft_delete_time_col] = None
    if soft_delete_reason_col and soft_delete_reason_col not in df.columns:
        df[soft_delete_reason_col] = None

    # If CDC delete signals are in this batch, mark those rows
    if cdc_op_field and cdc_delete_values and cdc_op_field in df.columns:
        delete_mask = df[cdc_op_field].isin(cdc_delete_values)
        df.loc[delete_mask, soft_delete_col] = soft_delete_val

        if soft_delete_time_col:
            source_col = cdc_timestamp_field if cdc_timestamp_field and cdc_timestamp_field in df.columns else None
            now_ts = _delete_time_now(df[soft_delete_time_col], df[source_col] if source_col else None)
            if source_col:
                df.loc[delete_mask, soft_delete_time_col] = df.loc[delete_mask, source_col].fillna(now_ts)
            else:
                df.loc[delete_mask, soft_delete_time_col] = now_ts

        if soft_delete_reason_col:
            df.loc[delete_mask, soft_delete_reason_col] = df[soft_delete_reason_col].where(
                ~delete_mask | df[soft_delete_reason_col].notna(), "cdc_delete_signal"
            )

    return df


def _seed_soft_delete_columns_spark(  # pragma: no cover
    df,
    soft_delete_col: Optional[str] = None,
    soft_delete_time_col: Optional[str] = None,
    soft_delete_reason_col: Optional[str] = None,
    cdc_op_field: Optional[str] = None,
    cdc_delete_values: Optional[List[Any]] = None,
    soft_delete_val: Any = True,
    cdc_timestamp_field: Optional[str] = None,
    contract: Any = None,
):
    """Ensure soft-delete metadata columns exist in a Spark DataFrame.

    Mirrors ``_seed_soft_delete_columns_pandas`` for Spark DataFrames.
    Adds the columns with sensible defaults and populates them when CDC
    delete signals are present. A column the contract declares takes its declared type: a delete
    time was always created as text, and the next load then refused the table (Fabric, 2026-12-27).
    """
    if df is None or not soft_delete_col:
        return df

    from pyspark.sql import functions as F

    from lakelogic.core.schema_alignment import _lands_as_text, contract_spark_types

    declared = {} if contract is None or _lands_as_text(contract) else contract_spark_types(contract)

    # Add columns if not present
    if soft_delete_col not in df.columns:
        df = df.withColumn(soft_delete_col, F.lit(False).cast("boolean"))
    if soft_delete_time_col and soft_delete_time_col not in df.columns:
        df = df.withColumn(soft_delete_time_col, F.lit(None).cast("string"))
    if soft_delete_reason_col and soft_delete_reason_col not in df.columns:
        df = df.withColumn(soft_delete_reason_col, F.lit(None).cast("string"))

    # If CDC delete signals are in this batch, mark those rows
    if cdc_op_field and cdc_delete_values and cdc_op_field in df.columns:
        delete_cond = F.col(cdc_op_field).isin(cdc_delete_values)

        df = df.withColumn(
            soft_delete_col, F.when(delete_cond, F.lit(soft_delete_val)).otherwise(F.col(soft_delete_col))
        )

        if soft_delete_time_col:
            now_str = F.current_timestamp().cast("string")
            source_col = cdc_timestamp_field if cdc_timestamp_field else soft_delete_time_col
            df = df.withColumn(
                soft_delete_time_col,
                F.when(delete_cond, F.coalesce(F.col(source_col), now_str)).otherwise(F.col(soft_delete_time_col)),
            )

        if soft_delete_reason_col:
            df = df.withColumn(
                soft_delete_reason_col,
                F.when(delete_cond, F.coalesce(F.col(soft_delete_reason_col), F.lit("cdc_delete_signal"))).otherwise(
                    F.col(soft_delete_reason_col)
                ),
            )

    for column in (soft_delete_col, soft_delete_time_col, soft_delete_reason_col):
        if column and declared.get(column):
            df = df.withColumn(column, F.col(column).cast(declared[column]))

    return df


def _incoming_at_stored_places(existing, incoming):
    """``incoming`` (pandas) with its decimals rounded to the places the stored table keeps.

    The table cannot hold the extra digits, and comparing them is worse than losing them: a stored
    2.160 is never equal to a computed 2.15950, so SCD2 opened a new version of every row on every
    run. A computed float joins a stored decimal column as a decimal, or Arrow refuses the mix.

    The other way round too: Polars 2 computes ``qty * 1.5`` as a decimal and ``day + 1`` as a date,
    where the tables written before it hold a double and a timestamp.
    """
    import datetime as _dt
    from decimal import ROUND_HALF_UP, Context, Decimal, localcontext

    changed = {}
    for col in incoming.columns:
        if col not in existing.columns:
            continue
        kind = getattr(existing[col].dtype, "kind", "O")
        if kind in "fM" and len(existing) and incoming[col].dtype == object:
            if kind == "f":
                changed[col] = [float(v) if isinstance(v, Decimal) else v for v in incoming[col]]
            else:
                changed[col] = [
                    _dt.datetime(v.year, v.month, v.day) if type(v) is _dt.date else v for v in incoming[col]
                ]
            continue
        if existing[col].dtype != object:
            continue
        held = [v for v in existing[col] if isinstance(v, Decimal) and v.is_finite()]
        if not held:
            continue
        places = max(-v.as_tuple().exponent for v in held)
        unit = Decimal(1).scaleb(-places)

        def _fit(v, places=places, unit=unit):
            if isinstance(v, float):
                # A missing value, or infinity from a division by zero: a decimal holds neither.
                if v != v or v in (float("inf"), float("-inf")):
                    return None
                v = Decimal(repr(float(v)))
            elif not isinstance(v, Decimal) or not v.is_finite() or -v.as_tuple().exponent <= places:
                return v
            return v.quantize(unit)

        with localcontext(Context(prec=76, rounding=ROUND_HALF_UP)):
            changed[col] = [_fit(v) for v in incoming[col]]
    if not changed:
        return incoming
    import pandas as pd

    return incoming.assign(**{c: pd.Series(v, index=incoming.index, dtype=object) for c, v in changed.items()})


def _delete_time_now(*columns) -> Any:
    """Now, in the form the delete time column holds: a timestamp beside timestamps, ISO text otherwise.

    Text put into a timestamp column made a mixed column that Delta refuses to write.
    """
    from datetime import datetime, timezone

    import pandas as pd

    now = datetime.now(timezone.utc)
    for column in columns:
        if column is None:
            continue
        zone = getattr(column.dtype, "tz", None)
        if not pd.api.types.is_datetime64_any_dtype(column.dtype):
            held = [v for v in column.dropna() if isinstance(v, datetime)]
            if not held:
                continue
            zone = held[0].tzinfo
        stamp = pd.Timestamp(now)
        return stamp.tz_convert(zone) if zone else stamp.tz_localize(None)
    return now.isoformat()


def _update_by_key(table: Any, rows: Any) -> None:
    # ``table.update(rows)``, matching keys by value when the two hold them as different number types.
    # A stored key reads back as a plain integer and an arriving one can be nullable (``int64`` and
    # ``Int64``). From pandas 3, ``update`` refuses that pair as "duplicate labels". The arriving rows
    # take the table's own labels, so no key is converted and a long number keeps every digit.
    if rows.index.nlevels == 1 and rows.index.dtype != table.index.dtype:
        labels = table.index.unique()
        found = labels.get_indexer(rows.index)
        rows = rows[found >= 0]
        rows.index = labels[found[found >= 0]]
    table.update(rows)


def _merge_frames(
    existing,
    incoming,
    primary_key: List[str],
    soft_delete_col: Optional[str] = None,
    soft_delete_val: Any = True,
    soft_delete_time_col: Optional[str] = None,
    soft_delete_reason_col: Optional[str] = None,
    cdc_op_field: Optional[str] = None,
    cdc_delete_values: Optional[List[Any]] = None,
    cdc_timestamp_field: Optional[str] = None,
    scd1_cfg: Optional[Dict[str, Any]] = None,
    merge_dedup_guard: bool = False,
):
    """
    Merge incoming rows into existing rows using a primary key.
    Supports CDC delete signals and soft-deletion with metadata.

    Args:
        existing: Existing dataframe.
        incoming: Incoming dataframe (unfiltered).
        primary_key: Primary key columns.
        soft_delete_col: Optional column to flag as deleted.
        soft_delete_val: Value to set in soft_delete_col.
        soft_delete_time_col: Optional column for deletion timestamp.
        soft_delete_reason_col: Optional column for deletion reason.
        cdc_op_field: Column indicating the CDC operation (U, I, D).
        cdc_delete_values: List of values in cdc_op_field representing a delete.

    Returns:
        Merged dataframe.
    """
    if not primary_key:
        raise ValueError("primary_key is required for merge strategy.")
    import pandas as pd

    existing = existing.copy()
    incoming = _incoming_at_stored_places(existing, incoming.copy())

    # ── Dedup guard: deduplicate incoming by PK before MERGE ──
    if merge_dedup_guard:
        _pre_count = len(incoming)
        incoming = incoming.drop_duplicates(subset=primary_key, keep="last")
        _post_count = len(incoming)
        if _pre_count != _post_count:
            logger.warning(
                f"Merge dedup guard: {_pre_count} → {_post_count} rows "
                f"(dropped {_pre_count - _post_count} duplicate PKs). "
            )

    # 1. Handle CDC Deletes
    deletes = pd.DataFrame()
    if cdc_op_field and cdc_delete_values and cdc_op_field in incoming.columns:
        delete_mask = incoming[cdc_op_field].isin(cdc_delete_values)
        deletes = incoming[delete_mask].copy()
        incoming = incoming[~delete_mask].copy()

    # A record that arrives is live, as Spark's merge writes it: a new one was left with no flag (a
    # filter for live records skipped it) and a deleted one that came back stayed deleted.
    revive = bool(soft_delete_col) and soft_delete_val is True and soft_delete_col not in incoming.columns
    if revive:
        incoming[soft_delete_col] = False

    all_cols = list(dict.fromkeys(list(existing.columns) + list(incoming.columns)))

    # Ensure metadata columns exist in schema
    metadata_cols = []
    if soft_delete_col:
        metadata_cols.append(soft_delete_col)
    if soft_delete_time_col:
        metadata_cols.append(soft_delete_time_col)
    if soft_delete_reason_col:
        metadata_cols.append(soft_delete_reason_col)

    for col in metadata_cols:
        if col not in all_cols:
            all_cols.append(col)

    arrived = [c for c in incoming.columns if c not in primary_key and c not in metadata_cols]
    for col in all_cols:
        if col not in existing.columns:
            dtype = incoming[col].dtype if col in incoming.columns else "object"
            existing[col] = pd.Series(dtype=dtype)
        if col not in incoming.columns:
            dtype = existing[col].dtype if col in existing.columns else "object"
            incoming[col] = pd.Series(dtype=dtype)

    existing = existing.reindex(columns=all_cols)
    incoming = incoming.reindex(columns=all_cols)

    # Prepare indices
    existing = existing.set_index(primary_key)
    incoming = incoming.set_index(primary_key)

    # 2. Apply Updates/Inserts
    _update_by_key(existing, incoming)
    # ``update`` skips blanks, so a value cleared in the source stayed in the table for ever. A Delta
    # merge clears it, and so does this. A column that did not arrive at all is left as it is.
    for col in arrived:
        cleared = existing.index.isin(incoming.index[incoming[col].isna()])
        if cleared.any():
            held = existing[col]
            if getattr(held.dtype, "kind", "") in "iu" and not pd.api.types.is_extension_array_dtype(held.dtype):
                held = held.astype(held.dtype.name.replace("int", "Int").replace("uI", "UI"))
            elif held.dtype == bool:
                held = held.astype(object)
            existing[col] = held.mask(cleared)
    if revive:
        for col in (soft_delete_time_col, soft_delete_reason_col):
            if col:
                existing[col] = existing[col].mask(existing.index.isin(incoming.index))
    new_rows = incoming.loc[~incoming.index.isin(existing.index)]

    # 3. Apply Soft Deletes
    if not deletes.empty and soft_delete_col:
        deletes = deletes.reindex(columns=all_cols)

        # Set metadata for the delete batch (Smart Fill)
        deletes[soft_delete_col] = soft_delete_val

        if soft_delete_time_col:
            source_time_col = cdc_timestamp_field if cdc_timestamp_field else soft_delete_time_col
            # Fill only where source didn't provide a timestamp
            now_ts = _delete_time_now(
                existing[soft_delete_time_col], deletes[source_time_col] if source_time_col in deletes.columns else None
            )
            if source_time_col in deletes.columns:
                deletes[soft_delete_time_col] = deletes[source_time_col].fillna(now_ts)
            else:
                deletes[soft_delete_time_col] = now_ts

        if soft_delete_reason_col:
            # Fill only where source didn't provide a reason
            default_reason = "cdc_delete_signal"
            if soft_delete_reason_col in deletes.columns:
                deletes[soft_delete_reason_col] = deletes[soft_delete_reason_col].fillna(default_reason).astype(str)
            else:
                deletes[soft_delete_reason_col] = default_reason

        deletes = deletes.set_index(primary_key)

        # Update existing records with the delete flag and metadata
        _update_by_key(existing, deletes)

        # If deleted record didn't exist, we might still want to insert it as a "tombstone"
        new_deletes = deletes.loc[~deletes.index.isin(existing.index)]
        if not new_deletes.empty:
            new_rows = pd.concat([new_rows, new_deletes])

    # 4. Apply Hard Deletes (if no soft delete col)
    elif not deletes.empty:
        # Filter existing by removing matching keys from deletes
        delete_keys = deletes.set_index(primary_key).index
        existing = existing.loc[~existing.index.isin(delete_keys)]

    merged = existing.reset_index()
    if not new_rows.empty:
        frames = [merged, new_rows.reset_index()]
        frames = [f for f in frames if not f.empty and not f.isna().all(axis=None)]
        merged = pd.concat(frames, ignore_index=True) if frames else merged

    # ── SCD1 Surrogate Key Injection ─────────────────────────────
    if scd1_cfg and scd1_cfg.get("surrogate_key"):
        sk_column = scd1_cfg["surrogate_key"]
        sk_strategy = scd1_cfg.get("surrogate_key_strategy", "hash")
        # Stored keys are kept, the unknown member's `-1` among them: hashing that row gave it a new
        # key, the injector no longer found it and added another on every run.
        merged[sk_column] = _keys_kept(merged, sk_column, primary_key, sk_strategy, len(existing))

    # NOTE: SCD1 Unknown member injection is NOT done here because _merge_frames
    # can be called per-partition. The caller injects it once on the combined result.

    # ── Enforce SCD1 Column Ordering ─────────────────────────────
    if scd1_cfg and scd1_cfg.get("surrogate_key") and scd1_cfg["surrogate_key"] in merged.columns:
        sk_column = scd1_cfg["surrogate_key"]
        front_cols = [sk_column]
        other_cols = [c for c in merged.columns if c not in front_cols]
        merged = merged[front_cols + other_cols]

    return merged


def _inject_unknown_member_pandas(
    df,
    primary_key: List[str],
    scd2_cfg: Dict[str, Any],
    unknown_cfg: Dict[str, Any],
):
    """
    Inject a Kimball 'Unknown Member' row into a pandas/polars SCD2 result.

    Idempotent: skips if the row already exists (matched by SK value).
    """
    import pandas as pd

    if unknown_cfg.get("enabled", True) is False:
        return df

    sk_column = scd2_cfg.get("surrogate_key", "_sk")
    sk_value = str(unknown_cfg.get("surrogate_key_value", "-1"))
    defaults = unknown_cfg.get("default_values", {})

    effective_from = scd2_cfg.get("effective_from_field", "effective_from")
    effective_to = scd2_cfg.get("effective_to_field", "effective_to")
    current_flag = scd2_cfg.get("current_flag_field", "is_current")
    effective_to_default = (
        scd2_cfg.get("end_date_default")
        if "end_date_default" in scd2_cfg
        else scd2_cfg.get("effective_to_default", "9999-12-31")
    )
    effective_from_default = (
        scd2_cfg.get("start_date_default")
        if "start_date_default" in scd2_cfg
        else scd2_cfg.get("effective_from_default", SCD2_DEFAULT_EFFECTIVE_FROM)
    )
    version_column = scd2_cfg.get("version_column", "_version")
    change_reason_col = scd2_cfg.get("change_reason_column", "_change_reason")

    # Check if unknown member already exists (by SK value OR by change_reason)
    # Belt-and-suspenders: the SK may have been overwritten by hash recomputation
    # in _scd2_frames, so also check the change_reason column as a fallback.
    if sk_column in df.columns:
        existing_unknown = df[df[sk_column].astype(str) == sk_value]
        if not existing_unknown.empty:
            return df
    if change_reason_col and change_reason_col in df.columns:
        existing_by_reason = df[df[change_reason_col].astype(str) == "unknown_member"]
        if not existing_by_reason.empty:
            return df

    # Extract lineage column values from first row so the unknown member
    # gets the same run metadata as the rest of the batch.
    _lineage_cols = {
        "_lakelogic_processed_at",
        "_lakelogic_run_id",
        "_lakelogic_created_at",
        "_lakelogic_created_by",
        "_lakelogic_contract_name",
    }
    _lineage_values: Dict[str, Any] = {"_lakelogic_source": "Unknown"}
    if not df.empty:
        first_row = df.iloc[0]
        for lc in _lineage_cols:
            if lc in df.columns:
                _lineage_values[lc] = first_row[lc]
    # No row to copy (every row of the first load was rejected): stamp NOW, not the
    # 1900 default - a 1900 _lakelogic_processed_at reads as a 126-year-old record to the
    # freshness and retention checks, and the unknown member is never rebuilt.
    if _lineage_values.get("_lakelogic_processed_at") is None:
        from datetime import datetime as _dt, timezone as _tz

        _lineage_values["_lakelogic_processed_at"] = _dt.now(_tz.utc)
        _lineage_values.setdefault("_lakelogic_created_at", _lineage_values["_lakelogic_processed_at"])

    # Build the unknown row from column defaults
    unknown_row = {}
    for col in df.columns:
        if col == sk_column:
            unknown_row[col] = sk_value
        elif col in defaults:
            unknown_row[col] = defaults[col]
        elif col == effective_from:
            unknown_row[col] = effective_from_default
        elif col == effective_to:
            unknown_row[col] = effective_to_default
        elif col == current_flag:
            unknown_row[col] = True
        elif col == version_column:
            unknown_row[col] = 0
        elif col == change_reason_col:
            unknown_row[col] = "unknown_member"
        elif col in _lineage_values:
            unknown_row[col] = _lineage_values[col]
        else:
            val = defaults.get(col)
            if val is None:
                from pandas.api.types import is_string_dtype, is_numeric_dtype, is_bool_dtype, is_datetime64_any_dtype
                import pandas as pd

                dtype = df[col].dtype
                present = df[col].dropna()
                if len(present) and all(isinstance(v, bool) for v in present):
                    # A flag held as Python booleans (a soft-delete column) is not text.
                    val = False
                elif len(present) and all(isinstance(v, (date, datetime)) for v in present):
                    # Dates held as Python objects (polars date -> pandas object): pandas calls the
                    # column "string", but "Unknown" in it fails the Arrow write. An unknown date is empty.
                    val = None
                elif len(present) and all(isinstance(v, Decimal) for v in present):
                    # Decimals held as Python objects, the same trap: "Unknown" fails the write.
                    val = None
                elif is_string_dtype(dtype):
                    val = "Unknown"
                elif is_numeric_dtype(dtype):
                    val = -1
                elif is_bool_dtype(dtype):
                    val = False
                elif is_datetime64_any_dtype(dtype):
                    val = pd.to_datetime(effective_from_default)
            unknown_row[col] = val

    unknown_df = pd.DataFrame([unknown_row])
    merged = pd.concat([df, unknown_df], ignore_index=True)
    logger.info(f"Injected unknown member row (SK={sk_value}) into dimension")
    return merged


def _inject_unknown_member_spark(  # pragma: no cover
    result,
    primary_key: List[str],
    scd2_cfg: Dict[str, Any],
    unknown_cfg: Dict[str, Any],
):
    """
    Inject a Kimball 'Unknown Member' row into a Spark SCD2 result.

    Idempotent: skips if the row already exists (matched by SK value).
    """
    from pyspark.sql import functions as F

    if unknown_cfg.get("enabled", True) is False:
        return result

    sk_column = scd2_cfg.get("surrogate_key", "_sk")
    sk_value = str(unknown_cfg.get("surrogate_key_value", "-1"))
    defaults = unknown_cfg.get("default_values", {})

    effective_from = scd2_cfg.get("effective_from_field", "effective_from")
    effective_to = scd2_cfg.get("effective_to_field", "effective_to")
    current_flag = scd2_cfg.get("current_flag_field", "is_current")
    effective_to_default = (
        scd2_cfg.get("end_date_default")
        if "end_date_default" in scd2_cfg
        else scd2_cfg.get("effective_to_default", "9999-12-31")
    )
    effective_from_default = (
        scd2_cfg.get("start_date_default")
        if "start_date_default" in scd2_cfg
        else scd2_cfg.get("effective_from_default", SCD2_DEFAULT_EFFECTIVE_FROM)
    )
    version_column = scd2_cfg.get("version_column", "_version")
    change_reason_col = scd2_cfg.get("change_reason_column", "_change_reason")

    # Check if unknown member already exists (by SK value OR by change_reason)
    if sk_column in result.columns:
        existing_count = result.filter(F.col(sk_column).cast("string") == sk_value).count()
        if existing_count > 0:
            return result
    if change_reason_col and change_reason_col in result.columns:
        reason_count = result.filter(F.col(change_reason_col) == "unknown_member").count()
        if reason_count > 0:
            return result

    # Extract lineage column values from the first row so the unknown member
    # gets the same run metadata as the rest of the batch.
    _lineage_cols = {
        "_lakelogic_processed_at",
        "_lakelogic_run_id",
        "_lakelogic_created_at",
        "_lakelogic_created_by",
        "_lakelogic_contract_name",
    }
    _lineage_values: Dict[str, Any] = {"_lakelogic_source": "Unknown"}
    # `first()` returns None on an empty frame, so the previous `count() > 0` guard
    # bought nothing and cost a full scan to learn what first() reports for free.
    first_row = result.first()
    if first_row:
        for lc in _lineage_cols:
            if lc in result.columns:
                _lineage_values[lc] = first_row[lc]
    # No row to copy (every row of the first load was rejected): stamp NOW, not the
    # 1900 default - a 1900 _lakelogic_processed_at reads as a 126-year-old record to the
    # freshness and retention checks, and the unknown member is never rebuilt.
    if _lineage_values.get("_lakelogic_processed_at") is None:
        from datetime import datetime as _dt, timezone as _tz

        _lineage_values["_lakelogic_processed_at"] = _dt.now(_tz.utc)
        _lineage_values.setdefault("_lakelogic_created_at", _lineage_values["_lakelogic_processed_at"])

    # Build the unknown row dict
    spark = result.sparkSession
    unknown_row = {}
    for field in result.schema:
        col = field.name
        if col == sk_column:
            unknown_row[col] = sk_value
        elif col in defaults:
            unknown_row[col] = defaults[col]
        elif col == effective_from:
            unknown_row[col] = effective_from_default
        elif col == effective_to:
            unknown_row[col] = effective_to_default
        elif col == current_flag:
            unknown_row[col] = True
        elif col == version_column:
            unknown_row[col] = 0
        elif col == change_reason_col:
            unknown_row[col] = "unknown_member"
        elif col in _lineage_values:
            unknown_row[col] = _lineage_values[col]
        else:
            val = defaults.get(col)
            if val is None:
                dt = field.dataType.simpleString().lower()
                if "string" in dt or "char" in dt:
                    val = "Unknown"
                    import re

                    match = re.search(r"char\((\d+)\)", dt)
                    if match:
                        val = val[: int(match.group(1))]
                elif "int" in dt or "long" in dt or "short" in dt or "byte" in dt:
                    val = -1
                elif "float" in dt or "double" in dt or "decimal" in dt:
                    val = -1.0
                elif "bool" in dt:
                    val = False
                elif "date" in dt or "timestamp" in dt:
                    val = effective_from_default
            unknown_row[col] = val

    # One typed literal per column of the result schema - no type inference, so a None
    # attribute can't raise CANNOT_DETERMINE_TYPE (see _inject_unknown_member_spark_table).
    unknown_df = spark.range(1).select(
        *[F.lit(unknown_row.get(field.name)).cast(field.dataType).alias(field.name) for field in result.schema]
    )

    result = result.union(unknown_df)
    logger.info(f"Injected unknown member row (SK={sk_value}) into dimension")
    return result


class MergeFailed(RuntimeError):
    """A merge into a table that exists could not be done as a merge; the run stops.

    Nothing is rewritten: a merge never falls back to replacing a table that holds data.
    """


class IcebergNeedsCatalog(ValueError):
    """An Iceberg target was given as a path; Iceberg tables are written through a catalog."""


class TargetFormatMismatch(RuntimeError):
    """The target already holds data in a different table format than the contract now writes.

    A layer's format comes from ``_system.yaml``. Changing it (Delta to Iceberg, say) on a table
    that already holds data used to be a side effect of the next run: Spark replaced the table,
    losing its history and properties; Polars/DuckDB wrote the new format into the old table's
    folder. A format change is a migration; the run stops instead.
    """


#: Formats that are TABLES with their own signature on storage. A plain-file format (parquet,
#: csv, json) has no signature that sets it apart from data an engine merely wrote there.
_TABLE_FORMATS = ("delta", "iceberg")


def _spark_glob_has_files(spark: Any, pattern: str) -> bool:  # pragma: no cover
    """Whether any file matches ``pattern``, asked of Spark so cloud storage works too."""
    try:
        return bool(spark.read.format("binaryFile").load(pattern).select("path").limit(1).collect())
    except Exception:  # noqa: BLE001 - "no such path" in every storage's own words
        return False


def _existing_table_format(target: str, spark: Any = None) -> Optional[Tuple[str, bool]]:
    """``(format, holds_rows)`` of the table already at ``target``; ``None`` if there is none.

    * A catalog table (``table:`` with Spark): its ``Provider`` from ``DESCRIBE TABLE EXTENDED``.
    * A path: Delta has a ``_delta_log``; Iceberg has ``metadata/*.metadata.json``. With Spark the
      path is probed through Spark (local or cloud). Without Spark, a local path is read from
      disk and a cloud path is checked for Delta through delta-rs.
    """
    target = str(target)
    if target.startswith("table:"):
        if spark is None:
            return None
        name = target[len("table:") :]
        try:
            if not spark.catalog.tableExists(name):
                return None
            rows = spark.sql(f"DESCRIBE TABLE EXTENDED {name}").collect()
        except Exception:  # noqa: BLE001
            return None
        provider = next((str(r[1]).strip().lower() for r in rows if str(r[0]).strip().lower() == "provider"), "")
        try:
            holds = bool(spark.table(name).limit(1).collect())
        except Exception:  # noqa: BLE001
            holds = True  # unknown: assume there is data, the safe side
        return (provider, holds) if provider else None

    root = target.rstrip("/")
    if spark is not None:
        if _spark_glob_has_files(spark, f"{root}/_delta_log/*.json"):
            try:
                detail = spark.sql(f"DESCRIBE DETAIL delta.`{root}`").collect()[0].asDict()
                holds = int(detail.get("numFiles") or 0) > 0
            except Exception:  # noqa: BLE001
                holds = True
            return ("delta", holds)
        if _spark_glob_has_files(spark, f"{root}/metadata/*.metadata.json"):
            return ("iceberg", _spark_glob_has_files(spark, f"{root}/data/*"))
        return None

    if _is_remote_path(root):
        try:
            from deltalake import DeltaTable

            return ("delta", bool(DeltaTable(root, storage_options=_build_storage_options()).file_uris()))
        except Exception:  # noqa: BLE001 - not a Delta table, or not reachable
            return None
    local = Path(root)
    if (local / "_delta_log").is_dir() and any((local / "_delta_log").glob("*.json")):
        try:
            from deltalake import DeltaTable

            holds = bool(DeltaTable(str(local)).file_uris())
        except Exception:  # noqa: BLE001
            holds = True
        return ("delta", holds)
    if (local / "metadata").is_dir() and any((local / "metadata").glob("*.metadata.json")):
        return ("iceberg", (local / "data").is_dir() and any((local / "data").rglob("*.parquet")))
    return None


def _guard_target_format(target: str, declared_format: str, spark: Any = None) -> None:
    """Stop the run when ``target`` already holds data in another table format.

    A table that exists in another format but holds NO rows is allowed, with a warning: there
    is nothing to lose.
    """
    declared = (declared_format or "").lower()
    if declared not in _TABLE_FORMATS and declared not in ("parquet", "csv", "json"):
        return
    found = _existing_table_format(target, spark)
    if not found:
        return
    existing, holds_rows = found
    if existing not in _TABLE_FORMATS or existing == declared:
        return
    where = str(target)[len("table:") :] if str(target).startswith("table:") else str(target)
    if not holds_rows:
        logger.warning(
            f"{where} is an empty {existing} table; the contract now writes {declared}. It holds no "
            f"rows, so the run continues and the table is written as {declared}."
        )
        return
    raise TargetFormatMismatch(
        f"{where} already holds data as a {existing.capitalize()} table, but the contract now writes "
        f"{declared}. The run was stopped before writing so the existing table is not overwritten. "
        f"If the format change was intended, migrate the table deliberately (or point the contract "
        f"at a new location); if not, set the layer's format back to {existing} in _system.yaml."
    )


def _spark_path_holds_table(spark: Any, output_format: str, path: str) -> bool:  # pragma: no cover
    """Whether a path target already holds data, asked of SPARK, not the local disk.

    A local ``Path(path).exists()`` is always False for ``abfss://`` / ``s3://`` / ``gs://``: a
    merge into an existing cloud table was treated as a first write and OVERWROTE the table with
    only the incoming batch (found 2026-10-14). Spark resolves the path wherever it lives.
    """
    if not _is_remote_path(path):
        return Path(path).exists()
    try:
        spark.read.format(output_format).load(path).schema  # resolves the files, reads no rows
        return True
    except Exception:  # noqa: BLE001 - "nothing there" in every format's own words
        return False


def _unknown_placeholder(data_type: Any, key_sentinel: Any = None) -> Any:
    """The value an unknown-member row holds in a column that cannot be null, by its type."""
    name = data_type.simpleString() if hasattr(data_type, "simpleString") else str(data_type)
    if key_sentinel is not None and name == "string":
        return key_sentinel
    if name == "string":
        return "Unknown"
    if name in ("tinyint", "smallint", "int", "bigint", "float", "double") or name.startswith("decimal"):
        return -1
    if name == "boolean":
        return False
    if name == "date":
        from datetime import date

        return date(1900, 1, 1)
    if name.startswith("timestamp"):
        from datetime import datetime

        return datetime(1900, 1, 1)
    return None


def _inject_unknown_member_spark_table(  # pragma: no cover
    spark,
    table_name: str,
    primary_key: List[str],
    scd2_cfg: Dict[str, Any],
    unknown_cfg: Dict[str, Any],
):
    """
    Inject a Kimball 'Unknown Member' row into an already-written Spark table.

    Used for SCD1 (merge) dimensions where the table is written before this
    function is called. Reads the existing table schema to build the row.
    """
    from pyspark.sql import functions as F

    # `enabled` defaults to True here, as it does at every other one of the eleven
    # read sites. This path alone read it as `if not unknown_cfg.get("enabled")`, so a
    # contract that declared `unknown_member:` WITHOUT `enabled: true` got the unknown
    # member on every dataframe engine and silently not on Spark — the same contract,
    # a different dimension, and every fact whose FK failed to resolve then had no
    # row to point at on Spark only.
    if unknown_cfg.get("enabled", True) is False:
        return

    sk_column = scd2_cfg.get("surrogate_key", "_sk") if scd2_cfg else None
    sk_value = str(unknown_cfg.get("surrogate_key_value", "-1"))
    defaults = unknown_cfg.get("default_values", {})

    try:
        existing = spark.table(table_name)
    except Exception:
        logger.debug(f"Table {table_name} not available for unknown member injection")
        return

    # Check if unknown member already exists
    if sk_column and sk_column in existing.columns:
        count = existing.filter(F.col(sk_column).cast("string") == sk_value).count()
        if count > 0:
            return
    elif primary_key:
        # For merge without SCD2 SK, check by primary key sentinel
        pk_col = primary_key[0]
        pk_sentinel = defaults.get(pk_col, "_UNKNOWN")
        count = existing.filter(F.col(pk_col).cast("string") == str(pk_sentinel)).count()
        if count > 0:
            return

    # Extract lineage column values from the first row so the unknown member
    # gets the same run metadata as the rest of the table.
    _lineage_cols = {
        "_lakelogic_processed_at",
        "_lakelogic_run_id",
        "_lakelogic_created_at",
        "_lakelogic_created_by",
        "_lakelogic_contract_name",
    }
    _lineage_values = {"_lakelogic_source": "Unknown"}
    # Same as above: first() alone answers this; count() was a full scan for nothing.
    first_row = existing.first()
    if first_row:
        for lc in _lineage_cols:
            if lc in existing.columns:
                _lineage_values[lc] = first_row[lc]
    # No row to copy (every row of the first load was rejected): stamp NOW, not the
    # 1900 default - a 1900 _lakelogic_processed_at reads as a 126-year-old record to the
    # freshness and retention checks, and the unknown member is never rebuilt.
    if _lineage_values.get("_lakelogic_processed_at") is None:
        from datetime import datetime as _dt, timezone as _tz

        _lineage_values["_lakelogic_processed_at"] = _dt.now(_tz.utc)
        _lineage_values.setdefault("_lakelogic_created_at", _lineage_values["_lakelogic_processed_at"])

    # Build the unknown row
    unknown_row = {}
    for field in existing.schema:
        col = field.name
        if col == sk_column:
            unknown_row[col] = sk_value
        elif col in defaults:
            unknown_row[col] = defaults[col]
        elif col in _lineage_values:
            unknown_row[col] = _lineage_values[col]
        elif not field.nullable or (not sk_column and col in (primary_key or [])):
            # A NOT NULL column (a `required: true` field the setup DDL declared) cannot take
            # null: the append failed with DELTA_NOT_NULL_CONSTRAINT_VIOLATED, live on Databricks
            # (2026-10-14). A key column without a surrogate key gets the sentinel the
            # already-present check above looks for, so the row is not added again every run.
            unknown_row[col] = _unknown_placeholder(
                field.dataType, defaults.get(col, "_UNKNOWN") if col in (primary_key or []) else None
            )
        else:
            unknown_row[col] = None

    # Built from the target's own types, one literal per column: createDataFrame([Row(...)])
    # had to INFER each type, and a column that is None in the unknown row (most attributes)
    # has none to infer - CANNOT_DETERMINE_TYPE, failing the gold run whenever enough
    # columns were None (intermittent: it depended on the generated row).
    unknown_df = spark.range(1).select(
        *[F.lit(unknown_row.get(field.name)).cast(field.dataType).alias(field.name) for field in existing.schema]
    )

    # Append the unknown member row
    # In the table's own format: a hard-coded `format("delta")` could not append to an Iceberg
    # table. writeTo(...).append() resolves the existing table, whatever its format.
    unknown_df.writeTo(table_name).append()
    logger.info(f"Injected unknown member row (SK={sk_value}) into {table_name}")


def _scd2_as_datetime(value):
    """
    Normalise an SCD2 interval boundary to a naive datetime for interval maths.

    Returns ``None`` when the value cannot be interpreted as a date (nulls,
    opaque/mixed types, unparseable strings).  Every caller treats ``None`` as
    "unknown" and falls back to the chronological append path, so a boundary
    this function cannot read can never trigger a late-arrival split.
    """
    import pandas as pd

    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        # Array-likes / exotic objects: not a date boundary we can reason about.
        return None
    try:
        ts = pd.Timestamp(value)
    except Exception:
        return None
    try:
        if pd.isna(ts):
            return None
        if ts.tzinfo is not None:
            ts = ts.tz_convert("UTC").tz_localize(None)
    except Exception:
        return None
    return ts


def _scd2_dates_as_stored(column):
    """Plain dates in an interval column, in the form its other values have.

    A ``timestamp_field`` of type date starts a new version with a ``date``, while stored versions
    come back as timestamps (or text). The two do not sort together, so the second load failed."""
    from datetime import date, datetime

    import pandas as pd

    if not pd.api.types.is_object_dtype(column):
        return column
    kinds = {type(v) for v in column if not _scd2_is_null(v)}
    if date not in kinds or len(kinds) == 1:
        return column
    text = str in kinds
    return column.map(
        lambda v: v if type(v) is not date else v.isoformat() if text else datetime(v.year, v.month, v.day)
    )


def _scd2_is_null(value) -> bool:
    """True when ``value`` is a genuine null (open-ended interval end)."""
    import pandas as pd

    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _scd2_locate_interval(from_values, to_values, key_index, change_dt, as_datetime):
    """
    Find the existing version whose half-open interval contains ``change_dt``.

    An interval is ``[effective_from, effective_to)``; a null ``effective_to``
    means open-ended.  Rows whose boundaries cannot be parsed are skipped
    entirely rather than guessed at.

    Returns ``(index, original_effective_to, from_dt)`` for the containing
    version, or ``None`` when the change date predates every known version.
    When (through pre-existing overlap) several intervals contain the date, the
    one with the latest start wins — that is the version actually in effect.
    """
    best = None
    best_from_dt = None
    for idx in key_index:
        from_dt = as_datetime(from_values[idx])
        if from_dt is None or change_dt < from_dt:
            continue
        raw_to = to_values[idx]
        if _scd2_is_null(raw_to):
            to_dt = None  # open-ended → +infinity
        else:
            to_dt = as_datetime(raw_to)
            if to_dt is None:
                # Unreadable end boundary — refuse to reason about this row.
                continue
            if change_dt >= to_dt:
                continue
        if best_from_dt is None or from_dt > best_from_dt:
            best = (idx, raw_to, from_dt)
            best_from_dt = from_dt
    return best


def _scd2_check_interval(from_value, to_value, context: str) -> None:
    """
    Reject an inverted interval (``effective_to`` earlier than ``effective_from``).

    SCD2 must never persist a version that ends before it begins; if this fires
    it is a bug in the placement logic above, not bad input to be written out.
    """
    from_dt = _scd2_as_datetime(from_value)
    to_dt = _scd2_as_datetime(to_value)
    if from_dt is None or to_dt is None:
        return
    if to_dt < from_dt:
        raise ValueError(
            f"SCD2 {context}: refusing to write an inverted interval "
            f"effective_from={from_value!r} > effective_to={to_value!r}"
        )


def _scd2_differ(old, new) -> bool:
    # Whether a tracked value changed. 0.3 and 0.1 + 0.2 are one number, computed twice.
    if str(old) == str(new):
        return False
    if isinstance(old, float) and isinstance(new, float):
        import math

        return not math.isclose(old, new, rel_tol=1e-12)
    return True


def _surrogate_keys(frame, columns: List[str], strategy: str) -> List[str]:
    """One surrogate key per row: sha256 of the columns joined by ``|``, or a random one for ``uuid``.

    Facts store these, so the text that is hashed must never change: it is ``str()`` of the value
    as pandas holds it.
    """
    if strategy == "uuid":
        import uuid

        return [uuid.uuid4().hex[:16] for _ in range(len(frame))]
    import hashlib

    parts = [list(map(str, frame[c].tolist())) if c in frame.columns else [""] * len(frame) for c in columns]
    return [hashlib.sha256("|".join(row).encode("utf-8")).hexdigest()[:16] for row in zip(*parts)]


def _keys_kept(merged, sk_column: str, columns: List[str], strategy: str, stored_rows: int) -> List[str]:
    """Surrogate keys for ``merged``: the first ``stored_rows`` keep the key the table holds, only new
    rows get one. Facts point at stored keys. Making them all again changed every SCD2 key on the
    second load (effective_from is text on the first, a timestamp after), and a ``uuid`` every time."""
    made = _surrogate_keys(merged, columns, strategy)
    if sk_column not in merged.columns:
        return made
    held = merged[sk_column].tolist()
    return [
        old if i < stored_rows and not _scd2_is_null(old) and str(old) != "" else new
        for i, (old, new) in enumerate(zip(held, made))
    ]


def _scd2_rows_by_key(frame, primary_key: List[str]) -> Dict[tuple, List[int]]:
    """Row positions of each primary key, in order. A key with a missing part matches nothing."""
    usable = frame[primary_key].notna().all(axis=1).tolist() if len(frame) else []
    rows: Dict[tuple, List[int]] = {}
    for i, key in enumerate(zip(*(frame[c].tolist() for c in primary_key))):
        if usable[i]:
            rows.setdefault(key, []).append(i)
    return rows


def _scd2_frames(existing, incoming, primary_key: List[str], scd2_cfg: Dict[str, Any]):
    """
    Apply SCD2 changes by closing current records and appending new versions.

    Late-arriving records (a change date that falls inside an already-closed
    interval) are *slotted into* history rather than appended to the end: the
    version in effect at that date is split, the new version is inserted closed,
    and ``is_current`` stays with whichever version genuinely has the latest
    ``effective_from``.  See the "Late-arrival placement" block below.

    Args:
        existing: Existing dataframe.
        incoming: Incoming dataframe.
        primary_key: Primary key columns.
        scd2_cfg: SCD2 configuration dict supporting keys:
            - effective_from_field (str): NAME of the version-start column in the
              destination dimension table (e.g. "effective_from"). This is purely a
              column-naming setting — it does NOT control which source field is read.
            - change_date_field (str): SOURCE column whose value is used as the start
              date when a tracked column actually changes (e.g. "updated_at").  Defaults
              to effective_from_field for backwards compatibility (when both share the
              same name, e.g. the old effective_from_field: updated_at pattern).
            - effective_to_field (str): column holding version-end date.
            - current_flag_field (str): boolean column marking the live row.
            - track_columns (list[str]): optional – only open a new version
              when at least one of these columns has changed.  When omitted,
              every incoming row for a known key triggers a new version
              (original behaviour).
            - effective_to_default (str): sentinel for current rows (default "9999-12-31").
            - effective_from_default (str): origin date for initial loads / first
              appearances (default "1900-01-01").
            - merge_dedup_guard (bool): if true, deduplicate incoming by PK (latest wins).

    Returns:
        Updated dataframe with SCD2 semantics.
    """
    if not primary_key:
        raise ValueError("primary_key is required for scd2 strategy.")

    effective_from = scd2_cfg.get("effective_from_field", "effective_from")  # destination column name
    effective_to = scd2_cfg.get("effective_to_field", "effective_to")
    current_flag = scd2_cfg.get("current_flag_field", "is_current")
    track_columns: Optional[List[str]] = scd2_cfg.get("track_columns")
    # change_date_field: which SOURCE column holds the actual change-event date.
    # Defaults to effective_from for backwards compat (old pattern: effective_from_field: updated_at).
    ts_field = scd2_cfg.get("timestamp_field")
    change_date_field: str = ts_field or scd2_cfg.get("change_date_field", effective_from)

    # Default values for SCD2 fields
    effective_to_default = (
        scd2_cfg.get("end_date_default")
        if "end_date_default" in scd2_cfg
        else scd2_cfg.get("effective_to_default", "9999-12-31")
    )
    effective_from_default = (
        scd2_cfg.get("start_date_default")
        if "start_date_default" in scd2_cfg
        else scd2_cfg.get("effective_from_default", SCD2_DEFAULT_EFFECTIVE_FROM)
    )
    change_reason_col = scd2_cfg.get("change_reason_column", "_change_reason")

    # Timestamp for closing existing records (when a change occurs)
    now_value = scd2_cfg.get("default_effective_from")
    if not now_value:
        now_value = datetime.now(timezone.utc).replace(microsecond=0).isoformat()

    incoming = _incoming_at_stored_places(existing, incoming)

    # ── Dedup guard: deduplicate incoming by PK before SCD2 processing ──
    if scd2_cfg.get("merge_dedup_guard"):
        _pre_count = len(incoming)
        # Sort by change_date_field to ensure 'last' is the latest change
        if change_date_field in incoming.columns:
            incoming = incoming.sort_values(primary_key + [change_date_field])
        incoming = incoming.drop_duplicates(subset=primary_key, keep="last")
        _post_count = len(incoming)
        if _pre_count != _post_count:
            logger.warning(
                f"SCD2 merge dedup guard: {_pre_count} → {_post_count} rows "
                f"(dropped {_pre_count - _post_count} duplicate PKs). "
            )

    existing = existing.copy()
    incoming = incoming.copy()

    # Ensure SCD2 control columns exist on incoming
    if effective_from not in incoming.columns:
        if change_date_field and change_date_field in incoming.columns:
            incoming[effective_from] = incoming[change_date_field]
        else:
            incoming[effective_from] = now_value

    if effective_to not in incoming.columns:
        import pandas as pd

        incoming[effective_to] = effective_to_default if effective_to_default is not None else pd.NaT

    if current_flag not in incoming.columns:
        incoming[current_flag] = True

    # Initial load – no existing data
    if existing.empty:
        # For initial load, all incoming records are new and start from effective_from_default.
        # An explicit null means "start on the row's own change date", as on Spark (this wrote null).
        if effective_from_default is not None:
            incoming[effective_from] = effective_from_default
        import pandas as pd

        incoming[effective_to] = effective_to_default if effective_to_default is not None else pd.NaT
        incoming[current_flag] = True
        if change_reason_col:
            incoming[change_reason_col] = "initial_load"

        # ── Surrogate key injection (pandas/polars) initial load ─────
        sk_column = scd2_cfg.get("surrogate_key", "_sk")
        sk_strategy = scd2_cfg.get("surrogate_key_strategy", "hash")
        if sk_column:
            incoming[sk_column] = _surrogate_keys(incoming, [*primary_key, effective_from], sk_strategy)

        # ── Version number injection ─────────────────────────────────
        version_column = scd2_cfg.get("version_column", "_version")
        if version_column:
            incoming = incoming.sort_values(primary_key + [effective_from])
            incoming[version_column] = incoming.groupby(primary_key).cumcount() + 1
        else:
            # Need a stable order anyway
            incoming = incoming.sort_values(primary_key + [effective_from])

        # ── Fix is_current for duplicate primary keys ────────────────
        # Only the highest version per primary key should be current.
        # Older versions get is_current=False and effective_to chained.
        if version_column and version_column in incoming.columns:
            max_version = incoming.groupby(primary_key)[version_column].transform("max")
            incoming[current_flag] = incoming[version_column] == max_version
            # Chain effective_to: older versions point to the next version's effective_from
            # (as objects: a column of empty dates refuses text, even when no row is closed)
            incoming[effective_to] = incoming[effective_to].astype(object)
            incoming.loc[~incoming[current_flag], effective_to] = now_value

        return incoming

    # Ensure SCD2 control columns exist on existing
    if effective_from not in existing.columns:
        existing[effective_from] = (
            effective_from_default  # Assume existing records started from default if not specified
        )
    if effective_to not in existing.columns:
        import pandas as pd

        existing[effective_to] = (
            effective_to_default if effective_to_default is not None else pd.NaT
        )  # Assume existing current records end at default if not specified
    if current_flag not in existing.columns:
        if effective_to_default is not None:
            existing[current_flag] = (
                existing[effective_to] == effective_to_default
            )  # Infer current based on effective_to
        else:
            import pandas as pd

            existing[current_flag] = pd.isna(existing[effective_to])

    # Cast SCD2 control columns so pandas can accept mixed-type writes
    merged = existing.copy()
    # Ensure these columns are of object type to handle mixed string/None/datetime values
    merged[effective_to] = merged[effective_to].astype(object)
    merged[current_flag] = merged[current_flag].astype(object)

    # Columns to compare when track_columns is set; fall back to all
    # non-key, non-SCD2 data columns present in both frames.
    scd2_control = {effective_from, effective_to, current_flag}
    if track_columns:
        compare_cols = [c for c in track_columns if c in existing.columns and c in incoming.columns]
    else:
        # If no track_columns, compare all non-key, non-SCD2 columns.
        #
        # The parentheses are load-bearing: `-` binds tighter than `|`, so the original
        # `set(existing) | set(incoming) - pk - control` subtracted only from `incoming`
        # and let the primary key and the SCD2 control columns back in via `existing`.
        # `effective_from` then landed in compare_cols, where the stored row's sentinel
        # can never equal the incoming change date — so every column-by-column compare
        # reported "changed" and an identical re-run cut a fresh version of every row.
        # In the table's own column order, so the recorded change reason reads the same every run.
        not_data = set(primary_key) | scd2_control
        compare_cols = [c for c in existing.columns if c in incoming.columns and c not in not_data]

    # Rows from incoming that will actually open a new version
    import pandas as pd

    new_versions = []

    # Every row is looked up by its key. Scanning the whole table once per key took time with the
    # SQUARE of the rows: 8,000 changed rows took 18 seconds.
    stored_rows = _scd2_rows_by_key(merged, primary_key)
    incoming_rows = _scd2_rows_by_key(incoming, primary_key)
    stored = {c: merged[c].tolist() for c in {*compare_cols, effective_from, effective_to, current_flag}}
    incoming_columns = list(incoming.columns)
    arrived = {c: incoming[c].tolist() for c in incoming_columns}
    from_values, to_values, flags = stored[effective_from], stored[effective_to], stored[current_flag]
    dates: Dict[Any, Any] = {}

    def as_datetime(value):
        """``_scd2_as_datetime``, read once per distinct value: most rows share a handful."""
        try:
            key = (type(value), value)
            if key not in dates:
                dates[key] = _scd2_as_datetime(value)
            return dates[key]
        except TypeError:  # an unhashable value
            return _scd2_as_datetime(value)

    for key, positions in incoming_rows.items():
        at = positions[0]  # single canonical incoming row per key
        key_index = stored_rows.get(key, [])

        # The currently active record(s) for this key
        current = [i for i in key_index if not _scd2_is_null(flags[i]) and bool(flags[i])]

        # Resolve the change-event date from the designated SOURCE column.
        # change_date_field is set by the user (e.g. "updated_at"); falls back
        # to effective_from_field for backwards compat when both share a name.
        # This is resolved BEFORE change detection because *when* the change
        # happened decides *which* stored version it must be compared against.
        if change_date_field in arrived and arrived[change_date_field][at] is not None:
            change_date = arrived[change_date_field][at]
        else:
            change_date = effective_from_default

        # ── Late-arrival placement ───────────────────────────────────
        # SCD2 historically assumed chronological arrival: it closed the
        # is_current row and appended after it.  A record whose change date
        # falls INSIDE an already-closed interval must instead be slotted in —
        # otherwise the current flag jumps backwards to an older fact, the
        # closed row is given an effective_to earlier than its effective_from,
        # and two versions claim the same day.
        #
        # Invariant that makes this safe: no existing row's `effective_from` is
        # ever mutated here.  The surrogate key is sha256(pk | effective_from),
        # so preserving `effective_from` means no stored SK is renumbered and
        # facts already holding those keys keep resolving.  Only the split
        # row's `effective_to` moves.
        late_split_idx = None  # existing version to split, if any
        late_split_to = None  # that version's ORIGINAL effective_to
        late_arrival = False  # change lands inside/before existing history
        compare_at = None  # the version in effect AT the change date

        change_dt = as_datetime(change_date)
        if change_dt is not None and current:
            current_from_dt = as_datetime(from_values[current[0]])
            # Only a change date STRICTLY before the live version's start is
            # late; anything at or after it is the ordinary chronological path
            # and is handled exactly as before.
            if current_from_dt is not None and change_dt < current_from_dt:
                late_arrival = True
                located = _scd2_locate_interval(from_values, to_values, key_index, change_dt, as_datetime)
                if located is not None:
                    late_split_idx, late_split_to, _ = located
                    compare_at = late_split_idx

        # Decide whether a change actually happened, comparing against the
        # version that was in effect at the change date (for a chronological
        # arrival that is the current row, as before).
        changed = True  # Assume change if no track_columns or no existing current record
        changed_fields = []  # Track which fields changed
        if late_arrival:
            if compare_at is None:
                # Earlier than every known version — nothing to compare against.
                changed = True
                changed_fields = ["late_arrival"]
            elif compare_cols:
                changed_fields = [c for c in compare_cols if _scd2_differ(stored[c][compare_at], arrived[c][at])]
                changed = len(changed_fields) > 0
            else:
                changed = True
                changed_fields = ["all"]
        elif current:
            if compare_cols:
                changed_fields = [c for c in compare_cols if _scd2_differ(stored[c][current[0]], arrived[c][at])]
                changed = len(changed_fields) > 0
            else:
                changed = True
                changed_fields = ["all"]
        else:
            # No current record exists for this key, so the incoming record is new
            changed = True
            changed_fields = ["initial_load"]

        if changed:
            new_version_row = {c: arrived[c][at] for c in incoming_columns}

            if late_arrival:
                # The incoming row belongs in history, not on the end of it:
                # it is inserted CLOSED and is_current is left where it is.
                new_version_row[effective_from] = change_date
                if late_split_idx is not None:
                    # Split the containing version at the change date: it now
                    # ends where the late version begins, and the late version
                    # runs to that version's ORIGINAL end.
                    new_version_row[effective_to] = late_split_to
                    _scd2_check_interval(from_values[late_split_idx], change_date, "split of existing version")
                    to_values[late_split_idx] = change_date
                else:
                    # No interval contains the change date: it is either before
                    # every known version, or inside a gap in history.  Either
                    # way the new version runs up to the start of the next
                    # version, so it can never overlap what follows.
                    next_start = None  # raw effective_from of the next version
                    next_start_dt = None
                    prev_exists = False  # is there any version at/before it?
                    for idx in key_index:
                        idx_dt = as_datetime(from_values[idx])
                        if idx_dt is None:
                            continue
                        if idx_dt <= change_dt:
                            prev_exists = True
                            continue
                        if next_start_dt is None or idx_dt < next_start_dt:
                            next_start = from_values[idx]
                            next_start_dt = idx_dt
                    if next_start_dt is not None:
                        new_version_row[effective_to] = next_start
                        # Before ALL versions → this becomes the earliest one, so
                        # it starts at the origin sentinel (what the initial-load
                        # path gives a first version).  In a gap, history before
                        # it already exists, so it starts at the change date.
                        sentinel_dt = _scd2_as_datetime(effective_from_default)
                        if not prev_exists and sentinel_dt is not None and sentinel_dt < next_start_dt:
                            new_version_row[effective_from] = effective_from_default
                    else:
                        new_version_row[effective_to] = effective_to_default
                new_version_row[current_flag] = False
                _scd2_check_interval(
                    new_version_row[effective_from], new_version_row[effective_to], "late-arriving version"
                )
            else:
                if current:
                    # Close the existing current record: set its effective_to to the
                    # new version's start date (the real change-event date from source)
                    for i in current:
                        to_values[i] = change_date
                        flags[i] = False
                    # Real change event — use the source change-event date
                    new_version_row[effective_from] = change_date
                else:
                    # Brand-new key — first appearance → use origin sentinel. Set to null, the
                    # row keeps its own change date (stamped on `incoming` above).
                    if effective_from_default is not None:
                        new_version_row[effective_from] = effective_from_default
                    elif change_date is not None:
                        new_version_row[effective_from] = change_date
                new_version_row[effective_to] = effective_to_default
                new_version_row[current_flag] = True

            # Stamp the change reason
            if change_reason_col:
                new_version_row[change_reason_col] = ",".join(changed_fields)

            new_versions.append(new_version_row)
        # else: no tracked columns changed → skip (no new version, no close)

    merged[effective_to] = pd.Series(to_values, index=merged.index, dtype=object)
    merged[current_flag] = pd.Series(flags, index=merged.index, dtype=object)

    if new_versions:
        new_df = pd.DataFrame(new_versions)
        for c in new_df.columns:
            # A whole number with blanks stays whole: as a float it loses digits past 2**53.
            if c in incoming.columns and (
                pd.api.types.is_extension_array_dtype(incoming[c].dtype)
                and pd.api.types.is_integer_dtype(incoming[c].dtype)
            ):
                new_df[c] = new_df[c].astype(incoming[c].dtype)

        merged = pd.concat([merged, new_df], ignore_index=True)

    # ── Surrogate key injection ──────────────────────────────────
    sk_column = scd2_cfg.get("surrogate_key", "_sk")
    sk_strategy = scd2_cfg.get("surrogate_key_strategy", "hash")

    if sk_column:
        merged[sk_column] = _keys_kept(merged, sk_column, [*primary_key, effective_from], sk_strategy, len(existing))

    # ── Version number injection ─────────────────────────────────
    for _ts_col in (effective_from, effective_to):
        merged[_ts_col] = _scd2_dates_as_stored(merged[_ts_col])

    version_column = scd2_cfg.get("version_column", "_version")
    if version_column:
        merged = merged.sort_values(primary_key + [effective_from])
        merged[version_column] = merged.groupby(primary_key).cumcount() + 1

    # NOTE: Unknown member injection is NOT done here because _scd2_frames
    # is called per-partition. The caller injects it once on the combined result.

    # ── Enforce SCD2 Column Ordering ─────────────────────────────
    front_cols = []
    if sk_column and sk_column in merged.columns:
        front_cols.append(sk_column)
    if effective_from in merged.columns:
        front_cols.append(effective_from)
    if effective_to in merged.columns:
        front_cols.append(effective_to)
    if current_flag in merged.columns:
        front_cols.append(current_flag)

    other_cols = [c for c in merged.columns if c not in front_cols]
    merged = merged[front_cols + other_cols]

    # ── One representation per timestamp column ──────────────────
    #
    # Two separate paths write a pandas Timestamp into these columns: a NEW version takes
    # `effective_from` from the contract's `timestamp_field` (so it inherits that source
    # column's dtype), and CLOSING an existing row writes `effective_to`. Rows already in the
    # table come back from Delta as STRINGS whenever the table stores them as strings — which
    # it does whenever the first load used the '1900-01-01' default. Mixing the two gives an
    # `object` column of both, and the write dies in pa.Table.from_pandas with
    #
    #     ("Expected bytes, got a 'Timestamp' object",
    #      'Conversion failed for column effective_to with type object')
    #
    # Normalising HERE rather than at either write site is deliberate: fixing only the
    # concat moved the failure from effective_from to effective_to, because the close path
    # writes somewhere else entirely. This is the one point every mutation has passed
    # through.
    #
    # It only bites when a version is actually cut, which is what made it look
    # table-specific: dim_driver cut 6 versions and crashed while dim_rider cut none and
    # passed — one changed row away from the same failure.
    #
    # A column that is genuinely datetime64 end-to-end is left alone; this only acts on an
    # object column that has ended up holding both.
    for _ts_col in (effective_from, effective_to):
        if _ts_col not in merged.columns:
            continue
        _col = merged[_ts_col]
        if not pd.api.types.is_object_dtype(_col):
            continue
        # `infer_dtype` rather than two Python-level `any()` scans. Both are O(n), but this
        # runs in Cython: measured on a 500k-row column in the worst case — existing string
        # rows first and the handful of new Timestamps last, so `any` cannot short-circuit —
        # it is 65ms -> 6.5ms, and it walks the column once instead of twice. Detection runs
        # on EVERY SCD2 merge, including consistent tables that skip the conversion below, so
        # it is paid far more often than the rewrite.
        if pd.api.types.infer_dtype(_col, skipna=True) == "mixed":
            # isoformat(), matching how `now_value` is produced above, so a value cut today
            # has the same shape as one written by the default path.
            merged[_ts_col] = _col.map(lambda v: v.isoformat() if isinstance(v, pd.Timestamp) else v)

    return merged


REPLACE_PARTITIONS = "replace_partitions"

_NO_PARTITION_REPLACE = "cannot replace only some partitions; use a delta, iceberg, ducklake or parquet target"


def _as_partition_replace(contract: Any, output_format: Optional[str]) -> Any:
    """The contract as the write paths see it for ``strategy: replace_partitions``: an overwrite
    limited to the partitions the batch holds, which is what a reprocess already does.

    Refuses whatever could not keep the other partitions, rather than writing something else.
    """
    mat = contract.materialization
    name = getattr(contract, "dataset", None) or "this table"
    if not list(getattr(mat, "partition_by", None) or []):
        raise ValueError(f"{name}: strategy replace_partitions needs partition_by: the columns whose rows are replaced")
    fmt = str(output_format or getattr(mat, "format", None) or "").lower()
    if fmt in ("dlt", "database"):
        raise ValueError(f"{name}: format {fmt} {_NO_PARTITION_REPLACE}")
    for sec in getattr(mat, "secondary_targets", None) or []:
        if not _secondary_target_as_mapping(sec).get("strategy"):
            raise ValueError(
                f"{name}: a secondary target {_NO_PARTITION_REPLACE}, so give it its own strategy (merge, for example)"
            )
    policy = getattr(mat, "reprocess_policy", None)
    changes = {
        "strategy": "overwrite",
        "reprocess_policy": policy if policy == "overwrite_partition_safe" else "overwrite_partition",
    }

    def with_changes(thing: Any, new: Dict[str, Any]) -> Any:
        if hasattr(thing, "model_copy"):
            return thing.model_copy(update=new)
        copied = copy(thing)
        for key, value in new.items():
            setattr(copied, key, value)
        return copied

    return with_changes(contract, {"materialization": with_changes(mat, changes)})


REPLACE_KEYS = "replace_keys"
_GONE, _ROW = "__ll_key_{}", "__ll_row"


def _as_key_replace(contract: Any, output_format: Optional[str]) -> Tuple[Any, List[str]]:
    """``(the contract as an append, its keys)`` for ``strategy: replace_keys``: every row the table
    holds for a key this load brings is replaced by the load's rows for it, however many of each.

    An invoice sent again with fewer lines is the case: a merge on the line would leave the old lines,
    and partitions are for days, not for one folder per invoice.
    """
    mat = contract.materialization
    name = getattr(contract, "dataset", None) or "this table"
    keys = [str(k) for k in getattr(mat, "replace_keys", None) or []]
    if not keys:
        raise ValueError(f"{name}: strategy replace_keys needs replace_keys: the columns whose rows are replaced")
    fmt = str(output_format or getattr(mat, "format", None) or "").lower()
    if fmt and fmt not in ("delta", "iceberg", "ducklake"):
        raise ValueError(f"{name}: format {fmt} cannot replace rows by key; use a delta, iceberg or ducklake target")
    for sec in getattr(mat, "secondary_targets", None) or []:
        if not _secondary_target_as_mapping(sec).get("strategy"):
            raise ValueError(f"{name}: a secondary target cannot replace rows by key, so give it its own strategy")
    changed = mat.model_copy(update={"strategy": "append"})
    return contract.model_copy(update={"materialization": changed}), keys


def _need_replace_keys(columns: Iterable[str], keys: List[str], target: str) -> None:
    missing = [k for k in keys if k not in set(columns)]
    if missing:
        raise ValueError(
            f"{target}: replace_keys needs the column(s) {', '.join(missing)} in the data. Nothing was written."
        )


def _replace_keys_delta_rs(table: Any, arrow_data: Any, keys: List[str], add_columns: bool) -> None:
    """One MERGE: the load's keys delete what the table holds for them, and its rows are inserted.
    A failure leaves the table as it was. A row with no key replaces nothing and is added."""
    import pyarrow as pa
    import pyarrow.compute as pc

    held = arrow_data.select(keys).group_by(keys).aggregate([])
    for k in keys:
        held = held.filter(pc.is_valid(held.column(k)))
    gone = {_GONE.format(i): held.column(k).combine_chunks() for i, k in enumerate(keys)}
    rows = arrow_data.append_column(_ROW, pa.array([True] * arrow_data.num_rows, pa.bool_()))
    marks = pa.table({**gone, _ROW: pa.array([False] * held.num_rows, pa.bool_())})
    source = pa.concat_tables([rows, marks], promote_options="default")
    on = " AND ".join(f'target."{k}" = source."{_GONE.format(i)}"' for i, k in enumerate(keys))
    (
        table.merge(source=source, predicate=on, source_alias="source", target_alias="target", merge_schema=add_columns)
        .when_matched_delete()
        .when_not_matched_insert(
            updates={f'"{c}"': f'source."{c}"' for c in arrow_data.schema.names}, predicate=f"source.{_ROW}"
        )
        .execute()
    )


def _replace_keys_spark(  # pragma: no cover - needs Spark
    spark: Any, df: Any, target: str, keys: List[str], output_format: str, contract: Any
) -> None:
    """The same single MERGE on Spark, for a catalog table or a Delta path."""
    from pyspark.sql import functions as F

    _need_replace_keys(df.columns, keys, target)
    name = target[len("table:") :] if target.startswith("table:") else f"delta.`{target}`"
    _spark_add_merge_columns(spark, name, spark.table(name).schema, df, contract)
    # Read once: the keys and the rows must come from the same data. A frame of its own is cached: on
    # Databricks serverless a released frame cannot be used again, and the caller still counts ``df``.
    df, cached = df.select("*"), True
    try:
        df = df.persist()
    except Exception as exc:  # older Databricks serverless has no cache at all
        if "NOT_SUPPORTED" not in str(exc):
            raise
        cached = False
    view = f"_lakelogic_replace_{abs(hash((name, id(df)))) & 0xFFFFFF:06x}"
    try:
        marks = df.select(*[F.col(f"`{k}`").alias(_GONE.format(i)) for i, k in enumerate(keys)]).dropna().distinct()
        rows = df.withColumn(_ROW, F.lit(True))
        rows.unionByName(marks.withColumn(_ROW, F.lit(False)), allowMissingColumns=True).createOrReplaceTempView(view)
        on = " AND ".join(f"t.`{k}` = s.`{_GONE.format(i)}`" for i, k in enumerate(keys))
        names = ", ".join(f"`{c}`" for c in df.columns)
        values = ", ".join(f"s.`{c}`" for c in df.columns)
        spark.sql(
            f"MERGE INTO {name} t USING {view} s ON {on} WHEN MATCHED THEN DELETE "
            f"WHEN NOT MATCHED AND s.{_ROW} THEN INSERT ({names}) VALUES ({values})"
        )
    finally:
        spark.catalog.dropTempView(view)
        if cached:
            df.unpersist()


def _need_partition_columns(columns: Iterable[str], partition_by: List[str], target: str) -> None:
    """A partition column the data lacks is normally dropped from the layout. Here it says which
    rows go, so going on without it would replace too much."""
    missing = [c for c in partition_by if c not in set(columns)]
    if missing:
        raise ValueError(
            f"{target}: replace_partitions needs the partition column(s) {', '.join(missing)} in the data. "
            "Nothing was written."
        )


def _spark_replace_table_partitions(  # pragma: no cover - needs Spark
    spark: Any, df: Any, table_name: str, output_format: str, add_columns: bool = False
) -> None:
    """Replace the partitions ``df`` holds in an existing TABLE.

    ``saveAsTable`` in overwrite mode rebuilds an Iceberg, Parquet or ORC table whatever the
    partition overwrite mode says, so one reprocessed day used to delete every other day. Delta
    honours the mode there, but goes through its replace-table command, which can fail while it
    updates the catalog after the rows are committed; its own partition write does not.
    """
    if output_format == "delta":
        write = df.writeTo(table_name)
        (write.option("mergeSchema", "true") if add_columns else write).overwritePartitions()
        return
    from pyspark.sql import functions as F

    fields = spark.table(table_name).schema.fields
    known = {f.name.lower() for f in fields}
    extra = [c for c in df.columns if c.lower() not in known]
    if extra:
        raise ValueError(
            f"Schema Evolution Blocked: new columns in data not in table {table_name}: {', '.join(extra)}. "
            "Add them to the table first; replacing some partitions cannot."
        )
    have = {c.lower(): c for c in df.columns}
    aligned = df.select(
        *[
            (F.col(f"`{have[f.name.lower()]}`") if f.name.lower() in have else F.lit(None))
            .cast(f.dataType)
            .alias(f.name)
            for f in fields
        ]
    )
    if output_format == "iceberg":
        aligned.writeTo(table_name).overwritePartitions()
    else:
        aligned.write.mode("overwrite").insertInto(table_name)


@contextmanager
def _spark_partition_overwrite(spark, window_only: bool):
    """Dynamic partition overwrite for one write, then the session's own setting again. Left on, a
    later full overwrite in the same session kept partitions it should have replaced.

    Gives True when the session took the setting. Databricks serverless does not have it, so there
    the write has to ask for its own partitions."""
    key = "spark.sql.sources.partitionOverwriteMode"
    if not window_only:
        yield True
        return
    try:
        before = spark.conf.get(key, None)
        spark.conf.set(key, "dynamic")
    except Exception as exc:
        if "CONFIG_NOT_AVAILABLE" not in str(exc):
            raise
        yield False
        return
    try:
        yield True
    finally:
        spark.conf.unset(key) if before is None else spark.conf.set(key, before)


def _partitions_held(arrow_data, partition_by: List[str]) -> str:
    """A delta-rs predicate for exactly the partitions ``arrow_data`` has rows for."""
    from datetime import date, datetime

    def match(column: str, value: Any) -> str:
        name = '"' + column.replace('"', '""') + '"'
        if value is None:
            return f"{name} IS NULL"
        if isinstance(value, bool):
            return f"{name} = {str(value).lower()}"
        if isinstance(value, datetime):
            return f"{name} = arrow_cast('{value.isoformat()}', '{_ts_type(column)}')"
        if isinstance(value, date):
            return f"{name} = DATE '{value.isoformat()}'"
        if isinstance(value, (int, float)):
            return f"{name} = {value}"
        text = str(value).replace("'", "''")
        return f"{name} = '{text}'"

    def _ts_type(column: str) -> str:
        zone = getattr(arrow_data.schema.field(column).type, "tz", None)
        return f'Timestamp(Microsecond, Some("{zone}"))' if zone else "Timestamp(Microsecond, None)"

    held = arrow_data.select(partition_by).group_by(partition_by).aggregate([]).to_pylist()
    return " OR ".join("(" + " AND ".join(match(c, row[c]) for c in partition_by) + ")" for row in held)


def _date_partition_columns(contract, partition_by: List[str]) -> frozenset:
    """Partition columns the contract declares as ``date``.

    A polars ``Date`` column reaches this writer as a pandas midnight ``Timestamp`` (pandas has
    no date dtype), so ``str()`` of the value is ``2026-09-10 00:00:00`` and the sanitised folder
    was ``order_date=2026-09-10_00_00_00`` — while the Delta path, for the same contract, writes
    ``order_date=2026-09-10``. The contract states the type; the folder should follow it.
    """
    if not partition_by or contract is None:
        return frozenset()
    model = getattr(contract, "model", None)
    fields = getattr(model, "fields", None) or []
    wanted = set(partition_by)
    return frozenset(
        getattr(f, "name", None)
        for f in fields
        if getattr(f, "name", None) in wanted and str(getattr(f, "type", "") or "").lower() == "date"
    )


def _partition_groups(
    df, partition_by: List[str], date_columns: frozenset = frozenset()
) -> Iterable[Tuple[Dict[str, Any], Any]]:
    """
    Yield dataframe groups for each partition.

    Args:
        df: pandas.DataFrame to partition.
        partition_by: Partition columns.
        date_columns: Partition columns declared ``date``; their values are yielded as
            ``datetime.date`` so the partition folder reads ``col=YYYY-MM-DD``.

    Yields:
        Tuple of partition values and group dataframe.
    """
    if not partition_by:
        yield {}, df
        return

    grouped = df.groupby(partition_by, dropna=False)
    for keys, group in grouped:
        if not isinstance(keys, tuple):
            keys = (keys,)
        values = dict(zip(partition_by, keys))
        for col in date_columns:
            val = values.get(col)
            if val is not None and hasattr(val, "date") and callable(getattr(val, "date")):
                try:
                    values[col] = val.date()
                except (TypeError, ValueError):  # NaT and friends keep their raw value
                    pass
        yield values, group.reset_index(drop=True)


def _with_scd1_surrogate_key_spark(df, primary_key: List[str], scd1_cfg: Optional[Dict[str, Any]]):  # pragma: no cover
    """``df`` with its SCD1 surrogate key: the first 16 hex of sha256 over the key, "|"-joined.

    The unknown member keeps its configured key rather than being re-hashed.
    """
    if not scd1_cfg or not scd1_cfg.get("surrogate_key") or not primary_key:
        return df
    from pyspark.sql import functions as F

    sk_column = scd1_cfg["surrogate_key"]
    if scd1_cfg.get("surrogate_key_strategy", "hash") == "uuid":
        new_sk = F.expr("substring(uuid(), 1, 16)")
    else:
        pk_concat = F.concat_ws("|", *[F.col(c).cast("string") for c in primary_key])
        new_sk = F.substring(F.sha2(pk_concat, 256), 1, 16)
    unknown_sk = str((scd1_cfg.get("unknown_member") or {}).get("surrogate_key_value", "-1"))
    if sk_column in df.columns:
        new_sk = F.when(F.col(sk_column).cast("string") == F.lit(unknown_sk), F.lit(unknown_sk)).otherwise(new_sk)
    df = df.withColumn(sk_column, new_sk)
    return df.select(sk_column, *[c for c in df.columns if c != sk_column])


def _merge_dedup_order(df):  # pragma: no cover - needs Spark
    """The ORDER BY the merge dedup guard keeps the first row of: newest first, deterministic.

    It was ``monotonically_increasing_id().desc()`` - "the last row read wins" - which is not
    deterministic, and Iceberg's ``MERGE INTO`` refuses a non-deterministic source
    (``INVALID_NON_DETERMINISTIC_EXPRESSIONS``, seen on Spark + Iceberg 2026-11-29). Now: the
    newest ``_lakelogic_processed_at`` / source file first, then a hash of the whole row as the
    tie-break, so the same input keeps the same row on every engine and every run.
    """
    from pyspark.sql import functions as F

    cols = list(df.columns)
    order = [F.col(c).desc_nulls_last() for c in ("_lakelogic_processed_at", "_lakelogic_source") if c in cols]
    return order + [F.xxhash64(*[F.col(c) for c in cols]).desc()]


def _spark_iceberg_merge(  # pragma: no cover
    spark,
    incoming_df,
    table: str,
    primary_key: List[str],
    *,
    scd1_cfg=None,
    cdc_op_field=None,
    cdc_delete_values=None,
    cdc_timestamp_field=None,
    soft_delete_col=None,
    soft_delete_val=True,
    soft_delete_time_col=None,
    soft_delete_reason_col=None,
    merge_dedup_guard=False,
    contract=None,
) -> Dict[str, Any]:
    """``MERGE INTO`` an existing Iceberg catalog table: the same meaning as the Delta merge.

    * a CDC delete with a soft-delete column marks the row; without one it deletes it;
    * matched rows are updated, new keys inserted; the SCD1 surrogate key is computed first;
    * columns the target lacks are added first (``_spark_add_merge_columns``), and the
      UPDATE/INSERT name only the incoming columns, so target-only columns are left alone.
    """
    from pyspark.sql import functions as F

    has_deletes = bool(cdc_op_field and cdc_delete_values and cdc_op_field in incoming_df.columns)
    if has_deletes and soft_delete_col:
        incoming_df = _seed_soft_delete_columns_spark(
            incoming_df,
            soft_delete_col,
            soft_delete_time_col,
            soft_delete_reason_col,
            cdc_op_field,
            cdc_delete_values,
            soft_delete_val,
            cdc_timestamp_field,
            contract,
        )
    incoming_df = _with_scd1_surrogate_key_spark(incoming_df, primary_key, scd1_cfg)
    if merge_dedup_guard:
        from pyspark.sql.window import Window as _W

        _w = _W.partitionBy(*primary_key).orderBy(*_merge_dedup_order(incoming_df))
        incoming_df = (
            incoming_df.withColumn("_dedup_rn", F.row_number().over(_w))
            .filter(F.col("_dedup_rn") == 1)
            .drop("_dedup_rn")
        )

    _spark_add_merge_columns(spark, table, spark.table(table).schema, incoming_df, contract)

    view = f"_lakelogic_merge_{abs(hash((table, id(incoming_df)))) & 0xFFFFFF:06x}"
    incoming_df.createOrReplaceTempView(view)
    cols = list(incoming_df.columns)
    on = " AND ".join(f"t.`{c}` = s.`{c}`" for c in primary_key)
    update = ", ".join(f"t.`{c}` = s.`{c}`" for c in cols if c not in primary_key)
    insert_cols = ", ".join(f"`{c}`" for c in cols)
    insert_vals = ", ".join(f"s.`{c}`" for c in cols)
    clauses = []
    if has_deletes and not soft_delete_col:
        values = ", ".join("'" + str(v).replace("'", "''") + "'" for v in cdc_delete_values)
        clauses.append(f"WHEN MATCHED AND s.`{cdc_op_field}` IN ({values}) THEN DELETE")
        not_deleted = f" AND s.`{cdc_op_field}` NOT IN ({values})"
    else:
        not_deleted = ""
    if update:
        clauses.append(f"WHEN MATCHED THEN UPDATE SET {update}")
    clauses.append(f"WHEN NOT MATCHED{not_deleted} THEN INSERT ({insert_cols}) VALUES ({insert_vals})")
    spark.sql(f"MERGE INTO {table} t USING {view} s ON {on} " + " ".join(clauses))
    try:
        spark.catalog.dropTempView(view)
    except Exception:  # noqa: BLE001
        pass
    _inject_scd1_unknown_member_after_write(spark, table, primary_key, scd1_cfg)
    rows = incoming_df.count()
    logger.info(f"Merged {rows} rows into Iceberg table {table} (MERGE INTO)")
    return {"target": table, "rows_written": rows, "format": "iceberg"}


def _inject_scd1_unknown_member_after_write(
    spark, table_name: str, primary_key: List[str], scd1_cfg
) -> None:  # pragma: no cover
    """The SCD1 dim's unknown member, added to the written table once (idempotent by key)."""
    if not scd1_cfg:
        return
    unknown_cfg = scd1_cfg.get("unknown_member") or {}
    if not unknown_cfg:
        return
    _inject_unknown_member_spark_table(spark, table_name, primary_key, scd1_cfg, unknown_cfg)


def _merge_columns_to_add(have: set, incoming_fields: List[Any], contract: Any) -> List[Any]:
    """The incoming columns a MERGE must first add to its target, as the schema policy allows.

    Under every policy but ``strict`` the new columns are added: a declared column means the table is
    behind the contract. ``strict`` (OLC) refuses any change, in the words Delta's writer uses.
    Without this a Delta MERGE failed on any new column ("Cannot resolve <col> in UPDATE clause").
    """
    new = [f for f in incoming_fields if f.name not in have]
    if not new or contract is None:
        return new
    from lakelogic.core.models import effective_schema_policy

    evolution = (getattr(effective_schema_policy(contract), "evolution", None) or "allow").lower()
    # strict (OLC): the schema must match exactly, so nothing is added, declared or not
    # (conformance OLC-EVO-001). Every other policy adds the new columns.
    if evolution == "strict":
        raise ValueError(
            f"Schema Evolution Blocked (policy=strict): New columns in data not in table: "
            f"{', '.join(f.name for f in new)}"
        )
    return new


def _spark_add_merge_columns(  # pragma: no cover
    spark, table_ref: str, target_schema: Any, incoming_df: Any, contract: Any
) -> None:
    """``ALTER TABLE ... ADD COLUMNS`` for what ``_merge_columns_to_add`` says the target lacks."""
    new = _merge_columns_to_add({f.name for f in target_schema}, list(incoming_df.schema), contract)
    if new:
        spark.sql(
            f"ALTER TABLE {table_ref} ADD COLUMNS ("
            + ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in new)
            + ")"
        )
        logger.info(f"Added {len(new)} column(s) to {table_ref} before MERGE: {', '.join(f.name for f in new)}")


def _spark_merge_dataframe(  # pragma: no cover
    spark,
    incoming_df: Any,
    target: str,
    primary_key: List[str],
    output_format: str,
    location: Optional[str] = None,
    scd1_cfg: Optional[Dict[str, Any]] = None,
    cdc_op_field: Optional[str] = None,
    cdc_delete_values: Optional[List[Any]] = None,
    cdc_timestamp_field: Optional[str] = None,
    soft_delete_col: Optional[str] = None,
    soft_delete_val: Any = True,
    soft_delete_time_col: Optional[str] = None,
    soft_delete_reason_col: Optional[str] = None,
    merge_dedup_guard: bool = False,
    partition_by: Optional[List[str]] = None,
    contract: Any = None,
) -> Dict[str, Any]:
    """
    Perform a native Spark merge (upsert) without collecting to pandas.

    Uses DataFrame joins to update existing records and insert new ones.
    For Delta Lake tables, uses MERGE INTO when available.

    Args:
        spark: SparkSession.
        incoming_df: New data to merge.
        target: Target path or table name.
        primary_key: Primary key columns for matching.
        output_format: Output format (delta, parquet, etc.).

    Returns:
        Metadata about the write.
    """
    from pyspark.sql import functions as F

    is_table = target.startswith("table:")
    table_or_path = target[6:] if is_table else target

    # For Delta tables, use native MERGE INTO — a catalog table by its name, a Delta table
    # written by path by its path. Path targets used to skip this and always rewrite the
    # whole table, although the by-path branch below was there for them.
    if output_format == "delta":
        # ── Pre-process incoming_df for soft deletes BEFORE checking target ──
        # This ensures the schema includes soft-delete columns even on first write.
        is_soft_delete = bool(cdc_op_field and cdc_delete_values and soft_delete_col)
        is_hard_delete = bool(cdc_op_field and cdc_delete_values and not soft_delete_col)

        if is_soft_delete and cdc_op_field in incoming_df.columns:
            # A live row is flagged False, never empty: `WHERE NOT deleted` skips an empty flag.
            incoming_df = _seed_soft_delete_columns_spark(
                incoming_df,
                soft_delete_col,
                soft_delete_time_col,
                soft_delete_reason_col,
                cdc_op_field,
                cdc_delete_values,
                soft_delete_val,
                cdc_timestamp_field,
                contract,
            )

        # SCD1 SURROGATE KEY on the INCOMING rows, before either Delta path. The key was only
        # computed by the DataFrame fallback below, which Databricks never reaches: the first
        # write and the Delta MERGE both wrote it as NULL (live, 2026-09-29), so every fact's
        # key lookup against the dim resolved to nothing. Same expression as the fallback.
        incoming_df = _with_scd1_surrogate_key_spark(incoming_df, primary_key, scd1_cfg)

        _merged = False
        try:
            from delta.tables import DeltaTable

            # A catalog NAME is asked of the catalog, never of isDeltaTable: isDeltaTable takes a
            # PATH, and on Databricks a name there raises "Path must be absolute" instead of
            # answering no — so every merge into a catalog table abandoned the native MERGE for
            # the full-table rewrite (found 2026-10-14).
            _target_exists = (
                spark.catalog.tableExists(table_or_path) if is_table else DeltaTable.isDeltaTable(spark, table_or_path)
            )
            if _target_exists:
                delta_table = (
                    DeltaTable.forName(spark, table_or_path) if is_table else DeltaTable.forPath(spark, table_or_path)
                )
                _spark_add_merge_columns(
                    spark,
                    table_or_path if is_table else f"delta.`{table_or_path}`",
                    delta_table.toDF().schema,
                    incoming_df,
                    contract,
                )
                delta_table = (
                    DeltaTable.forName(spark, table_or_path) if is_table else DeltaTable.forPath(spark, table_or_path)
                )
                merge_condition = " AND ".join([f"target.{col} = source.{col}" for col in primary_key])

                # ── Dedup guard: deduplicate incoming by PK before MERGE ──
                # Disabled by default. Enable via merge_dedup_guard: true.
                if merge_dedup_guard:
                    from pyspark.sql.window import Window as _W

                    _dedup_w = _W.partitionBy(*primary_key).orderBy(*_merge_dedup_order(incoming_df))
                    _pre_count = incoming_df.count()
                    incoming_df = (
                        incoming_df.withColumn("_dedup_rn", F.row_number().over(_dedup_w))
                        .filter(F.col("_dedup_rn") == 1)
                        .drop("_dedup_rn")
                    )
                    _post_count = incoming_df.count()
                    if _pre_count != _post_count:
                        logger.warning(
                            f"Spark merge dedup guard: {_pre_count} → {_post_count} rows "
                            f"(dropped {_pre_count - _post_count} duplicate PKs). "
                            f"Consider adding explicit dedup in your contract SQL."
                        )

                update_cols = {col: f"source.{col}" for col in incoming_df.columns if col not in primary_key}
                insert_cols = {col: f"source.{col}" for col in incoming_df.columns}

                merge_builder = delta_table.alias("target").merge(incoming_df.alias("source"), merge_condition)

                if is_hard_delete:
                    in_vals = ",".join([f"'{v}'" for v in cdc_delete_values])
                    delete_cond_str = f"source.{cdc_op_field} IN ({in_vals})"
                    insert_cond_str = f"source.{cdc_op_field} NOT IN ({in_vals})"

                    merge_builder = (
                        merge_builder.whenMatchedDelete(condition=delete_cond_str)
                        .whenMatchedUpdate(set=update_cols)
                        .whenNotMatchedInsert(condition=insert_cond_str, values=insert_cols)
                    )
                else:
                    merge_builder = merge_builder.whenMatchedUpdate(set=update_cols).whenNotMatchedInsert(
                        values=insert_cols
                    )

                merge_builder.execute()
                _merged = True
        except Exception as e:
            # A merge that cannot merge FAILS THE RUN (owner decision, 2026-10-14). It used to fall
            # back to rewriting the whole table, which turns a merge problem into a full overwrite
            # of a table that holds data — and on Databricks that fallback was taken on every run.
            raise MergeFailed(
                f"Delta MERGE into {table_or_path} failed, so the run stopped rather than rewrite the table: {e}"
            ) from e
        if _merged:
            # After the try: the MERGE has committed, so a failure here is not a merge failure and
            # must not be reported as one (it was, live on Databricks, 2026-10-14).
            _inject_scd1_unknown_member_after_write(spark, table_or_path, primary_key, scd1_cfg)
            rows_written = incoming_df.count()
            logger.info(f"Merged {rows_written} rows into Delta table {table_or_path}")
            return {
                "target": table_or_path,
                "rows_written": rows_written,
                "format": output_format,
            }

    # Iceberg catalog table: a real MERGE INTO (one snapshot, only the changed files), as Delta
    # gets above. It used to fall through to the full-table rewrite below on every run.
    if output_format == "iceberg" and is_table:
        try:
            if spark.catalog.tableExists(table_or_path):
                return _spark_iceberg_merge(
                    spark,
                    incoming_df,
                    table_or_path,
                    primary_key,
                    scd1_cfg=scd1_cfg,
                    cdc_op_field=cdc_op_field,
                    cdc_delete_values=cdc_delete_values,
                    cdc_timestamp_field=cdc_timestamp_field,
                    soft_delete_col=soft_delete_col,
                    soft_delete_val=soft_delete_val,
                    soft_delete_time_col=soft_delete_time_col,
                    soft_delete_reason_col=soft_delete_reason_col,
                    merge_dedup_guard=merge_dedup_guard,
                    contract=contract,
                )
        except Exception as e:
            raise MergeFailed(
                f"Iceberg MERGE INTO {table_or_path} failed, so the run stopped rather than rewrite the table: {e}"
            ) from e

    # Fallback: DataFrame-based merge for non-Delta or when Delta unavailable
    try:
        if is_table and spark.catalog.tableExists(table_or_path):
            existing_df = spark.table(table_or_path)
        elif not is_table and _spark_path_holds_table(spark, output_format, table_or_path):
            existing_df = spark.read.format(output_format).load(table_or_path)
        else:
            # No existing data — seed soft-delete columns before first write
            # so the table schema includes them from creation.
            incoming_df = _seed_soft_delete_columns_spark(
                incoming_df,
                soft_delete_col,
                soft_delete_time_col,
                soft_delete_reason_col,
                cdc_op_field,
                cdc_delete_values,
                soft_delete_val,
                cdc_timestamp_field,
                contract,
            )
            writer = incoming_df.write.format(output_format)
            _create_parts = _spark_partition_columns(spark, incoming_df, target, partition_by, output_format)
            if _create_parts:
                writer = writer.partitionBy(*_create_parts)
            if is_table:
                _spark_save_as_table(writer, table_or_path, "overwrite", location)
            else:
                writer.mode("overwrite").save(table_or_path)
            if is_table:
                _inject_scd1_unknown_member_after_write(spark, table_or_path, primary_key, scd1_cfg)
            rows_written = incoming_df.count()
            logger.info(f"Wrote {rows_written} rows to {table_or_path} (no existing data)")
            return {
                "target": table_or_path,
                "rows_written": rows_written,
                "format": output_format,
            }
    except Exception:
        # Target doesn't exist yet — seed soft-delete columns before first write
        incoming_df = _seed_soft_delete_columns_spark(
            incoming_df,
            soft_delete_col,
            soft_delete_time_col,
            soft_delete_reason_col,
            cdc_op_field,
            cdc_delete_values,
            soft_delete_val,
            cdc_timestamp_field,
            contract,
        )
        writer = incoming_df.write.format(output_format)
        _create_parts = _spark_partition_columns(spark, incoming_df, target, partition_by, output_format)
        if _create_parts:
            writer = writer.partitionBy(*_create_parts)
        if is_table:
            _spark_save_as_table(writer, table_or_path, "overwrite", location)
        else:
            writer.mode("overwrite").save(table_or_path)
        if is_table:
            _inject_scd1_unknown_member_after_write(spark, table_or_path, primary_key, scd1_cfg)
        rows_written = incoming_df.count()
        logger.info(f"Wrote {rows_written} rows to {table_or_path} (new target)")
        return {
            "target": table_or_path,
            "rows_written": rows_written,
            "format": output_format,
        }

    # Perform merge via anti-join + union
    # 1. Find rows in existing that DON'T match incoming (to keep unchanged)
    # 2. Union with all incoming rows (which are updates or inserts)

    # ── Dedup guard for DataFrame-based merge fallback ───────────
    # Disabled by default. Enable via merge_dedup_guard: true.
    if merge_dedup_guard:
        from pyspark.sql.window import Window as _W

        _dedup_w = _W.partitionBy(*primary_key).orderBy(*_merge_dedup_order(incoming_df))
        incoming_df = (
            incoming_df.withColumn("_dedup_rn", F.row_number().over(_dedup_w))
            .filter(F.col("_dedup_rn") == 1)
            .drop("_dedup_rn")
        )

    _join_condition = [existing_df[col] == incoming_df[col] for col in primary_key]

    # A change feed's DELETES. Only the catalog-table Delta MERGE above handled them; a target
    # written by PATH (and every non-Delta format) came through here, where a delete was merged
    # as an ordinary update: the row stayed, unmarked.
    _has_deletes = bool(cdc_op_field and cdc_delete_values and cdc_op_field in incoming_df.columns)
    if _has_deletes and soft_delete_col:
        incoming_df = _seed_soft_delete_columns_spark(
            incoming_df,
            soft_delete_col,
            soft_delete_time_col,
            soft_delete_reason_col,
            cdc_op_field,
            cdc_delete_values,
            soft_delete_val,
            cdc_timestamp_field,
            contract,
        )

    # Get non-matching existing rows (rows not being updated)
    unchanged = existing_df.join(incoming_df, on=primary_key, how="left_anti")
    if _has_deletes and not soft_delete_col:
        # No soft-delete column: the delete removes the row. Its key is already out of
        # `unchanged`; the delete marker itself is not written.
        incoming_df = incoming_df.filter(~F.col(cdc_op_field).isin(list(cdc_delete_values)))

    # Align columns
    all_columns = list(
        dict.fromkeys(existing_df.columns + [c for c in incoming_df.columns if c not in existing_df.columns])
    )
    for col in all_columns:
        if col not in unchanged.columns:
            unchanged = unchanged.withColumn(col, F.lit(None))
        if col not in incoming_df.columns:
            incoming_df = incoming_df.withColumn(col, F.lit(None))

    unchanged = unchanged.select(*all_columns)
    incoming_df = incoming_df.select(*all_columns)

    merged = unchanged.union(incoming_df)

    # ── SCD1 Surrogate Key Injection ─────────────────────────────
    if scd1_cfg and scd1_cfg.get("surrogate_key"):
        sk_column = scd1_cfg["surrogate_key"]
        sk_strategy = scd1_cfg.get("surrogate_key_strategy", "hash")
        pk_concat = F.concat_ws("|", *[F.col(c).cast("string") for c in primary_key])
        if sk_strategy == "uuid":
            new_sk = F.expr("substring(uuid(), 1, 16)")
        else:
            new_sk = F.substring(F.sha2(pk_concat, 256), 1, 16)
        # The unknown member keeps its key — see the same note in `_merge_frames`. Without
        # this the `-1` row is re-hashed, `_inject_unknown_member_spark` (idempotent by SK
        # value) no longer finds it, and every run adds another.
        unknown_sk = str((scd1_cfg.get("unknown_member") or {}).get("surrogate_key_value", "-1"))
        if sk_column in merged.columns:
            new_sk = F.when(F.col(sk_column).cast("string") == F.lit(unknown_sk), F.lit(unknown_sk)).otherwise(new_sk)
        merged = merged.withColumn(sk_column, new_sk)

    # ── SCD1 Unknown Member Injection ────────────────────────────
    if scd1_cfg:
        unknown_cfg = scd1_cfg.get("unknown_member", {})
        if unknown_cfg and unknown_cfg.get("enabled", True):
            merged = _inject_unknown_member_spark(merged, primary_key, scd1_cfg, unknown_cfg)

    # ── Enforce SCD1 Column Ordering ─────────────────────────────
    if scd1_cfg and scd1_cfg.get("surrogate_key") and scd1_cfg["surrogate_key"] in merged.columns:
        sk_column = scd1_cfg["surrogate_key"]
        other_cols = [c for c in merged.columns if c != sk_column]
        merged = merged.select(sk_column, *other_cols)

    writer = merged.write.format(output_format)
    # The rewrite replaces the WHOLE table, so it must carry the table's partitioning: without
    # it Delta refuses the overwrite (DELTA_METADATA_MISMATCH) — found on Databricks, 2026-10-14,
    # on every silver table a generated project's DDL step had created partitioned.
    _merge_parts = _spark_partition_columns(spark, merged, target, partition_by, output_format)
    if _merge_parts:
        writer = writer.partitionBy(*_merge_parts)
    if is_table:
        _spark_save_as_table(writer, table_or_path, "overwrite", location)
    else:
        writer.mode("overwrite").save(table_or_path)

    rows_written = merged.count()
    logger.info(f"Merged {rows_written} rows to {table_or_path}")
    return {
        "target": table_or_path,
        "rows_written": rows_written,
        "format": output_format,
    }


def _spark_scd2_late_arrivals(  # pragma: no cover
    existing_df,
    incoming_df,
    late_keys,
    primary_key: List[str],
    scd2_cfg: Dict[str, Any],
    effective_from: str,
    effective_to: str,
    current_flag: str,
    effective_from_default: Optional[str],
):
    """
    Slot late-arriving changes into existing Spark SCD2 history.

    Native Spark counterpart of the late-arrival block in ``_scd2_frames``: for
    keys whose incoming change date falls before the live version's start, split
    the version whose interval contains that date and insert the incoming row
    CLOSED, leaving ``is_current`` on the genuinely-latest version.

    As in the pandas engine, no existing row's ``effective_from`` is mutated —
    the surrogate key is sha256(pk | effective_from), so stored keys never churn
    and facts already referencing them keep resolving.  Only the split row's
    ``effective_to`` moves.

    Returns ``(rewritten_existing_rows, inserted_versions)`` for the late keys,
    left for the caller to column-align and union.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    track_columns = scd2_cfg.get("track_columns")
    change_reason_col = scd2_cfg.get("change_reason_column", "_change_reason")

    late_existing = existing_df.join(late_keys, on=primary_key, how="inner")
    late_incoming = incoming_df.join(late_keys, on=primary_key, how="inner")

    # The change date is already stamped onto incoming's effective_from above.
    change_dates = late_incoming.select(*primary_key, F.col(effective_from).alias("_llg_cd")).distinct()
    joined = late_existing.join(change_dates, on=primary_key, how="inner")

    # The version whose half-open [effective_from, effective_to) interval
    # contains the change date; latest start wins if history already overlaps.
    contained = joined.filter(
        (F.col(effective_from) <= F.col("_llg_cd"))
        & (F.col(effective_to).isNull() | (F.col("_llg_cd") < F.col(effective_to)))
    )
    container = (
        contained.withColumn(
            "_llg_rn",
            F.row_number().over(Window.partitionBy(*primary_key).orderBy(F.col(effective_from).desc())),
        )
        .filter(F.col("_llg_rn") == 1)
        .drop("_llg_rn")
    )
    old_cols = [c for c in (track_columns or []) if c in container.columns and c in late_incoming.columns]
    container_sel = container.select(
        *primary_key,
        F.col(effective_from).alias("_llg_split_from"),
        F.col(effective_to).alias("_llg_split_to"),
        *[F.col(c).alias(f"_llg_old_{c}") for c in old_cols],
    )

    # Where no interval contains the date (pre-history, or a gap in history) the
    # new version must stop at the start of the next version so it cannot
    # overlap what follows.  `_llg_has_prev` separates "gap" from "pre-history".
    bounds = joined.groupBy(*primary_key).agg(
        F.min(F.when(F.col(effective_from) > F.col("_llg_cd"), F.col(effective_from))).alias("_llg_next_from"),
        F.max(F.when(F.col(effective_from) <= F.col("_llg_cd"), F.lit(True))).alias("_llg_has_prev"),
    )

    ctx = late_incoming.join(container_sel, on=primary_key, how="left").join(bounds, on=primary_key, how="left")

    # Change detection compares against the version in effect AT the change
    # date, not the current row — otherwise a replayed record inserts a
    # duplicate version that says nothing changed.
    change_conds = [~F.col(c).eqNullSafe(F.col(f"_llg_old_{c}")) for c in old_cols]
    if track_columns and change_conds:
        any_changed = change_conds[0]
        for cond in change_conds[1:]:
            any_changed = any_changed | cond
        changed_expr = F.col("_llg_split_from").isNull() | any_changed
    else:
        changed_expr = F.lit(True)

    applied = ctx.filter(changed_expr)

    if change_reason_col:
        if track_columns and old_cols:
            reason_expr = F.concat_ws(
                ",", *[F.when(~F.col(c).eqNullSafe(F.col(f"_llg_old_{c}")), F.lit(c)) for c in old_cols]
            )
        else:
            reason_expr = F.lit("all")
        applied = applied.withColumn(
            change_reason_col,
            F.when(F.col("_llg_split_from").isNull(), F.lit("late_arrival")).otherwise(reason_expr).cast("string"),
        )

    sentinel = (
        F.to_timestamp(F.lit(effective_from_default))
        if effective_from_default is not None
        else F.lit(None).cast("timestamp")
    )

    helper_cols = ["_llg_split_from", "_llg_split_to", "_llg_next_from", "_llg_has_prev"] + [
        f"_llg_old_{c}" for c in old_cols
    ]
    inserted = (
        applied.withColumn(
            "_llg_new_to",
            F.when(F.col("_llg_split_from").isNotNull(), F.col("_llg_split_to")).otherwise(
                F.coalesce(F.col("_llg_next_from"), F.col(effective_to))
            ),
        )
        .withColumn(
            "_llg_new_from",
            F.when(F.col("_llg_split_from").isNotNull(), F.col(effective_from))
            # Before every known version → it becomes the earliest one, so it
            # starts at the origin sentinel, like an initial load's first
            # version.  In a gap, history already precedes it: use the change date.
            .when(F.col("_llg_has_prev").isNull() & (sentinel < F.col("_llg_next_from")), sentinel)
            .otherwise(F.col(effective_from)),
        )
        .withColumn(effective_to, F.col("_llg_new_to"))
        .withColumn(effective_from, F.col("_llg_new_from"))
        # A late row lands inside history, so it is closed and is_current does not move.
        .withColumn(current_flag, F.lit(False))
        .drop("_llg_new_to", "_llg_new_from", *helper_cols)
    )

    splits = (
        applied.filter(F.col("_llg_split_from").isNotNull())
        .select(
            *primary_key,
            F.col("_llg_split_from").alias("_llg_tgt_from"),
            F.col(effective_from).alias("_llg_cut_at"),
        )
        .distinct()
    )
    rewritten = (
        late_existing.join(splits, on=primary_key, how="left")
        .withColumn(
            effective_to,
            F.when(
                F.col("_llg_tgt_from").isNotNull() & (F.col(effective_from) == F.col("_llg_tgt_from")),
                F.col("_llg_cut_at"),
            ).otherwise(F.col(effective_to)),
        )
        .drop("_llg_tgt_from", "_llg_cut_at")
    )
    if change_reason_col:
        rewritten = rewritten.withColumn(change_reason_col, F.lit(None).cast("string"))

    return rewritten, inserted


def _spark_align_to_table(df: Any, table_fields: Any, target: str) -> Any:  # pragma: no cover
    """``df`` in the table's columns, order and types, for an SCD2 overwrite of an existing table.

    Upstream columns the contract does not declare (Salesforce silver's Name, attributes,
    CreatedDate) failed the overwrite with a Delta schema mismatch wherever it cannot replace
    the schema (Fabric), on the first load and on every rerun (2026-11-01). They are dropped,
    and a table column the frame lacks is written as null.
    """
    from pyspark.sql import functions as F

    names = {f.name for f in table_fields}
    extra = [c for c in df.columns if c not in names]
    if extra:
        logger.warning(f"SCD2 {target}: dropping columns the table does not have: {', '.join(extra)}")
    return df.select(
        *[(F.col(f.name) if f.name in df.columns else F.lit(None)).cast(f.dataType).alias(f.name) for f in table_fields]
    )


def _spark_scd2_dataframe(  # pragma: no cover
    spark,
    incoming_df: Any,
    target: str,
    primary_key: List[str],
    scd2_cfg: Dict[str, Any],
    output_format: str,
    location: Optional[str] = None,
    merge_dedup_guard: bool = False,
    partition_by: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Perform native Spark SCD2 (Slowly Changing Dimension Type 2) without collecting to pandas.

    Closes current records and appends new versions using Spark DataFrame operations.

    Args:
        spark: SparkSession.
        incoming_df: New data with updates.
        target: Target path or table name.
        primary_key: Primary key columns.
        scd2_cfg: SCD2 configuration (effective_from_field, effective_to_field, current_flag_field).
        output_format: Output format.

    Returns:
        Metadata about the write.
    """
    from pyspark.sql import functions as F

    effective_from = scd2_cfg.get("effective_from_field", "effective_from")
    effective_to = scd2_cfg.get("effective_to_field", "effective_to")
    current_flag = scd2_cfg.get("current_flag_field", "is_current")

    ts_field = scd2_cfg.get("timestamp_field")
    change_date_field: str = ts_field or scd2_cfg.get("change_date_field", effective_from)
    effective_to_default = (
        scd2_cfg.get("end_date_default")
        if "end_date_default" in scd2_cfg
        else scd2_cfg.get("effective_to_default", "9999-12-31")
    )
    effective_from_default = (
        scd2_cfg.get("start_date_default")
        if "start_date_default" in scd2_cfg
        else scd2_cfg.get("effective_from_default", SCD2_DEFAULT_EFFECTIVE_FROM)
    )

    now_value = scd2_cfg.get("default_effective_from")
    if not now_value:
        now_value = datetime.now(timezone.utc).replace(microsecond=0).isoformat()

    # ── Dedup guard: deduplicate incoming by PK before SCD2 processing ──
    if merge_dedup_guard:
        from pyspark.sql.window import Window as _W

        _pre_count = incoming_df.count()
        # Order by change_date_field to keep latest
        _dedup_w = _W.partitionBy(*primary_key).orderBy(F.col(change_date_field).desc())
        incoming_df = (
            incoming_df.withColumn("_dedup_rn", F.row_number().over(_dedup_w))
            .filter(F.col("_dedup_rn") == 1)
            .drop("_dedup_rn")
        )
        _post_count = incoming_df.count()
        if _pre_count != _post_count:
            logger.warning(
                f"Spark SCD2 merge dedup guard: {_pre_count} → {_post_count} rows "
                f"(dropped {_pre_count - _post_count} duplicate PKs). "
            )

    is_table = target.startswith("table:")
    table_or_path = target[6:] if is_table else target

    # Always stamp SCD2 control columns on incoming — the materializer owns
    # these fields.  The columns may already exist (from DDL or contract
    # schema) but with NULL values which must be overwritten.
    if change_date_field and change_date_field in incoming_df.columns:
        # A NULL change date (e.g. effective_from itself, added as NULL by schema
        # alignment when no timestamp_field is set) falls back to now, as the
        # pandas path does; otherwise new versions get NULL effective_from,
        # closed rows get NULL effective_to and version ordering inverts.
        incoming_df = incoming_df.withColumn(
            effective_from,
            F.coalesce(F.col(change_date_field).cast("timestamp"), F.to_timestamp(F.lit(now_value))),
        )
    else:
        incoming_df = incoming_df.withColumn(effective_from, F.to_timestamp(F.lit(now_value)))

    if effective_to_default is None:
        incoming_df = incoming_df.withColumn(effective_to, F.lit(None).cast("timestamp"))
    else:
        incoming_df = incoming_df.withColumn(effective_to, F.to_timestamp(F.lit(effective_to_default)))

    incoming_df = incoming_df.withColumn(current_flag, F.lit(True))

    # Try to read existing data
    existing_df = None
    try:
        if is_table and spark.catalog.tableExists(table_or_path):
            existing_df = spark.table(table_or_path)
        elif not is_table:
            # Probe via Spark for both local AND cloud paths (abfss://, s3://, etc.)
            existing_df = spark.read.format(output_format).load(table_or_path)
    except Exception:
        pass

    if existing_df is None or existing_df.isEmpty():
        # Initial load represents pre-existing history: stamp effective_from with
        # the configured start-of-time sentinel (default 1900-01-01) so the first
        # version reads as "valid since the beginning", matching the polars/pandas
        # engine (see _scd2_frames). Done BEFORE the surrogate key so the SK is
        # derived from the same effective_from value on every engine.
        # (Previously the Spark path left effective_from = the change/timestamp
        # column here, ignoring start_date_default — an engine inconsistency.)
        if effective_from_default is not None:
            incoming_df = incoming_df.withColumn(effective_from, F.to_timestamp(F.lit(effective_from_default)))

        # Generate surrogate key for initial load
        sk_column = scd2_cfg.get("surrogate_key", "_sk")
        sk_strategy = scd2_cfg.get("surrogate_key_strategy", "hash")
        if sk_column:
            pk_concat = F.concat_ws(
                "|", *[F.col(c).cast("string") for c in primary_key], F.col(effective_from).cast("string")
            )
            if sk_strategy == "uuid":
                incoming_df = incoming_df.withColumn(sk_column, F.expr("substring(uuid(), 1, 16)"))
            else:
                incoming_df = incoming_df.withColumn(sk_column, F.substring(F.sha2(pk_concat, 256), 1, 16))

        # Stamp version + change-reason here too, so the initial-load schema is
        # IDENTICAL to the merge path's (below). Otherwise a re-run overwrites the
        # table with a differently-shaped frame and fails with DELTA_METADATA_MISMATCH
        # under UC Table ACLs (auto schema migration disallowed).
        _init_version_col = scd2_cfg.get("version_column", "_version")
        if _init_version_col:
            from pyspark.sql.window import Window as _InitWindow

            _init_w = _InitWindow.partitionBy(*primary_key).orderBy(F.col(effective_from).asc())
            incoming_df = incoming_df.withColumn(_init_version_col, F.row_number().over(_init_w).cast("long"))
        _init_reason_col = scd2_cfg.get("change_reason_column", "_change_reason")
        if _init_reason_col:
            incoming_df = incoming_df.withColumn(_init_reason_col, F.lit("initial").cast("string"))

        # Inject the Kimball 'Unknown Member' (-1) on the INITIAL load too. The
        # merge path below does this, but the initial-load branch returns early —
        # so without this a freshly built dimension never gets its unknown member,
        # and facts have nothing to point unmatched keys at.
        # Only inject when `unknown_member` is explicitly configured — matches the
        # pandas (DuckDB/Polars) path, which requires the block to be present.
        _init_um_cfg = scd2_cfg.get("unknown_member")
        if _init_um_cfg is not None and _init_um_cfg.get("enabled", True):
            incoming_df = _inject_unknown_member_spark(incoming_df, primary_key, scd2_cfg, _init_um_cfg)

        if existing_df is not None:
            incoming_df = _spark_align_to_table(incoming_df, existing_df.schema.fields, table_or_path)

        # No existing data, just write incoming
        writer = incoming_df.write.format(output_format)
        _create_parts = _spark_partition_columns(spark, incoming_df, target, partition_by, output_format)
        if _create_parts:
            writer = writer.partitionBy(*_create_parts)
        if is_table:
            _spark_save_as_table(writer, table_or_path, "overwrite", location)
        else:
            writer.mode("overwrite").save(table_or_path)
        rows_written = incoming_df.count()
        logger.info(f"Wrote {rows_written} SCD2 rows to {table_or_path} (initial load)")
        return {
            "target": table_or_path,
            "rows_written": rows_written,
            "format": output_format,
        }

    # Ensure existing has SCD2 columns
    if effective_from not in existing_df.columns:
        existing_df = existing_df.withColumn(effective_from, F.to_timestamp(F.lit(effective_from_default)))
    if effective_to not in existing_df.columns:
        if effective_to_default is None:
            existing_df = existing_df.withColumn(effective_to, F.lit(None).cast("timestamp"))
        else:
            existing_df = existing_df.withColumn(effective_to, F.to_timestamp(F.lit(effective_to_default)))
    if current_flag not in existing_df.columns:
        if effective_to_default is None:
            existing_df = existing_df.withColumn(current_flag, F.col(effective_to).isNull())
        else:
            existing_df = existing_df.withColumn(
                current_flag, F.col(effective_to) == F.to_timestamp(F.lit(effective_to_default))
            )

    # Get incoming keys
    incoming_keys = incoming_df.select(*primary_key).distinct()
    track_columns = scd2_cfg.get("track_columns")  # optional list of columns to watch

    # ── Late-arrival routing ─────────────────────────────────────
    # The chronological path below closes the is_current row and appends after
    # it, which corrupts history when the incoming change date actually falls
    # inside an already-closed interval (inverted intervals, is_current jumping
    # backwards onto an older fact, overlapping versions).  Keys whose change
    # date precedes the live version's start are peeled off here and slotted
    # into history instead; every other key flows through below untouched.
    late_result = None
    late_keys = (
        incoming_df.select(*primary_key, F.col(effective_from).alias("_llg_new_from"))
        .distinct()
        .join(
            existing_df.filter(F.col(current_flag)).select(*primary_key, F.col(effective_from).alias("_llg_cur_from")),
            on=primary_key,
            how="inner",
        )
        .filter(F.col("_llg_new_from") < F.col("_llg_cur_from"))
        .select(*primary_key)
        .distinct()
    )
    if not late_keys.isEmpty():
        late_result = _spark_scd2_late_arrivals(
            existing_df,
            incoming_df,
            late_keys,
            primary_key,
            scd2_cfg,
            effective_from,
            effective_to,
            current_flag,
            effective_from_default,
        )
        existing_df = existing_df.join(late_keys, on=primary_key, how="left_anti")
        incoming_df = incoming_df.join(late_keys, on=primary_key, how="left_anti")
        incoming_keys = incoming_df.select(*primary_key).distinct()

    # Candidate matches: existing current rows whose key appears in incoming
    candidates = existing_df.join(incoming_keys, on=primary_key, how="inner").filter(F.col(current_flag))

    if track_columns:
        # Join candidates with full incoming rows so we can compare field values
        inc_alias = incoming_df.select(
            *primary_key,
            *[F.col(c).alias(f"_inc_{c}") for c in track_columns if c in incoming_df.columns],
        ).distinct()
        candidates_with_inc = candidates.join(inc_alias, on=primary_key, how="left")

        # Build per-column change condition: NULLsafe inequality
        change_conditions = [
            F.col(c) != F.col(f"_inc_{c}")
            for c in track_columns
            if c in candidates.columns and c in incoming_df.columns
        ]
        if change_conditions:
            any_changed = change_conditions[0]
            for cond in change_conditions[1:]:
                any_changed = any_changed | cond
            records_to_close = candidates_with_inc.filter(any_changed).drop(*[f"_inc_{c}" for c in track_columns])
            # Incoming rows that actually triggered a change (used for new versions below)
            changed_keys = records_to_close.select(*primary_key).distinct()

            # Also keep completely new keys that aren't in the dimension yet
            existing_keys = existing_df.select(*primary_key).distinct()
            new_keys = incoming_keys.join(existing_keys, on=primary_key, how="left_anti").distinct()

            keys_to_keep = changed_keys.unionByName(new_keys)
            incoming_df = incoming_df.join(keys_to_keep, on=primary_key, how="inner")
        else:
            records_to_close = candidates
            # When track_columns has no changes, filter incoming to ONLY completely new keys!
            existing_keys = existing_df.select(*primary_key).distinct()
            new_keys = incoming_keys.join(existing_keys, on=primary_key, how="left_anti").distinct()
            incoming_df = incoming_df.join(new_keys, on=primary_key, how="inner")
    else:
        # Original behaviour: always close+version on any key match
        records_to_close = candidates

    # Records to keep unchanged: not matching incoming keys OR already closed
    unchanged = existing_df.join(incoming_keys, on=primary_key, how="left_anti")
    already_closed = existing_df.join(incoming_keys, on=primary_key, how="inner").filter(~F.col(current_flag))

    # Existing CURRENT rows whose key IS in incoming but is NOT being closed
    # (tracked columns unchanged) — retain them as-is. `unchanged` above only
    # covers keys ABSENT from incoming; without this, a re-run with unchanged data
    # drops every still-current row and the dimension collapses to just the
    # unknown-member row.
    _closing_keys = records_to_close.select(*primary_key).distinct()
    retained_current = candidates.join(_closing_keys, on=primary_key, how="left_anti")

    # Stamp effective_to on records being closed
    incoming_effective = incoming_df.select(*primary_key, F.col(effective_from).alias("_new_effective_from")).distinct()

    closed_records = (
        records_to_close.join(incoming_effective, on=primary_key, how="left")
        .withColumn(effective_to, F.col("_new_effective_from"))
        .withColumn(current_flag, F.lit(False))
        .drop("_new_effective_from")
    )

    # ── Change reason column (Spark) ────────────────────────────
    change_reason_col = scd2_cfg.get("change_reason_column", "_change_reason")
    if change_reason_col:
        # Incoming rows that matched existing keys: compute which fields changed
        if track_columns:
            # Join incoming with existing current rows to compare fields
            existing_current = existing_df.filter(F.col(current_flag))
            inc_with_existing = incoming_df.join(
                existing_current.select(
                    *primary_key,
                    *[F.col(c).alias(f"_old_{c}") for c in track_columns if c in existing_current.columns],
                ),
                on=primary_key,
                how="left",
            )
            # Build per-column change indicator
            change_parts = [
                F.when(
                    F.col(c) != F.col(f"_old_{c}"),
                    F.lit(c),
                )
                for c in track_columns
                if c in existing_current.columns
            ]
            if change_parts:
                reason_expr = F.concat_ws(
                    ",",
                    *change_parts,
                )
                # NULL _old_ columns mean new key → initial_load
                first_old = f"_old_{track_columns[0]}"
                incoming_df = inc_with_existing.withColumn(
                    change_reason_col,
                    F.when(
                        F.col(first_old).isNull(),
                        F.lit("initial_load"),
                    ).otherwise(reason_expr),
                ).drop(*[f"_old_{c}" for c in track_columns])
            else:
                incoming_df = incoming_df.withColumn(change_reason_col, F.lit("all"))
        else:
            # No track_columns → stamp "all" for existing keys, "initial_load" for new
            existing_keys = existing_df.select(*primary_key).distinct()
            incoming_df = (
                incoming_df.join(
                    existing_keys.withColumn("_existed", F.lit(True)),
                    on=primary_key,
                    how="left",
                )
                .withColumn(
                    change_reason_col,
                    F.when(
                        F.col("_existed").isNull(),
                        F.lit("initial_load"),
                    ).otherwise(F.lit("all")),
                )
                .drop("_existed")
            )

        # A version carried forward keeps the reason it was opened with, as the pandas and
        # polars engines do. Blanking it erased `unknown_member`, the marker the unknown-member
        # injection checks, so every re-run of an unchanged dimension added another unknown
        # member (LakeWell gold_dim_crm_member, 2026-12-04). NULL only where the stored table
        # has no reason column yet.
        def _keep_reason(frame):
            if change_reason_col in frame.columns:
                return frame
            return frame.withColumn(change_reason_col, F.lit(None).cast("string"))

        unchanged = _keep_reason(unchanged)
        already_closed = _keep_reason(already_closed)
        closed_records = _keep_reason(closed_records)
        retained_current = _keep_reason(retained_current)

    # New PKs (first-ever version) begin at the beginning-of-time default, matching
    # the pandas/polars engines; UPDATED PKs keep their change_date as the open date.
    # Prior-version closing above already used the change_date, so this only re-stamps
    # brand-new keys — otherwise Spark opened a new record at its own event timestamp
    # (an engine inconsistency the SCD2 conformance case now guards against).
    if effective_from_default is not None:
        _existed_keys = existing_df.select(*primary_key).distinct().withColumn("__olc_existed", F.lit(True))
        incoming_df = (
            incoming_df.join(_existed_keys, on=primary_key, how="left")
            .withColumn(
                effective_from,
                F.when(
                    F.col("__olc_existed").isNull(),
                    F.to_timestamp(F.lit(effective_from_default)),
                ).otherwise(F.col(effective_from)),
            )
            .drop("__olc_existed")
        )

    # Align all columns
    all_columns = list(existing_df.columns)
    for col in incoming_df.columns:
        if col not in all_columns:
            all_columns.append(col)

    def align_columns(df, cols):
        for col in cols:
            if col not in df.columns:
                df = df.withColumn(col, F.lit(None))
        return df.select(*cols)

    unchanged = align_columns(unchanged, all_columns)
    already_closed = align_columns(already_closed, all_columns)
    closed_records = align_columns(closed_records, all_columns)
    retained_current = align_columns(retained_current, all_columns)
    incoming_df = align_columns(incoming_df, all_columns)

    # Union all: unchanged (key not in incoming) + still-current (key in incoming,
    # unchanged) + already closed + newly closed + incoming (changed/new versions)
    result = unchanged.union(retained_current).union(already_closed).union(closed_records).union(incoming_df)

    # Late-arriving keys: their rewritten history (split applied) plus the
    # versions slotted into it.  These keys were excluded from every bucket above.
    if late_result is not None:
        late_rewritten, late_inserted = late_result
        result = result.union(align_columns(late_rewritten, all_columns)).union(
            align_columns(late_inserted, all_columns)
        )

    # ── Surrogate key injection (Spark) ─────────────────────────
    sk_column = scd2_cfg.get("surrogate_key", "_sk")
    sk_strategy = scd2_cfg.get("surrogate_key_strategy", "hash")
    if sk_column:
        pk_concat = F.concat_ws(
            "|",
            *[F.col(c).cast("string") for c in primary_key],
            F.col(effective_from).cast("string"),
        )
        if sk_strategy == "uuid":
            new_sk = F.expr("substring(uuid(), 1, 16)")
        else:
            # Default: hash (deterministic, vectorized)
            new_sk = F.substring(F.sha2(pk_concat, 256), 1, 16)
        # The unknown member keeps its configured key ('-1'): facts point at it, and
        # re-hashing it here hid it from the unknown-member injection below, which then
        # added a second one on every re-run.
        _unknown_cfg = scd2_cfg.get("unknown_member")
        if _unknown_cfg is not None and _unknown_cfg.get("enabled", True) and sk_column in result.columns:
            _unknown_sk = str(_unknown_cfg.get("surrogate_key_value", "-1"))
            new_sk = F.when(F.col(sk_column).cast("string") == F.lit(_unknown_sk), F.col(sk_column)).otherwise(new_sk)
        result = result.withColumn(sk_column, new_sk)

    # ── Version number injection (Spark) ────────────────────────
    version_column = scd2_cfg.get("version_column", "_version")
    if version_column:
        from pyspark.sql.window import Window

        w = Window.partitionBy(*primary_key).orderBy(effective_from)
        # Cast to long: the initial-load path writes this column at the model's
        # declared type, and every integer model type maps to bigint. row_number()
        # is INT, so without this cast a re-run (merge path) collides with the
        # existing bigint column → DELTA_FAILED_TO_MERGE_FIELDS / METADATA_MISMATCH.
        result = result.withColumn(version_column, F.row_number().over(w).cast("long"))

    # ── Unknown member injection (Spark) ─────────────────────────
    # Only when explicitly configured — matches the pandas (DuckDB/Polars) path.
    unknown_cfg = scd2_cfg.get("unknown_member")
    if unknown_cfg is not None and unknown_cfg.get("enabled", True):
        result = _inject_unknown_member_spark(result, primary_key, scd2_cfg, unknown_cfg)

    # ── Enforce SCD2 Column Ordering (Spark / Kimball convention) ──
    # Surrogate key → natural keys / attributes → SCD2 control → internal metadata
    scd2_control_cols = []
    if effective_from in result.columns:
        scd2_control_cols.append(effective_from)
    if effective_to in result.columns:
        scd2_control_cols.append(effective_to)
    if current_flag in result.columns:
        scd2_control_cols.append(current_flag)
    if version_column and version_column in result.columns:
        scd2_control_cols.append(version_column)
    if change_reason_col and change_reason_col in result.columns:
        scd2_control_cols.append(change_reason_col)

    sk_head = [sk_column] if sk_column and sk_column in result.columns else []
    internal_tail = [c for c in result.columns if c.startswith("_lakelogic_")]
    tail_set = set(scd2_control_cols + internal_tail + sk_head)
    body = [c for c in result.columns if c not in tail_set]

    ordered_cols = sk_head + body + scd2_control_cols + internal_tail
    # Deduplicate while preserving order
    seen = set()
    ordered_dedup = []
    for c in ordered_cols:
        if c not in seen:
            seen.add(c)
            ordered_dedup.append(c)
    result = result.select(*ordered_dedup)
    if existing_df is not None:
        result = _spark_align_to_table(result, existing_df.schema.fields, table_or_path)

    writer = result.write.format(output_format)
    if is_table:
        _spark_save_as_table(writer, table_or_path, "overwrite", location)
    else:
        writer.mode("overwrite").save(table_or_path)

    rows_written = result.count()
    logger.info(f"Applied SCD2 with {rows_written} total rows to {table_or_path}")
    return {
        "target": table_or_path,
        "rows_written": rows_written,
        "format": output_format,
    }


def _spark_update_incremental_version(spark, table_name, version):  # pragma: no cover
    """Update the target table's properties with the last processed version."""
    try:
        # Use simple table name if it's a spark table reference
        clean_name = table_name[6:] if table_name.startswith("table:") else table_name
        spark.sql(f"ALTER TABLE {clean_name} SET TBLPROPERTIES ('lakelogic.last_source_version' = '{version}')")
        logger.info(f"Updated {clean_name} property lakelogic.last_source_version to {version}")
    except Exception as e:
        logger.warning(f"Failed to update table property for {clean_name}: {e}")


def _spark_table_ref(spark: Any, target_str: str, output_format: str) -> Optional[str]:  # pragma: no cover
    """The SQL name of an EXISTING Spark table target, or None when there is no table yet."""
    if target_str.startswith("table:"):
        name = target_str[6:]
        return name if spark.catalog.tableExists(name) else None
    if output_format == "delta":
        try:
            from delta.tables import DeltaTable

            return f"delta.`{target_str}`" if DeltaTable.isDeltaTable(spark, target_str) else None
        except Exception:  # noqa: BLE001 - no Delta on this session: nothing to align
            return None
    return None


def _align_existing_spark_table(  # pragma: no cover
    spark: Any, target_str: str, output_format: str, contract: Any
) -> None:
    from lakelogic.core.schema_alignment import align_spark_table

    ref = _spark_table_ref(spark, target_str, output_format)
    if ref is not None:
        align_spark_table(spark, ref, contract, output_format)


def _materialize_spark_dataframe(  # pragma: no cover
    df: Any,
    contract,
    target: Path,
    output_format: str,
    incremental_metadata: Optional[Dict[str, Any]] = None,
    is_reprocess: bool = False,
    replace_partitions: bool = False,
    replace_keys: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Materialize Spark DataFrames to a path (CSV, Parquet, Delta, Iceberg).

    Supports append, overwrite, merge, and scd2 strategies natively without
    collecting to pandas (avoiding driver memory issues at scale).

    Args:
        df: Spark DataFrame to write.
        contract: DataContract with materialization settings.
        target: Target path for output.
        output_format: Format to use for Spark write.

    Returns:
        Metadata about the write.
    """
    if type(df).__module__.startswith("pyspark") and not df.columns:
        # A run that found nothing new hands over a frame with no columns. Writing it to a
        # partitioned table failed ("Partition column not found in schema []").
        logger.info(f"Nothing new to write to {target}")
        return {"target": str(target), "rows_written": 0, "format": output_format}
    mat = contract.materialization
    strategy = (mat.strategy or "append").lower()
    partition_by = list(mat.partition_by or [])
    reprocess_policy = getattr(mat, "reprocess_policy", "overwrite_partition")
    primary_key = list(contract.primary_key or [])
    scd2_cfg = getattr(mat, "scd2", None)
    scd2_cfg = dict(scd2_cfg) if isinstance(scd2_cfg, dict) else {}
    # track_columns may be set at the materialization level (outside scd2:)
    if "track_columns" not in scd2_cfg:
        tc = getattr(mat, "track_columns", None)
        if tc:
            scd2_cfg["track_columns"] = tc
    # Pass unknown_member config into scd2_cfg for SCD2 functions
    unknown_member = getattr(mat, "unknown_member", None)
    if unknown_member and "unknown_member" not in scd2_cfg:
        scd2_cfg["unknown_member"] = dict(unknown_member) if isinstance(unknown_member, dict) else {}
    location = _resolve_external_location(getattr(mat, "location", None))

    spark = df.sparkSession
    target_str = str(target)

    # The table follows the contract: added columns are added, widened types widened in place;
    # a type change that needs a rewrite stops the run and names `lakelogic migrate`.
    if (strategy in ("append", "merge", "scd2") or replace_partitions) and output_format in ("delta", "iceberg"):
        _align_existing_spark_table(spark, target_str, output_format, contract)

    # Handle merge strategy natively
    if strategy == "merge":
        if not primary_key:
            raise ValueError("primary_key is required for merge strategy.")

        scd1_cfg = getattr(mat, "scd1", None)
        scd1_cfg = dict(scd1_cfg) if isinstance(scd1_cfg, dict) else {}
        unknown_member = getattr(mat, "unknown_member", None)
        if unknown_member and "unknown_member" not in scd1_cfg:
            scd1_cfg["unknown_member"] = dict(unknown_member) if isinstance(unknown_member, dict) else {}

        cdc_op_field = getattr(contract.source, "cdc_op_field", None) if getattr(contract, "source", None) else None
        cdc_delete_values = (
            getattr(contract.source, "cdc_delete_values", None) if getattr(contract, "source", None) else None
        )
        cdc_timestamp_field = (
            getattr(contract.source, "cdc_timestamp_field", None) if getattr(contract, "source", None) else None
        )
        soft_delete_col = getattr(mat, "soft_delete_column", None)
        soft_delete_val = getattr(mat, "soft_delete_value", True)
        soft_delete_time_col = getattr(mat, "soft_delete_time_column", None)
        soft_delete_reason_col = getattr(mat, "soft_delete_reason_column", None)

        # ── Truncate a long transform lineage before the merge ───────────────
        # The DataFrame merge references `df` in BOTH the anti-join and the union,
        # duplicating its lineage within a single query plan. For contracts with
        # several transformations that makes Catalyst's plan grow super-linearly
        # and OOM the driver at plan-compile time. Materialising `df` once here
        # collapses it to a cache scan, so each reference downstream is trivial.
        # GATE: only when the contract has transformations — trivial pass-through
        # contracts have a short lineage that never explodes and shouldn't pay for
        # an extra materialisation pass.
        # persist()+count(), NOT localCheckpoint(): a local checkpoint keeps its blocks on the
        # executors and drops the lineage, so when Fabric's dynamic allocation releases an idle
        # executor the merge fails with CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND (RideFlow on Fabric,
        # 2026-11-28: HubSpot and Checkr gold). A cached frame keeps its lineage, so a lost
        # block is recomputed, and the plan still collapses to a cache scan.
        _merge_ckpt = None
        if getattr(contract, "transformations", None):
            try:
                # A frame of its own: on Databricks serverless a released frame cannot be used again,
                # and the rows are still counted below (2027-01-01).
                _merge_ckpt = df.select("*").persist()
                _merge_ckpt.count()
                logger.debug("incoming_df cached before merge (plan collapsed to a cache scan)")
            except Exception as _persist_err:
                # Databricks SERVERLESS raises "[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE is
                # not supported on serverless compute". This is an optimisation against plan
                # explosion, not a requirement, so the merge proceeds without it rather than
                # failing the contract — which is what it used to do, killing every silver/gold
                # merge on serverless.
                logger.debug(f"persist is not available ({_persist_err}); merging without collapsing the plan.")
                _merge_ckpt = None

        result = _spark_merge_dataframe(
            spark,
            df if _merge_ckpt is None else _merge_ckpt,
            target_str,
            primary_key,
            output_format,
            location=location,
            scd1_cfg=scd1_cfg,
            cdc_op_field=cdc_op_field,
            cdc_delete_values=cdc_delete_values,
            cdc_timestamp_field=cdc_timestamp_field,
            soft_delete_col=soft_delete_col,
            soft_delete_val=soft_delete_val,
            soft_delete_time_col=soft_delete_time_col,
            soft_delete_reason_col=soft_delete_reason_col,
            merge_dedup_guard=bool(getattr(mat, "merge_dedup_guard", False)),
            partition_by=partition_by,
            contract=contract,
        )

        # UNPERSIST: release the checkpoint's cached blocks now the merge has
        # committed, so they don't accumulate across contracts in a long
        # multi-contract SparkSession.
        if _merge_ckpt is not None:
            try:
                _merge_ckpt.unpersist()
            except Exception:  # pragma: no cover
                pass

        if target_str.startswith("table:"):
            table_name = target_str[6:]
            _spark_apply_table_metadata(spark, table_name, contract)
            if incremental_metadata and incremental_metadata.get("strategy") == "delta_version":
                tv = incremental_metadata.get("to_version")
                if tv is not None:
                    _spark_update_incremental_version(spark, table_name, tv)
        else:
            _spark_cluster_path_table(spark, target_str, output_format, contract)
        return result

    # Handle SCD2 strategy natively
    if strategy == "scd2":
        if not primary_key:
            raise ValueError("primary_key is required for scd2 strategy.")
        result = _spark_scd2_dataframe(
            spark,
            df,
            target_str,
            primary_key,
            scd2_cfg,
            output_format,
            location=location,
            merge_dedup_guard=bool(getattr(mat, "merge_dedup_guard", False)),
            partition_by=partition_by,
        )
        if target_str.startswith("table:"):
            table_name = target_str[6:]
            _spark_apply_table_metadata(spark, table_name, contract)
            if incremental_metadata and incremental_metadata.get("strategy") == "delta_version":
                tv = incremental_metadata.get("to_version")
                if tv is not None:
                    _spark_update_incremental_version(spark, table_name, tv)
        else:
            _spark_cluster_path_table(spark, target_str, output_format, contract)
        return result

    if replace_keys:
        _need_replace_keys(df.columns, replace_keys, target_str)
        if target_str.startswith("table:"):
            there = spark.catalog.tableExists(target_str[6:])
        else:
            from delta.tables import DeltaTable as _SparkDelta

            there = _SparkDelta.isDeltaTable(spark, target_str)
        if there:
            _replace_keys_spark(spark, df, target_str, replace_keys, output_format, contract)
            if target_str.startswith("table:"):
                _spark_apply_table_metadata(spark, target_str[6:], contract)
                if incremental_metadata and incremental_metadata.get("strategy") == "delta_version":
                    tv = incremental_metadata.get("to_version")
                    if tv is not None:
                        _spark_update_incremental_version(spark, target_str[6:], tv)
            return {"target": target_str, "rows_written": df.count(), "format": output_format}

    # Standard append/overwrite
    writer = df.write.format(output_format)
    # Prunes columns the data lacks, and keeps an existing Delta table's own layout.
    declared = [str(c) for c in partition_by]
    if replace_partitions:
        _need_partition_columns(df.columns, declared, target_str)
    partition_by = _spark_partition_columns(spark, df, target_str, partition_by, output_format)
    if replace_partitions and [str(c) for c in partition_by] != declared:
        raise ValueError(
            f"{target_str} is partitioned by [{', '.join(partition_by) or 'nothing'}], not by "
            f"[{', '.join(declared)}], so replace_partitions would replace the wrong rows. Rebuild the table "
            "(drop it and reprocess) so it takes the contract's partitions. Nothing was written."
        )
    if partition_by:
        writer = writer.partitionBy(*partition_by)

    # Delta schema evolution — driven by contract server.schema_policy
    evolution = None
    if output_format == "delta" and contract:
        server = contract.effective_server() if hasattr(contract, "effective_server") else None
        from lakelogic.core.models import SchemaPolicy as _SP

        _default_evo = _SP().evolution
        evolution = _default_evo
        from lakelogic.core.models import effective_schema_policy

        evolution = getattr(effective_schema_policy(contract, server), "evolution", None) or _default_evo
        if evolution in ("append", "merge", "compatible", "allow"):
            writer = writer.option("mergeSchema", "true")
        elif evolution == "overwrite":
            writer = writer.option("overwriteSchema", "true")

    # Iceberg has no `mergeSchema` writer option: new columns are added to the catalog table
    # explicitly first, as the schema policy allows (a write with an extra column failed with
    # INSERT_COLUMN_ARITY_MISMATCH). `strict` refuses in the words Delta's path uses.
    if output_format == "iceberg" and contract and str(target_str).startswith("table:"):
        _ice_name = str(target_str)[len("table:") :]
        if spark.catalog.tableExists(_ice_name):
            _have = {f.name for f in spark.table(_ice_name).schema}
            _new = [f for f in df.schema if f.name not in _have]
            if _new:
                from lakelogic.core.models import effective_schema_policy

                _evo = (effective_schema_policy(contract).evolution or "allow").lower()
                if _evo == "strict":
                    raise ValueError(
                        "Schema Evolution Blocked (policy=strict): New columns in data not in table: "
                        + ", ".join(f.name for f in _new)
                    )
                _cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in _new)
                spark.sql(f"ALTER TABLE {_ice_name} ADD COLUMNS ({_cols})")
                logger.info(f"Added {len(_new)} column(s) to Iceberg table {_ice_name}: {_cols}")

    mode = "append" if strategy == "append" else "overwrite"
    # A reprocess replaces only the partitions it has rows for; every other one stays.
    window_only = bool(
        is_reprocess
        and partition_by
        and strategy in ("append", "overwrite")
        and reprocess_policy in ("overwrite_partition", "overwrite_partition_safe")
    )
    if window_only:
        mode = "overwrite"
        if output_format == "delta" and evolution == "overwrite":
            # Delta refuses overwriteSchema with a dynamic partition overwrite; new columns are added.
            writer = writer.option("overwriteSchema", "false").option("mergeSchema", "true")

    if target_str.startswith("table:"):
        table_name = target_str[len("table:") :]
        # For append mode on UC with external locations, the table must
        # already exist. On first run, create it with overwrite — only when the CATALOG says the
        # table is not there. Treating "could not read it" (a permission or transient error) as
        # "not there" overwrote a table that held data.
        # Not on Iceberg: an append to a missing Iceberg table creates it (CREATE TABLE AS SELECT,
        # an `append` snapshot). An overwrite there is an `overwrite` snapshot, which an Iceberg
        # streaming reader refuses ("Cannot process overwrite snapshot"): every stream reading
        # a bronze table failed on its first run (Spark + Iceberg, 2026-11-29).
        if mode == "append" and output_format != "iceberg" and not spark.catalog.tableExists(table_name):
            logger.info(f"Initialize `{table_name}` (overwrite mode)")
            mode = "overwrite"
        with _spark_partition_overwrite(spark, window_only):
            if window_only and spark.catalog.tableExists(table_name):
                _spark_replace_table_partitions(
                    spark,
                    df,
                    table_name,
                    output_format,
                    add_columns=evolution not in (None, "strict"),
                )
            else:
                _spark_save_as_table(writer, table_name, mode, location)
        _spark_apply_table_metadata(spark, table_name, contract)
        if incremental_metadata and incremental_metadata.get("strategy") == "delta_version":
            tv = incremental_metadata.get("to_version")
            if tv is not None:
                _spark_update_incremental_version(spark, table_name, tv)
        logger.info(f"Materialized to `{table_name}` ({output_format})")
        return {
            "target": table_name,
            "rows_written": df.count(),
            "format": output_format,
        }

    with _spark_partition_overwrite(spark, window_only) as session_set:
        if not session_set:
            writer = writer.option("partitionOverwriteMode", "dynamic")
        writer.mode(mode).save(target_str)
    _spark_cluster_path_table(spark, target_str, output_format, contract)
    logger.info(f"Materialized Spark dataframe to {target_str} ({output_format})")
    return {"target": target_str, "rows_written": df.count(), "format": output_format}


def _scd1_seeded_arrow(frame: Any, primary_key: List[str], scd1_cfg: Dict[str, Any], contract: Any) -> Any:
    """Incoming rows as Arrow with the SCD1 surrogate key (and, when configured, the unknown
    member) added — ``_merge_frames`` against an empty table, the file path's own recipe."""
    import pyarrow as pa

    pdf = _to_pandas(frame)
    merged = _merge_frames(pdf[:0], pdf, primary_key, scd1_cfg=scd1_cfg)
    unknown_cfg = scd1_cfg.get("unknown_member") or {}
    if unknown_cfg and unknown_cfg.get("enabled", True):
        merged = _inject_unknown_member_pandas(merged, primary_key, scd1_cfg, unknown_cfg)
    table = _typed_arrow_nulls(pa.Table.from_pandas(merged, preserve_index=False), contract)
    return _coerce_declared_temporal(table, contract)


def _ensure_scd1_unknown_member_deltars(
    target: str, primary_key: List[str], scd1_cfg: Dict[str, Any], contract: Any, storage_options: Any
) -> None:
    """Append the SCD1 unknown member to a delta-rs table that lacks it (idempotent by key)."""
    unknown_cfg = scd1_cfg.get("unknown_member") or {}
    if not unknown_cfg or not unknown_cfg.get("enabled", True):
        return
    from deltalake import DeltaTable

    sk = scd1_cfg["surrogate_key"]
    sentinel = str(unknown_cfg.get("surrogate_key_value", "-1"))
    dt = DeltaTable(target, storage_options=storage_options)
    current = dt.to_pandas(columns=[sk]) if sk in dt.schema().to_arrow().names else None
    if current is not None and (current[sk].astype(str) == sentinel).any():
        return
    import pyarrow as pa

    empty = pa.schema(dt.schema().to_arrow()).empty_table().to_pandas()
    with_unknown = _inject_unknown_member_pandas(empty, primary_key, scd1_cfg, unknown_cfg)
    table = _typed_arrow_nulls(pa.Table.from_pandas(with_unknown, preserve_index=False), contract)
    try:
        table = table.cast(pa.schema(dt.schema().to_arrow()))
    except Exception:  # noqa: BLE001 - append as built; schema_mode merges
        pass
    _safe_write_deltalake(target, table, mode="append", schema_mode="merge", storage_options=storage_options)


def _scd1_config(mat) -> Dict[str, Any]:
    """The contract's ``materialization.scd1`` block as a dict, with a top-level
    ``materialization.unknown_member`` folded in when ``scd1`` declares none."""
    cfg = getattr(mat, "scd1", None)
    cfg = dict(cfg) if isinstance(cfg, dict) else {}
    unknown_member = getattr(mat, "unknown_member", None)
    if unknown_member and "unknown_member" not in cfg:
        cfg["unknown_member"] = dict(unknown_member) if isinstance(unknown_member, dict) else {}
    return cfg


def _partition_aware_merge(
    df: Any,
    contract,
    resolved_target: Path,
    resolved_format: str,
    strategy: str,
    partition_by: List[str],
    primary_key: List[str],
    mat,
    scd2_cfg: Dict[str, Any],
) -> Dict[str, Any]:
    _delta_schema_mode = None
    if contract:
        _srv = contract.effective_server() if hasattr(contract, "effective_server") else None
        _evo = None
        from lakelogic.core.models import declared_schema_policy

        _evo = getattr(declared_schema_policy(contract, _srv), "evolution", None)
        # Fallback: check _server_layer_defaults injected by runner from _system.yaml
        if _evo is None and hasattr(contract, "metadata") and contract.metadata:
            _layer_defaults = contract.metadata.get("_server_layer_defaults", {})
            _schema_policy = _layer_defaults.get("schema_policy", {})
            if isinstance(_schema_policy, dict):
                _evo = _schema_policy.get("evolution")
            if _evo is None:
                from lakelogic.core.models import SchemaPolicy as _SP

                _evo = _layer_defaults.get("schema_evolution", _SP().evolution)
        _evo = _evo or "allow"
        if _evo in ("append", "merge", "compatible", "allow"):
            _delta_schema_mode = "merge"
        elif _evo == "overwrite":
            _delta_schema_mode = "overwrite"
    """
    Perform merge or SCD2 within each affected partition independently.

    For **delta** format, writes a single root-level Delta table with Hive-style
    partition columns so that ``pl.read_delta(root)`` and
    ``spark.read.format("delta").load(root)`` work correctly.

    For all other formats, writes per-partition files under Hive-style
    subdirectories (original behaviour).

    Args:
        df: Incoming dataframe.
        contract: DataContract.
        resolved_target: Base target directory.
        resolved_format: Output format (csv, parquet, delta, …).
        strategy: "merge" or "scd2".
        partition_by: List of partition column names.
        primary_key: Primary key columns.
        mat: Materialization config.
        scd2_cfg: SCD2 configuration dict.

    Returns:
        Metadata dict with target, rows_written, format.
    """
    import pandas as pd

    pdf = _to_pandas(df)

    # ── Empty-frame guard ─────────────────────────────────────────────────────
    # On an incremental run where the watermark filter matched 0 new rows the
    # DataFrame has the correct schema but 0 rows.  There is nothing to write;
    # return a zero-rows metadata dict so callers don't raise on missing columns.
    if pdf.empty:
        import logging as _log

        _log.getLogger(__name__).info("materialize: empty DataFrame — no rows to write, skipping materialization.")
        return {
            "target": str(resolved_target),
            "rows_written": 0,
            "format": resolved_format,
        }

    if not primary_key:
        raise ValueError("primary_key is required for merge/scd2 strategy.")

    missing_parts = [c for c in partition_by if c not in pdf.columns]
    if missing_parts:
        logger.warning(
            f"Partition columns not present in data (pruned): {', '.join(missing_parts)}. "
            f"This is expected when _system.yaml defines a superset of partition columns "
            f"shared across multiple contracts."
        )
        partition_by = [c for c in partition_by if c not in missing_parts]
    missing_pk = [c for c in primary_key if c not in pdf.columns]
    if missing_pk:
        raise ValueError(f"Primary key columns missing from data: {', '.join(missing_pk)}")

    # ── Dedup guard over the WHOLE batch, before it is split by partition ──
    # Only the per-partition _merge_frames call applied it, and only once the table existed:
    # a first write took the batch as it came, and a key repeated across two partitions
    # survived either way, so silver_beta_trip kept duplicate keys when a run re-fed its rows.
    if strategy == "merge" and bool(getattr(mat, "merge_dedup_guard", False)):
        _pre = len(pdf)
        pdf = pdf.drop_duplicates(subset=primary_key, keep="last").reset_index(drop=True)
        if len(pdf) != _pre:
            logger.warning(
                f"Merge dedup guard: {_pre} → {len(pdf)} rows (dropped {_pre - len(pdf)} duplicate PKs) "
                f"before the partition-aware merge."
            )

    base_dir = resolved_target
    base_dir.mkdir(parents=True, exist_ok=True)
    total_rows = 0

    cdc_op_field = getattr(contract.source, "cdc_op_field", None) if contract.source else None
    cdc_delete_values = getattr(contract.source, "cdc_delete_values", None) if contract.source else None
    cdc_timestamp_field = getattr(contract.source, "cdc_timestamp_field", None) if contract.source else None
    soft_delete_col = getattr(mat, "soft_delete_column", None)
    soft_delete_val = getattr(mat, "soft_delete_value", True)
    soft_delete_time_col = getattr(mat, "soft_delete_time_column", None)
    soft_delete_reason_col = getattr(mat, "soft_delete_reason_column", None)
    # A merge dimension's surrogate key and unknown member (materialization.scd1). This
    # path once ignored them, so any merge contract whose _system.yaml declared a
    # partition_by — even one pruned to nothing — wrote its surrogate key as null.
    scd1_cfg = _scd1_config(mat) if strategy == "merge" else {}
    scd1_sk = bool(scd1_cfg.get("surrogate_key"))

    # ── Delta format: single root-level Delta table ───────────────────────────
    # write_deltalake writes Hive-style partition dirs under a single _delta_log
    # at the root so pl.read_delta(base_dir) works correctly.
    #
    # Strategy:
    #   First write  → write_deltalake(mode="overwrite")  — creates the table
    #   Subsequent   → DeltaTable.merge() MERGE INTO keyed on primary_key
    #                  No partition_filters needed; stable across all versions.
    if resolved_format == "delta":
        try:
            from deltalake import write_deltalake, DeltaTable
            import pyarrow as pa
        except ImportError:
            raise ImportError(
                "Writing partitioned Delta tables requires deltalake and pyarrow: pip install deltalake pyarrow"
            )

        target_str = str(base_dir)
        # Build storage_options for cloud targets (ADLS, S3, GCS)
        _part_opts = _build_storage_options() if _is_remote_path(target_str) else None
        # Detect existing Delta table — local Path check won't work for cloud
        if _is_remote_path(target_str):
            try:
                DeltaTable(target_str, storage_options=_part_opts)
                table_exists = True
            except Exception:
                table_exists = False
        else:
            table_exists = base_dir.joinpath("_delta_log").exists()

        # Pre-merge all incoming partitions into their final state first,
        # then write in a single pass to minimise Delta log transactions.
        merged_parts: list = []

        for part_values, group in _partition_groups(pdf, partition_by, _date_partition_columns(contract, partition_by)):
            if group.empty:
                continue

            if strategy in ("merge", "scd2") and table_exists:
                existing = pd.DataFrame(columns=group.columns)
                try:
                    dt = DeltaTable(target_str, storage_options=_part_opts)
                    part_filter = [(col, "=", str(val)) for col, val in part_values.items()]
                    try:
                        existing = _delta_to_pandas(dt, filters=part_filter)
                    except Exception:  # noqa: BLE001
                        # A date partition column will not compare to its string form
                        # ("no kernel matching input types (date32[day], string)"), which left
                        # `existing` empty; filter on the typed value instead.
                        existing = _delta_to_pandas(dt, filters=[(col, "=", val) for col, val in part_values.items()])
                    logger.debug(
                        f"Partition-aware {strategy}: read {len(existing)} existing rows for partition {part_values}"
                    )
                except Exception as exc:
                    logger.warning(f"Could not read existing Delta partition for merge/scd2: {exc}")

                if strategy == "merge":
                    merged = _merge_frames(
                        existing,
                        group,
                        primary_key,
                        soft_delete_col=soft_delete_col,
                        soft_delete_val=soft_delete_val,
                        soft_delete_time_col=soft_delete_time_col,
                        soft_delete_reason_col=soft_delete_reason_col,
                        cdc_op_field=cdc_op_field,
                        cdc_delete_values=cdc_delete_values,
                        cdc_timestamp_field=cdc_timestamp_field,
                        scd1_cfg=scd1_cfg,
                        merge_dedup_guard=bool(getattr(mat, "merge_dedup_guard", False)),
                    )
                else:
                    merged = _scd2_frames(existing, group, primary_key, scd2_cfg)
            else:
                if strategy == "scd2":
                    # First write with SCD2 — route through _scd2_frames so
                    # control columns (effective_from, effective_to, is_current,
                    # surrogate key, _version) are populated on initial load.
                    empty_existing = pd.DataFrame(columns=group.columns)
                    merged = _scd2_frames(empty_existing, group, primary_key, scd2_cfg)
                elif scd1_sk:
                    # First write of a merge dimension: the surrogate key is computed
                    # in _merge_frames, as the unpartitioned path does.
                    merged = _merge_frames(
                        pd.DataFrame(columns=group.columns),
                        group,
                        primary_key,
                        soft_delete_col=soft_delete_col,
                        soft_delete_val=soft_delete_val,
                        soft_delete_time_col=soft_delete_time_col,
                        soft_delete_reason_col=soft_delete_reason_col,
                        cdc_op_field=cdc_op_field,
                        cdc_delete_values=cdc_delete_values,
                        cdc_timestamp_field=cdc_timestamp_field,
                        scd1_cfg=scd1_cfg,
                    )
                else:
                    # First write or plain append — seed soft-delete columns
                    # so the schema includes them from table creation.
                    merged = _seed_soft_delete_columns_pandas(
                        group,
                        soft_delete_col,
                        soft_delete_time_col,
                        soft_delete_reason_col,
                        cdc_op_field,
                        cdc_delete_values,
                        soft_delete_val,
                        cdc_timestamp_field,
                    )

            if not merged.empty:
                merged_parts.append(merged)

        if not merged_parts:
            logger.info(f"Partition-aware {strategy} (delta): no rows to write → {base_dir}")
            return {
                "target": str(base_dir),
                "rows_written": 0,
                "format": resolved_format,
            }

        combined = pd.concat(merged_parts, ignore_index=True)

        # ── Unknown member injection (once, after all partitions merged) ──
        if strategy == "scd2" and scd2_cfg:
            unknown_cfg = scd2_cfg.get("unknown_member")
            if unknown_cfg is not None and unknown_cfg.get("enabled", True):
                combined = _inject_unknown_member_pandas(combined, primary_key, scd2_cfg, unknown_cfg)
        if scd1_sk:
            unknown_cfg = scd1_cfg.get("unknown_member") or {}
            if unknown_cfg and unknown_cfg.get("enabled", True):
                combined = _inject_unknown_member_pandas(combined, primary_key, scd1_cfg, unknown_cfg)

        # Spark / Kimball convention: surrogate key → natural keys →
        # dimension attributes → SCD2 control columns → internal metadata.
        if strategy == "scd2" and scd2_cfg:
            _sk = scd2_cfg.get("surrogate_key", "_sk")
            _ef = scd2_cfg.get("effective_from_field", "effective_from")
            _et = scd2_cfg.get("effective_to_field", "effective_to")
            _cf = scd2_cfg.get("current_flag_field", "is_current")
            _vc = scd2_cfg.get("version_column", "_version")
            _cr = scd2_cfg.get("change_reason_column", "_change_reason")

            # SCD2 control columns in canonical order
            scd2_tail = [c for c in [_ef, _et, _cf, _vc, _cr] if c in combined.columns]
            # Internal/lineage columns always last
            internal_tail = [c for c in combined.columns if c.startswith("_lakelogic_")]
            # Surrogate key first
            sk_head = [_sk] if _sk in combined.columns else []

            tail_set = set(scd2_tail + internal_tail + sk_head)
            body = [c for c in combined.columns if c not in tail_set]

            # Final order: SK → natural keys / attributes → SCD2 control → lineage
            ordered = sk_head + body + scd2_tail + internal_tail
            # Deduplicate while preserving order
            seen = set()
            ordered_dedup = []
            for c in ordered:
                if c not in seen:
                    seen.add(c)
                    ordered_dedup.append(c)
            combined = combined[ordered_dedup]

        arrow_table = pa.Table.from_pandas(combined, preserve_index=False)
        arrow_table = _typed_arrow_nulls(arrow_table, contract)  # Delta rejects Arrow Null type
        _existing_schema = None
        if table_exists:
            try:
                # deltalake 1.x hands back an arro3 schema; pa.schema() reads it over the C interface.
                _existing_schema = pa.schema(DeltaTable(target_str, storage_options=_part_opts).schema().to_arrow())
            except Exception:  # noqa: BLE001 - unknown existing types: assume text, change nothing
                _existing_schema = pa.schema([pa.field(c, pa.string()) for c in arrow_table.column_names])
        arrow_table = _coerce_declared_temporal(arrow_table, contract, _existing_schema)
        arrow_table = _decimals_as_stored(arrow_table, _existing_schema, contract)
        total_rows = len(combined)

        if not table_exists:
            # ── First write: create the root Delta table ──────────────────
            _safe_write_deltalake(
                target_str,
                arrow_table,
                partition_by=partition_by,
                mode="overwrite",
                schema_mode=_delta_schema_mode,
                storage_options=_part_opts,
            )
        elif strategy == "scd2":
            # ── SCD2: partition-scoped overwrite ──────────────────────────
            # _scd2_frames returns the FULL desired state per partition
            # (existing + closed records + new versions).  We cannot use
            # Delta MERGE because a single PK can have multiple rows
            # (v1 closed + v2 current) which violates MERGE's unique-key
            # requirement.  Instead, build a partition predicate and
            # overwrite only the affected partitions.
            affected_parts = combined[partition_by].drop_duplicates()
            part_predicates = []
            for _, row in affected_parts.iterrows():
                clause = " AND ".join(f"{col} = '{row[col]}'" for col in partition_by)
                part_predicates.append(f"({clause})")
            partition_predicate = " OR ".join(part_predicates) if part_predicates else None

            _safe_write_deltalake(
                target_str,
                arrow_table,
                mode="overwrite",
                predicate=partition_predicate,
                schema_mode=_delta_schema_mode,
                storage_options=_part_opts,
            )
        elif primary_key:
            # ── Subsequent writes: MERGE INTO via DeltaTable.merge() ─────
            # Stable across all deltalake versions; no partition_filters API.
            pk_predicate = " AND ".join(f"source.{pk} = target.{pk}" for pk in primary_key)
            dt = DeltaTable(target_str, storage_options=_part_opts)
            (
                dt.merge(
                    source=arrow_table,
                    predicate=pk_predicate,
                    source_alias="source",
                    target_alias="target",
                )
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute()
            )
        else:
            # No primary key defined → plain append
            write_deltalake(
                target_str,
                arrow_table,
                partition_by=partition_by,
                mode="append",
                schema_mode=_delta_schema_mode,
                storage_options=_part_opts,
            )

        logger.info(f"Partition-aware {strategy} (delta): materialized {total_rows} rows → {base_dir}")
        _after_deltars_write(str(base_dir), contract)
        return {
            "target": str(base_dir),
            "rows_written": total_rows,
            "format": resolved_format,
        }

    # ── Non-delta formats: per-partition file approach (original behaviour) ───
    for part_values, group in _partition_groups(pdf, partition_by, _date_partition_columns(contract, partition_by)):
        # Resolve the partition directory
        part_dir = base_dir
        for col, val in part_values.items():
            part_dir = part_dir / f"{col}={_safe_partition_value(val)}"

        part_dir.mkdir(parents=True, exist_ok=True)
        part_file = part_dir / f"data.{resolved_format}"

        # Load existing partition data (if any)
        if _holds_data(part_file):
            existing = _read_frame(part_file, resolved_format)
        else:
            existing = pd.DataFrame(columns=group.columns)

        # Perform merge or SCD2 within this partition
        if strategy == "merge":
            merged = _merge_frames(
                existing,
                group,
                primary_key,
                soft_delete_col=soft_delete_col,
                soft_delete_val=soft_delete_val,
                soft_delete_time_col=soft_delete_time_col,
                soft_delete_reason_col=soft_delete_reason_col,
                cdc_op_field=cdc_op_field,
                cdc_delete_values=cdc_delete_values,
                scd1_cfg=scd1_cfg,
                merge_dedup_guard=bool(getattr(mat, "merge_dedup_guard", False)),
            )
            unknown_cfg = scd1_cfg.get("unknown_member") or {}
            if scd1_sk and not partition_by and unknown_cfg and unknown_cfg.get("enabled", True):
                merged = _inject_unknown_member_pandas(merged, primary_key, scd1_cfg, unknown_cfg)
        elif strategy == "scd2":
            merged = _scd2_frames(existing, group, primary_key, scd2_cfg)
            # Inject unknown member once (non-delta partition loop)
            unknown_cfg = scd2_cfg.get("unknown_member") if scd2_cfg else None
            if unknown_cfg is not None and unknown_cfg.get("enabled", True):
                merged = _inject_unknown_member_pandas(merged, primary_key, scd2_cfg, unknown_cfg)
        else:
            merged = group

        _write_frame(merged, part_file, resolved_format)
        total_rows += len(merged)

    logger.info(f"Partition-aware {strategy}: materialized {total_rows} rows across affected partitions → {base_dir}")
    return {
        "target": str(base_dir),
        "rows_written": total_rows,
        "format": resolved_format,
    }


def _secondary_target_as_mapping(sec: Any) -> Dict[str, Any]:
    """Return a secondary target as a plain mapping, whatever shape it arrives in.

    `secondary_targets` used to be raw dicts straight off the YAML. OLC 0.8.0 began
    parsing them into typed `SecondaryTarget` models, and every `sec.get(...)` here
    started raising `AttributeError: 'SecondaryTarget' object has no attribute 'get'`
    — so ANY contract declaring a dual-write failed at materialization, on a release
    of a dependency rather than a change in this package.

    Both shapes stay supported: a contract loaded from a dict is still a dict, and
    the OLC model is dumped by field name (excluding unset keys, so the `.get(key,
    default)` calls below still see their own defaults rather than a stored None).
    """
    if isinstance(sec, Mapping):
        return dict(sec)
    dump = getattr(sec, "model_dump", None)
    if callable(dump):
        return dump(exclude_unset=True)
    to_dict = getattr(sec, "dict", None)  # pydantic v1 fallback
    if callable(to_dict):
        return to_dict(exclude_unset=True)
    return dict(vars(sec))


def _secondary_strategy(sec: dict, strategy: str, primary_key: Optional[list]) -> str:
    """A secondary target's own ``strategy`` wins; else the primary's when dlt can express it
    (append/overwrite/merge with a key); else append, as secondary writes always have."""
    own = sec.get("strategy")
    if own:
        return own
    s = (strategy or "append").lower()
    if s in ("append", "overwrite") or (s == "merge" and primary_key):
        return s
    return "append"


def _run_secondary_targets(
    mat, contract, df, strategy: str, primary_key: list, rows_written: int, result: dict
) -> dict:
    """
    Execute secondary materialization targets (dual-write) after the primary write.

    Reads the ``secondary_targets`` list from the contract's materialization
    block and writes the same data to each target via dlt.

    Each secondary target supports:
      - ``fail_on_error`` (bool, default False): If True, a failed secondary
        write will re-raise the exception, failing the entire contract.
        Recommended for production targets.

    Args:
        mat: Materialization config.
        contract: DataContract instance.
        df: The processed DataFrame (pandas/polars/Arrow).
        strategy: Primary materialization strategy (merge/append/overwrite).
        primary_key: Primary key columns.
        rows_written: Number of rows written to the primary target.
        result: Primary write result dict (mutated in place).

    Returns:
        The enriched result dict with ``secondary_writes`` if any.
    """
    secondary_targets = getattr(mat, "secondary_targets", None)
    if not secondary_targets or not isinstance(secondary_targets, list):
        return result

    # Destinations that work without explicit credentials
    _LOCAL_DESTINATIONS = {"duckdb", "filesystem", "motherduck", "weaviate"}

    result["secondary_writes"] = []
    for i, sec in enumerate(secondary_targets):
        sec = _secondary_target_as_mapping(sec)
        sec_format = sec.get("format", "dlt")
        _raw_table = sec.get("table_name")
        # "auto" or missing → derive from the contract's dataset name
        sec_table = getattr(contract, "dataset", "data") if (not _raw_table or _raw_table == "auto") else _raw_table
        fail_on_error = sec.get("fail_on_error", False)
        try:
            if sec_format == "dlt":
                from lakelogic.core.dlt_sink import write_dlt

                written = write_dlt(
                    df,
                    table_name=sec_table,
                    config=sec,
                    strategy=_secondary_strategy(sec, strategy, primary_key),
                    primary_key=primary_key,
                    require_credentials=bool(fail_on_error),
                )
                logger.info(
                    f"Secondary target [{i}]: {written['target']} ({written['write_disposition']}, "
                    f"{written['rows_written']} rows)"
                )
                result["secondary_writes"].append(written)
            else:
                logger.warning(f"Secondary target [{i}]: unsupported format '{sec_format}' (only 'dlt' is supported)")
        except Exception as e:
            logger.error(f"Secondary target [{i}] ({sec_format}\u2192{sec.get('dlt_destination', '?')}): {e}")
            result["secondary_writes"].append(
                {
                    "target": sec.get("dlt_destination", sec_format),
                    "error": str(e),
                }
            )
            if fail_on_error:
                raise

    return result


def write_to_secondary_targets(
    secondary_targets: list,
    df: Any,
    table_name: str,
    *,
    strategy: str = "append",
    primary_key: Optional[list] = None,
) -> list:
    """Public helper to write a DataFrame to secondary dlt targets.

    Used by run_log and quarantine modules to fan out writes to the
    same secondary databases configured globally via ``materialization._all``.

    Args:
        secondary_targets: List of secondary target dicts from contract config.
        df: DataFrame (pandas/polars/Arrow) to write.
        table_name: Destination table name for the secondary write.
        strategy: Write strategy (append/merge/overwrite).
        primary_key: Primary key columns for merge.

    Returns:
        List of secondary write result dicts.
    """
    if not secondary_targets or not isinstance(secondary_targets, list):
        return []

    _LOCAL_DESTINATIONS = {"duckdb", "filesystem", "motherduck", "weaviate"}
    results = []

    for i, sec in enumerate(secondary_targets):
        sec = _secondary_target_as_mapping(sec)
        sec_format = sec.get("format", "dlt")
        fail_on_error = sec.get("fail_on_error", False)
        try:
            if sec_format == "dlt":
                from lakelogic.core.dlt_sink import write_dlt

                sec_table = sec.get("table_name", table_name)
                written = write_dlt(
                    df,
                    table_name=sec_table,
                    config=sec,
                    strategy=_secondary_strategy(sec, strategy, primary_key),
                    primary_key=primary_key,
                    require_credentials=bool(fail_on_error),
                )
                logger.info(
                    f"Secondary target [{i}]: {written['target']} ({written['write_disposition']}, "
                    f"{written['rows_written']} rows)"
                )
                results.append(written)
            else:
                logger.warning(f"Secondary target [{i}]: unsupported format '{sec_format}'")
        except Exception as e:
            logger.error(f"Secondary target [{i}] ({table_name}\u2192{sec.get('dlt_destination', '?')}): {e}")
            results.append({"target": sec.get("dlt_destination", sec_format), "error": str(e)})
            if fail_on_error:
                raise

    return results


def _declared_types_for_empty_columns(table: Any, contract: Any) -> Any:
    """Columns with no values at all (Arrow ``null`` type) typed as the contract declares them.

    A table keeps the type its first write gave a column. A column that arrived all empty (a
    soft-delete time no row has set yet) used to become TEXT, and the next load failed: on
    Iceberg when the value was set ("Invalid value for dtype 'str'"), on Delta at once, because
    the table no longer matched its contract (SchemaChangeNeedsMigration, 2026-12-26). Columns
    the model does not declare keep the old fallback (``_sanitize_arrow_nulls``), and so does a
    table whose server lands every column as text (``cast_to_string``).
    """
    import pyarrow as pa

    from lakelogic.core import types as _types
    from lakelogic.core.schema_alignment import _lands_as_text

    if contract is None or _lands_as_text(contract):
        return table
    fields = getattr(getattr(contract, "model", None), "fields", None) or []
    declared = {}
    for f in fields:
        name, kind = getattr(f, "name", None), str(getattr(f, "type", "") or "")
        if name and _types.is_known(kind):
            try:
                declared[name] = _types.pyarrow_type(kind)
            except (ValueError, KeyError):
                pass
    for i, field in enumerate(table.schema):
        if pa.types.is_null(field.type) and field.name in declared:
            table = table.set_column(
                i, pa.field(field.name, declared[field.name]), pa.nulls(table.num_rows, declared[field.name])
            )
    return table


def _typed_arrow_nulls(table: Any, contract: Any) -> Any:
    """No Arrow ``null`` column left: declared ones take the contract's type, the rest text."""
    return _sanitize_arrow_nulls(_declared_types_for_empty_columns(table, contract))


def _evolve_iceberg_schema(tbl: Any, data: Any, contract: Any) -> Any:
    """Add columns the data has and the Iceberg table lacks, as the schema policy allows.

    ``strict`` refuses, in the words Delta's writer uses; every other evolution mode adds the new
    columns (nullable) to the table first. Without this an Iceberg target refused any new
    column ("PyArrow table contains more columns").
    """
    have = set(tbl.schema().column_names)
    new = [name for name in data.schema.names if name not in have]
    if not new:
        return tbl
    from lakelogic.core.models import effective_schema_policy

    evolution = (effective_schema_policy(contract).evolution or "allow").lower()
    if evolution == "strict":
        raise ValueError(
            f"Schema Evolution Blocked (policy=strict): New columns in data not in table: {', '.join(new)}"
        )
    with tbl.update_schema() as update:
        update.union_by_name(data.schema)
    return tbl


def _to_iceberg_types(tbl: Any, data: Any) -> Any:
    """``data`` cast to the table's own column types (pandas widens integers on the way)."""
    import pyarrow as pa

    target = tbl.schema().as_arrow()
    columns, fields = [], []
    for field in target:
        if field.name in data.schema.names:
            col = data.column(field.name)
            columns.append(_cast_rounding(col, field.type) if col.type != field.type else col)
        else:
            columns.append(pa.nulls(data.num_rows, field.type))
        fields.append(pa.field(field.name, field.type, nullable=True))
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def _iceberg_catalog(table_identifier: str, contract) -> Tuple[Any, str, str]:
    """The pyiceberg catalog for a ``catalog.namespace.table`` target, with the table's identifier
    and namespace. Connection props from contract metadata, then env (see the writer below)."""
    from pyiceberg.catalog import load_catalog

    metadata = getattr(contract, "metadata", None) or {}
    parts = [p for p in str(table_identifier).split(".") if p]
    if len(parts) < 2:
        raise ValueError(f"Iceberg catalog target must be 'catalog.namespace.table', got '{table_identifier}'")
    catalog_name = parts[0]
    identifier = ".".join(parts[1:])  # namespace.table (pyiceberg identifier)
    namespace = ".".join(parts[1:-1]) or "default"

    props: Dict[str, Any] = {
        "type": (metadata.get("iceberg_catalog_type") or os.getenv("ICEBERG_CATALOG_TYPE") or "glue").lower()
    }  # noqa: E501
    region = metadata.get("iceberg_catalog_region") or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    if region:
        props["glue.region"] = region
        props["s3.region"] = region
    uri = (
        metadata.get("iceberg_catalog_uri")
        or os.getenv("ICEBERG_CATALOG_URI")
        or os.getenv("PYICEBERG_CATALOG__DEFAULT__URI")
    )
    if uri:
        props["uri"] = uri
    warehouse = (
        metadata.get("iceberg_catalog_warehouse")
        or os.getenv("ICEBERG_CATALOG_WAREHOUSE")
        or os.getenv("ICEBERG_WAREHOUSE")
    )
    if warehouse:
        props["warehouse"] = warehouse
    # Anything else a catalog needs (credentials, endpoints, `py-io-impl`), as given.
    extra = metadata.get("iceberg_catalog_properties") or {}
    if isinstance(extra, dict):
        props.update({str(k): v for k, v in extra.items()})

    catalog = load_catalog(catalog_name, **props)
    return catalog, identifier, namespace


def _reprocesses_partitions(mat: Any, is_reprocess: bool) -> bool:
    """Whether this write replaces the partitions its rows are in, as Delta and Spark decide it."""
    return bool(
        is_reprocess
        and list(getattr(mat, "partition_by", None) or [])
        and str(getattr(mat, "strategy", None) or "append").lower() in ("append", "overwrite")
        and getattr(mat, "reprocess_policy", "overwrite_partition")
        in ("overwrite_partition", "overwrite_partition_safe")
    )


def _iceberg_partitions_held(data: Any, partition_by: List[str], empty_too: bool = True) -> Any:
    """A pyiceberg filter for exactly the partitions ``data`` has rows for. ``empty_too``: a missing
    value is a partition of its own; as a key it matches nothing."""
    from pyiceberg.expressions import AlwaysFalse, And, EqualTo, IsNull, Or

    held: Any = AlwaysFalse()
    for row in data.select(partition_by).group_by(partition_by).aggregate([]).to_pylist():
        if not empty_too and any(row[name] is None for name in partition_by):
            continue
        one = None
        for name in partition_by:
            test = IsNull(name) if row[name] is None else EqualTo(name, row[name])
            one = test if one is None else And(one, test)
        held = Or(held, one)
    return held


def _write_iceberg_via_catalog(
    df,
    table_identifier: str,
    contract,
    mat,
    strategy: str = "append",
    replace_partitions: bool = False,
    replace_keys: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Create/update a **catalog-registered** Iceberg table via pyiceberg.

    Lets non-Spark engines (polars/duckdb) write the SAME catalog-registered
    Iceberg tables Spark uses — the open, multi-engine promise of Iceberg — rather
    than falling back to a path-based (Hadoop-catalog) table that no catalog
    (e.g. AWS Glue / Athena) can see.

    ``table_identifier`` is the target with the ``table:`` prefix stripped, e.g.
    ``glue.reference.dim_country`` — the first segment is the catalog name and the
    remainder is ``namespace.table``. Catalog connection props resolve from contract
    metadata (``iceberg_catalog_type|region|uri|warehouse``) then env
    (``ICEBERG_CATALOG_*`` / ``AWS_REGION`` / ``ICEBERG_WAREHOUSE``), defaulting to
    Glue. Write op follows the materialization ``strategy``: overwrite → overwrite,
    merge/scd2 → upsert on the primary key (pyiceberg), else append.
    """
    try:
        from pyiceberg.catalog import load_catalog  # noqa: F401 - only checks the extra is installed
    except ImportError:
        raise ValueError("Catalog-registered Iceberg writes need the iceberg extra: pip install 'lakelogic[iceberg]'")
    if strategy in ("merge", "scd2", "upsert"):
        try:
            import pandas  # noqa: F401 - merge / scd2 run the shared frame logic
        except ImportError:
            raise ValueError(f"An Iceberg {strategy} needs pandas: pip install 'lakelogic[iceberg]'") from None
    import pyarrow as pa

    catalog, identifier, namespace = _iceberg_catalog(table_identifier, contract)

    if hasattr(df, "to_arrow"):  # polars
        arrow = df.to_arrow()
    elif hasattr(df, "to_arrow_table"):  # duckdb relation
        arrow = df.to_arrow_table()
    else:
        arrow = pa.Table.from_pandas(df, preserve_index=False)
    arrow = _typed_arrow_nulls(arrow, contract)

    try:
        catalog.create_namespace_if_not_exists(namespace)
    except AttributeError:  # older pyiceberg
        try:
            catalog.create_namespace(namespace)
        except Exception:
            pass
    except Exception:
        pass

    try:
        tbl = catalog.load_table(identifier)
    except Exception:
        tbl = None

    primary_key = list(getattr(contract, "primary_key", None) or [])
    if strategy in ("merge", "scd2", "upsert") and primary_key:
        # The SAME frame logic as every other target (_merge_frames / _scd2_frames), so CDC
        # deletes, soft deletes, SCD1 keys and SCD2 history mean one thing everywhere. Before
        # 2026-10-14 merge AND scd2 were a pyiceberg upsert: deletes were ignored and SCD2 kept
        # no history at all. The result is committed as one overwrite (a new snapshot).
        import pandas as _pd

        existing = (
            _arrow_to_pandas_exact(tbl.scan().to_arrow())
            if tbl is not None
            else _pd.DataFrame(columns=arrow.schema.names)
        )
        incoming = _arrow_to_pandas_exact(arrow)
        if strategy == "scd2":
            scd2_cfg = dict(getattr(mat, "scd2", None) or {})
            scd2_cfg["merge_dedup_guard"] = bool(getattr(mat, "merge_dedup_guard", False))
            result = _scd2_frames(existing, incoming, primary_key, scd2_cfg)
        else:
            src = getattr(contract, "source", None)
            result = _merge_frames(
                existing,
                incoming,
                primary_key,
                soft_delete_col=getattr(mat, "soft_delete_column", None),
                soft_delete_val=getattr(mat, "soft_delete_value", True),
                soft_delete_time_col=getattr(mat, "soft_delete_time_column", None),
                soft_delete_reason_col=getattr(mat, "soft_delete_reason_column", None),
                cdc_op_field=getattr(src, "cdc_op_field", None) if src else None,
                cdc_delete_values=getattr(src, "cdc_delete_values", None) if src else None,
                cdc_timestamp_field=getattr(src, "cdc_timestamp_field", None) if src else None,
                scd1_cfg=_scd1_config(mat),
                merge_dedup_guard=bool(getattr(mat, "merge_dedup_guard", False)),
            )
        data = _typed_arrow_nulls(pa.Table.from_pandas(result, preserve_index=False), contract)
        write_mode = "overwrite"
    else:
        data = arrow
        write_mode = "overwrite" if strategy == "overwrite" else "append"

    if tbl is None:
        tbl = catalog.create_table(identifier, schema=data.schema)
        tbl.append(data)
        op = f"create+{strategy}"
    else:
        tbl = _evolve_iceberg_schema(tbl, data, contract)
        data = _to_iceberg_types(tbl, data)
        if replace_keys:
            _need_replace_keys(arrow.schema.names, replace_keys, table_identifier)
            if data.num_rows:
                tbl.overwrite(data, overwrite_filter=_iceberg_partitions_held(data, replace_keys, empty_too=False))
        elif replace_partitions:
            partition_by = list(mat.partition_by)
            _need_partition_columns(arrow.schema.names, partition_by, table_identifier)
            if data.num_rows:
                tbl.overwrite(data, overwrite_filter=_iceberg_partitions_held(data, partition_by))
        elif write_mode == "overwrite":
            tbl.overwrite(data)
        else:
            tbl.append(data)
        op = strategy

    logger.info(f"Materialized {arrow.num_rows} rows to Iceberg catalog table {table_identifier} (op={op})")
    return {"target": f"{table_identifier}", "rows_written": arrow.num_rows, "format": "iceberg", "op": op}


def _configure_ducklake_cloud(con, *paths) -> None:
    """Authenticate DuckDB's cloud-storage extensions for any cloud DuckLake path.

    If a DuckLake ``DATA_PATH`` (or metadata path) points at object storage —
    ``s3://`` (AWS), ``gs://`` (GCS), or ``az://`` / ``abfss://`` (Azure ADLS) — the
    Parquet files live there, so DuckDB needs the matching extension + credentials
    before the ``ATTACH``. Credentials come from each provider's **default chain** or
    standard env vars, never hard-coded:

      * S3  — AWS default chain (env / shared profile / SSO / IAM role); ``AWS_REGION``.
      * GCS — HMAC key from ``GCS_KEY_ID`` / ``GCS_SECRET``.
      * Azure — ``AZURE_STORAGE_CONNECTION_STRING``, else the Azure credential chain
        with ``AZURE_STORAGE_ACCOUNT``.

    A no-op for purely local (``./lakehouse``) or MotherDuck (``md:``) paths, so the
    zero-config local experience is untouched.
    """
    schemes = set()
    for p in paths:
        low = str(p or "").lower()
        if low.startswith("s3://"):
            schemes.add("s3")
        elif low.startswith(("gs://", "gcs://")):
            schemes.add("gcs")
        elif low.startswith(("az://", "abfss://", "abfs://", "azure://")):
            schemes.add("azure")
    if not schemes:
        return
    from lakelogic.engines.duckdb_version import load_extension

    if schemes & {"s3", "gcs"}:
        load_extension(con, "httpfs")
    if "s3" in schemes:
        load_extension(con, "aws")  # the credential chain below lives here
    if "azure" in schemes:
        load_extension(con, "azure")
    try:
        if "s3" in schemes:
            region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or ""
            reg = f", REGION '{region}'" if region else ""
            # S3-compatible storage inside a company network (MinIO, Ceph…): the AWS SDK's own variable.
            endpoint = os.getenv("AWS_ENDPOINT_URL_S3") or os.getenv("AWS_ENDPOINT_URL") or ""
            if endpoint:
                scheme, _, host = endpoint.rstrip("/").rpartition("://")
                reg += f", ENDPOINT '{host}', URL_STYLE 'path', USE_SSL {'false' if scheme == 'http' else 'true'}"
            con.execute(f"CREATE OR REPLACE SECRET _ll_s3 (TYPE S3, PROVIDER credential_chain{reg})")
        if "gcs" in schemes:
            key = os.getenv("GCS_KEY_ID") or os.getenv("GOOGLE_HMAC_KEY_ID")
            secret = os.getenv("GCS_SECRET") or os.getenv("GOOGLE_HMAC_SECRET")
            if key and secret:
                con.execute(f"CREATE OR REPLACE SECRET _ll_gcs (TYPE GCS, KEY_ID '{key}', SECRET '{secret}')")
            else:
                logger.warning("DuckLake GCS path but no GCS_KEY_ID/GCS_SECRET set — relying on ambient credentials.")
        if "azure" in schemes:
            conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
            account = os.getenv("AZURE_STORAGE_ACCOUNT") or os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
            if conn_str:
                con.execute(f"CREATE OR REPLACE SECRET _ll_azure (TYPE AZURE, CONNECTION_STRING '{conn_str}')")
            elif account:
                con.execute(
                    f"CREATE OR REPLACE SECRET _ll_azure (TYPE AZURE, PROVIDER credential_chain, "
                    f"ACCOUNT_NAME '{account}')"
                )  # noqa: E501
            else:
                logger.warning("DuckLake Azure path but no AZURE_STORAGE_* set — relying on ambient credentials.")
    except Exception as e:
        logger.warning(
            f"DuckLake cloud credential setup incomplete ({sorted(schemes)}): {e}. "
            f"Falling back to any ambient DuckDB credentials."
        )


def _duck_type(con, column: str, relation: str = "_ll_merged") -> str:
    """DuckDB type of ``column`` in a registered relation."""
    return {r[0]: r[1] for r in con.execute(f"DESCRIBE {relation}").fetchall()}[column]


def _write_ducklake_via_catalog(
    df,
    table_identifier: str,
    contract,
    mat,
    strategy: str = "append",
    replace_partitions: bool = False,
    replace_keys: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Create/update a table in a **DuckLake** catalog (DuckDB's ``ducklake`` extension).

    DuckLake is DuckDB's open lakehouse format — a SQL-database catalog (SQLite/DuckDB/
    Postgres) plus Parquet data, with snapshots/time-travel. This materialises a batch
    into a DuckLake table so contracts land in DuckLake the same way they do in
    Delta/Iceberg — pure local DuckDB, no cloud or JVM.

    ``table_identifier`` is the target with the ``table:`` prefix stripped, e.g.
    ``rideflow_lake.marketplace.bronze_trips`` — first segment is the attached catalog
    name, then ``schema.table``. Catalog metadata + data paths resolve from contract
    metadata (``ducklake_metadata`` / ``ducklake_data_path``) then env
    (``DUCKLAKE_METADATA`` / ``DUCKLAKE_DATA_PATH``). Write op follows ``strategy``:
    overwrite → CREATE OR REPLACE; merge/scd2 → the shared frame logic (history kept for
    scd2), written back in one transaction; else append.
    """
    import duckdb
    import pyarrow as pa

    metadata = getattr(contract, "metadata", None) or {}
    parts = [p for p in str(table_identifier).split(".") if p]
    if len(parts) < 2:
        raise ValueError(f"DuckLake target must be 'catalog.[schema.]table', got '{table_identifier}'")
    catalog = parts[0]
    schema = parts[1] if len(parts) >= 3 else "main"
    table = parts[-1]
    fq = f'"{catalog}"."{schema}"."{table}"'

    meta_path = (
        metadata.get("ducklake_metadata") or os.getenv("DUCKLAKE_METADATA") or "./lakehouse/ducklake_catalog.ducklake"
    )
    data_path = metadata.get("ducklake_data_path") or os.getenv("DUCKLAKE_DATA_PATH") or "./lakehouse/ducklake_data/"

    # Local catalog/data → ensure dirs exist. Remote targets (MotherDuck 'md:',
    # cloud object storage 's3://'/'gs://'/'abfss://') are managed server-side.
    def _is_remote(p: str) -> bool:
        p = str(p)
        return "://" in p or p.startswith("md:")

    if not _is_remote(data_path):
        os.makedirs(data_path, exist_ok=True)
    if not _is_remote(meta_path):
        _meta_dir = os.path.dirname(meta_path)
        if _meta_dir:
            os.makedirs(_meta_dir, exist_ok=True)

    if hasattr(df, "to_arrow"):
        arrow = df.to_arrow()
    elif hasattr(df, "to_arrow_table"):
        arrow = df.to_arrow_table()
    else:
        arrow = pa.Table.from_pandas(df, preserve_index=False)
    arrow = _sanitize_arrow_nulls(arrow)

    # Two DuckLake backends, shared write logic below:
    #  * MotherDuck — metadata 'md:...' (or ducklake_backend=motherduck): create a
    #    NATIVE DuckLake database. ('ATTACH ducklake:md:' is rejected in MotherDuck
    #    "workspace mode".) Requires the motherduck_token env var.
    #  * Local — attach a file-backed DuckLake catalog + local/S3 data path.
    _motherduck = str(meta_path).startswith("md:") or (metadata.get("ducklake_backend") or "").lower() == "motherduck"
    from lakelogic.engines.duckdb_version import load_extension

    con = duckdb.connect("md:") if _motherduck else duckdb.connect()
    try:
        load_extension(con, "ducklake")
        if _motherduck:
            con.execute(f'CREATE DATABASE IF NOT EXISTS "{catalog}" (TYPE DUCKLAKE)')
        else:
            _configure_ducklake_cloud(con, data_path, meta_path)  # s3:// / gs:// / abfss:// data paths
            con.execute(f"ATTACH 'ducklake:{meta_path}' AS \"{catalog}\" (DATA_PATH '{data_path}')")
        con.execute(f'CREATE SCHEMA IF NOT EXISTS "{catalog}"."{schema}"')
        con.register("_ll_incoming", arrow)

        exists = (
            first_row(
                con.execute(
                    "SELECT count(*) FROM duckdb_tables() "
                    "WHERE database_name = ? AND schema_name = ? AND table_name = ?",
                    [catalog, schema, table],
                )
            )[0]
            > 0
        )
        primary_key = list(getattr(contract, "primary_key", None) or [])

        if strategy in ("merge", "scd2", "upsert") and primary_key:
            # The SAME frame logic as Iceberg and the file targets (_merge_frames / _scd2_frames),
            # so CDC deletes, soft deletes and SCD2 history mean one thing everywhere. Before
            # 2026-10-24 both were delete-by-key + insert: scd2 kept no history rows at all.
            existing = (
                _arrow_to_pandas_exact(con.execute(f"SELECT * FROM {fq}").to_arrow_table())
                if exists
                else arrow.to_pandas().iloc[:0]
            )
            incoming = _arrow_to_pandas_exact(arrow)
            if strategy == "scd2":
                scd2_cfg = dict(getattr(mat, "scd2", None) or {})
                scd2_cfg["merge_dedup_guard"] = bool(getattr(mat, "merge_dedup_guard", False))
                result = _scd2_frames(existing, incoming, primary_key, scd2_cfg)
            else:
                src = getattr(contract, "source", None)
                result = _merge_frames(
                    existing,
                    incoming,
                    primary_key,
                    soft_delete_col=getattr(mat, "soft_delete_column", None),
                    soft_delete_val=getattr(mat, "soft_delete_value", True),
                    soft_delete_time_col=getattr(mat, "soft_delete_time_column", None),
                    soft_delete_reason_col=getattr(mat, "soft_delete_reason_column", None),
                    cdc_op_field=getattr(src, "cdc_op_field", None) if src else None,
                    cdc_delete_values=getattr(src, "cdc_delete_values", None) if src else None,
                    cdc_timestamp_field=getattr(src, "cdc_timestamp_field", None) if src else None,
                    scd1_cfg=_scd1_config(mat),
                    merge_dedup_guard=bool(getattr(mat, "merge_dedup_guard", False)),
                )
            merged = _typed_arrow_nulls(pa.Table.from_pandas(result, preserve_index=False), contract)
            con.register("_ll_merged", merged)
            op = "scd2" if strategy == "scd2" else "upsert"
            if not exists:
                con.execute(f"CREATE TABLE {fq} AS SELECT * FROM _ll_merged")
                op = f"create+{op}"
            else:
                # One transaction: one new DuckLake snapshot, and a failure leaves the table as it was.
                con.execute("BEGIN")
                have = {r[0] for r in con.execute(f"DESCRIBE {fq}").fetchall()}
                for name in merged.schema.names:
                    if name not in have:  # e.g. SCD2 columns on a table first written as merge
                        con.execute(f'ALTER TABLE {fq} ADD COLUMN "{name}" {_duck_type(con, name)}')
                con.execute(f"DELETE FROM {fq}")
                con.execute(f"INSERT INTO {fq} BY NAME SELECT * FROM _ll_merged")
                con.execute("COMMIT")
            arrow = merged
        elif not exists:
            con.execute(f"CREATE TABLE {fq} AS SELECT * FROM _ll_incoming")
            op = "create"
        elif replace_partitions or replace_keys:
            partition_by = list(replace_keys or mat.partition_by)
            if replace_keys:
                _need_replace_keys(arrow.schema.names, replace_keys, table_identifier)
            else:
                _need_partition_columns(arrow.schema.names, partition_by, table_identifier)
            equal = "=" if replace_keys else "IS NOT DISTINCT FROM"
            same = " AND ".join(f't."{c}" {equal} s."{c}"' for c in partition_by)
            keys = ", ".join(f'"{c}"' for c in partition_by)
            con.execute("BEGIN")
            have = {r[0] for r in con.execute(f"DESCRIBE {fq}").fetchall()}
            for name in arrow.schema.names:
                if name not in have:
                    con.execute(f'ALTER TABLE {fq} ADD COLUMN "{name}" {_duck_type(con, name, "_ll_incoming")}')
            con.execute(f"DELETE FROM {fq} t USING (SELECT DISTINCT {keys} FROM _ll_incoming) s WHERE {same}")
            con.execute(f"INSERT INTO {fq} BY NAME SELECT * FROM _ll_incoming")
            con.execute("COMMIT")
            op = "replace_keys" if replace_keys else "replace_partitions"
        elif strategy == "overwrite":
            con.execute(f"CREATE OR REPLACE TABLE {fq} AS SELECT * FROM _ll_incoming")
            op = "overwrite"
        else:
            con.execute(f"INSERT INTO {fq} SELECT * FROM _ll_incoming")
            op = "append"
    finally:
        con.close()

    logger.info(f"Materialized {arrow.num_rows} rows to DuckLake table {catalog}.{schema}.{table} (op={op})")
    return {"target": f"{catalog}.{schema}.{table}", "rows_written": arrow.num_rows, "format": "ducklake", "op": op}


def _align_existing_delta_rs_table(path: str, contract: Any, storage_options: Optional[Dict[str, str]]) -> Any:
    try:
        from deltalake import DeltaTable
    except ImportError:  # no Delta support installed: nothing can exist to align
        return None
    is_delta = getattr(DeltaTable, "is_deltatable", None)
    if is_delta is None or not is_delta(path, storage_options=storage_options):
        return None
    from lakelogic.core.schema_alignment import align_delta_rs_table

    return align_delta_rs_table(path, contract, storage_options)


def _materialize_primary(
    df: Any,
    contract,
    target_path: Optional[Path] = None,
    *,
    output_format: Optional[str] = None,
    engine_name: Optional[str] = None,
    storage_options: Optional[Dict[str, str]] = None,
    incremental_metadata: Optional[Dict[str, Any]] = None,
    is_reprocess: bool = False,
) -> Dict[str, Any]:
    """
    Materialize validated data to the configured target.

    Args:
        df: Engine dataframe (polars/pandas/duckdb/spark).
        contract: DataContract with materialization settings.
        target_path: Optional override target path.
        output_format: Optional override output format.
        engine_name: Optional engine name for engine-specific write paths.

    Returns:
        Metadata about the write (target, rows_written, format).
    """
    if contract is None or contract.materialization is None:
        return {}

    replace_partitions = str(contract.materialization.strategy or "").lower() == REPLACE_PARTITIONS
    if replace_partitions:
        contract = _as_partition_replace(contract, output_format or _resolve_target(contract, target_path)[1])
        is_reprocess = True
    replace_keys: List[str] = []
    if str(contract.materialization.strategy or "").lower() == REPLACE_KEYS:
        contract, replace_keys = _as_key_replace(contract, output_format or _resolve_target(contract, target_path)[1])
        is_reprocess = False  # the load names its own rows, a reprocess of a day the same way
    mat = contract.materialization
    resolved_target, resolved_format = _resolve_target(contract, target_path)
    _delta_schema_mode = None
    _follow_contract = False  # a full rebuild with no schema policy takes the contract's columns
    if contract:
        _srv = contract.effective_server() if hasattr(contract, "effective_server") else None
        _evo = None
        from lakelogic.core.models import declared_schema_policy

        _evo = getattr(declared_schema_policy(contract, _srv), "evolution", None)
        # Fallback: check _server_layer_defaults injected by runner from _system.yaml
        if _evo is None and hasattr(contract, "metadata") and contract.metadata:
            _layer_defaults = contract.metadata.get("_server_layer_defaults", {})
            _schema_policy = _layer_defaults.get("schema_policy", {})
            if isinstance(_schema_policy, dict):
                _evo = _schema_policy.get("evolution")
            if _evo is None:
                _evo = _layer_defaults.get("schema_evolution")
        _follow_contract = _evo is None and str(getattr(mat, "strategy", "") or "").lower() == "overwrite"
        if _follow_contract:
            # Every row is replaced, so the table takes the contract's columns. With no policy
            # declared, a column added to the contract stopped the load for good (2026-12-25).
            _evo = "merge" if is_reprocess else "overwrite"
        _evo = _evo or "strict"
        if _evo in ("append", "merge", "compatible", "allow"):
            _delta_schema_mode = "merge"
        elif _evo == "overwrite":
            _delta_schema_mode = "overwrite"

    if output_format:
        resolved_format = output_format

    if (resolved_format or getattr(mat, "format", None) or "").lower() == "database":
        # Native database writer (db_writer): COPY + one upsert statement per batch, in one
        # transaction - the fast path dlt is not (2026-11-18). No file path, like dlt.
        from lakelogic.core.db_writer import write_database
        from lakelogic.core.models import effective_schema_policy

        _evo_db = str(getattr(effective_schema_policy(contract), "evolution", None) or "allow").lower()
        return write_database(
            df,
            mat,
            strategy=mat.strategy,
            primary_key=list(contract.primary_key or []),
            batch_key=(incremental_metadata or {}).get("batch_key") if isinstance(incremental_metadata, dict) else None,
            evolution=_evo_db,
            default_table=getattr(mat, "table_name", None) or getattr(contract, "dataset", None),
        )
    if (resolved_format or getattr(mat, "format", None) or "").lower() == "dlt":
        # A database target has no file path, so this runs before the path check below.
        # The contract's own dlt_* keys say where (dlt_sink: one writer, secrets resolved).
        from lakelogic.core.dlt_sink import write_dlt

        config = {k: v for k, v in mat.model_dump().items() if k.startswith("dlt_") and v is not None}
        return write_dlt(
            df,
            table_name=getattr(mat, "table_name", None) or getattr(contract, "dataset", None) or "data",
            config=config,
            strategy=mat.strategy,
            primary_key=list(contract.primary_key or []),
        )
    if resolved_format:
        resolved_format = resolved_format.lower()

    if resolved_target is None or resolved_format is None:
        logger.warning("Materialization skipped: target path or format could not be resolved.")
        return {}

    # For non-Spark engines, 'table:' targets (Unity Catalog) are not
    # accessible.  Fall back to the materialization 'location' field which
    # contains the actual storage path (e.g. abfss://...).
    resolved_str = str(resolved_target)
    # Non-Spark + Iceberg + a catalog-qualified ('table:') target → write through
    # pyiceberg to the configured catalog (e.g. AWS Glue), so polars/duckdb create
    # and update the SAME catalog-registered Iceberg tables Spark uses, instead of
    # falling back to a path-based (Hadoop-catalog) table no catalog can see.
    if engine_name != "spark" and resolved_format == "iceberg" and resolved_str.startswith("table:"):
        return _write_iceberg_via_catalog(
            df,
            resolved_str[6:],
            contract,
            mat,
            strategy=(mat.strategy or "append").lower(),
            replace_partitions=replace_partitions or _reprocesses_partitions(mat, is_reprocess),
            replace_keys=replace_keys,
        )
    # DuckLake (DuckDB's SQL-catalog lakehouse) — a catalog write, not a file path.
    if resolved_format == "ducklake" and resolved_str.startswith("table:"):
        return _write_ducklake_via_catalog(
            df,
            resolved_str[6:],
            contract,
            mat,
            strategy=(mat.strategy or "append").lower(),
            replace_partitions=replace_partitions or _reprocesses_partitions(mat, is_reprocess),
            replace_keys=replace_keys,
        )
    if resolved_str.startswith("table:") and engine_name != "spark":
        from lakelogic.engines.catalog_resolver import local_table_path

        # A local run (LAKELOGIC_TABLE_ROOT) writes the table as a Delta folder under the root.
        location = getattr(mat, "location", None) or local_table_path(resolved_str)
        if location:
            logger.info(f"Non-Spark engine '{engine_name}': falling back from table target to location: {location}")
            resolved_target = URIPath(str(location))
        else:
            logger.warning(
                f"Non-Spark engine '{engine_name}': table target '{resolved_str}' "
                f"is not supported and no 'location' fallback is configured."
            )
            return {}

    # Before ANY write, on every engine: the table must not already hold data in another format.
    _spark_session = getattr(df, "sparkSession", None) if engine_name == "spark" else None
    _guard_target_format(str(resolved_target), resolved_format, spark=_spark_session)

    # Iceberg is a CATALOG format (2026-10-14): Spark resolves an Iceberg write by table name and
    # pyiceberg commits through a catalog, so a bare path failed on every engine (DuckDB's
    # `COPY ... FORMAT ICEBERG` does not exist; Spark: "table not found"). Say so up front.
    if resolved_format == "iceberg" and not str(resolved_target).startswith("table:"):
        raise IcebergNeedsCatalog(
            f"Iceberg target '{resolved_target}' is a path. Iceberg tables are written through a "
            f"catalog: set the target to `table:<catalog>.<namespace>.<table>` (Unity Catalog, Glue, "
            f"REST or a Hadoop warehouse catalog), or use format: delta for a table written by path."
        )

    if engine_name == "spark" and hasattr(df, "sparkSession") and hasattr(df, "write"):  # pragma: no cover
        return _materialize_spark_dataframe(
            df,
            contract,
            resolved_target,
            resolved_format,
            incremental_metadata=incremental_metadata,
            is_reprocess=is_reprocess,
            replace_partitions=replace_partitions,
            replace_keys=replace_keys,
        )

    strategy = (mat.strategy or "append").lower()
    partition_by = list(mat.partition_by or [])
    reprocess_policy = getattr(mat, "reprocess_policy", "overwrite_partition")

    # The table follows the contract (as on Spark): declared columns added in place; a type
    # change stops the run and names `lakelogic migrate` (delta-rs cannot change a type in place).
    if resolved_format == "delta" and (strategy in ("append", "merge", "scd2") or replace_partitions):
        _plan = _align_existing_delta_rs_table(str(resolved_target), contract, storage_options)
        if _plan is not None and _plan.kept and _delta_schema_mode is None:
            # Columns the contract dropped stay in the table; new rows write null there, which
            # delta-rs only accepts in merge mode ("number of fields does not match").
            _delta_schema_mode = "merge"

    primary_key = list(contract.primary_key or [])
    scd2_cfg = getattr(mat, "scd2", None)
    scd2_cfg = dict(scd2_cfg) if isinstance(scd2_cfg, dict) else {}
    # track_columns may be set at the materialization level (outside scd2:)
    if "track_columns" not in scd2_cfg:
        tc = getattr(mat, "track_columns", None)
        if tc:
            scd2_cfg["track_columns"] = tc

    if partition_by and strategy in ["merge", "scd2"]:
        # Partition-aware merge: merge/scd2 within each affected partition
        return _partition_aware_merge(
            df,
            contract,
            resolved_target,
            resolved_format,
            strategy,
            partition_by,
            primary_key,
            mat,
            scd2_cfg,
        )

    is_dir_target = bool(partition_by) or resolved_target.suffix == ""
    if resolved_target.exists() and resolved_target.is_dir():
        is_dir_target = True

    if is_dir_target:
        resolved_target.mkdir(parents=True, exist_ok=True)
        # Delta tables ARE the directory — never append data.delta to the path.
        # The _delta_log lives directly inside resolved_target.
        if resolved_format == "delta":
            target_file = resolved_target
        else:
            target_file = resolved_target / f"data.{resolved_format}"
    else:
        target_file = resolved_target
        if target_file.suffix == "":
            target_file = target_file.with_suffix(f".{resolved_format}")
        target_file.parent.mkdir(parents=True, exist_ok=True)

    if not _frame_has_columns(df):
        logger.info("Materialization skipped: dataframe has no columns (empty incremental batch).")
        return {
            "target": str(target_file),
            "rows_written": 0,
            "format": resolved_format,
        }

    if not _pandas_available():
        if partition_by:
            raise ValueError("Partitioned materialization requires pandas (or Spark). Install pandas to proceed.")
        if resolved_format == "delta" and strategy == "merge" and primary_key:
            # Delta merge without pandas: use DeltaTable.merge() + pyarrow directly.
            import pyarrow as pa
            from deltalake import DeltaTable, write_deltalake

            target_str = str(target_file)
            if _is_polars_frame(df):
                arrow_data = (df.collect() if hasattr(df, "collect") else df).to_arrow()
            elif hasattr(df, "to_arrow"):
                arrow_data = df.to_arrow()
            else:
                raise ValueError("Delta merge without pandas requires a Polars or Arrow frame.")
            arrow_data = _typed_arrow_nulls(arrow_data, contract)
            _dt_opts = _build_storage_options() if _is_remote_path(target_str) else None
            table_exists = Path(target_file / "_delta_log").exists() if not _is_remote_path(target_str) else False
            _local_engine = "rust" if _is_remote_path(target_str) else "pyarrow"
            if not table_exists:
                _safe_write_deltalake(
                    target_str,
                    arrow_data,
                    mode="overwrite",
                    schema_mode="overwrite",
                    storage_options=_dt_opts,
                    engine=_local_engine,
                )
            else:
                pk_predicate = " AND ".join(f"source.{pk} = target.{pk}" for pk in primary_key)
                dt = DeltaTable(target_str, storage_options=_dt_opts)
                dt.merge(
                    source=arrow_data,
                    predicate=pk_predicate,
                    source_alias="source",
                    target_alias="target",
                ).when_matched_update_all().when_not_matched_insert_all().execute()
            rows_written = len(arrow_data)
        elif strategy not in ["overwrite", "append"]:
            raise ValueError(
                f"Materialization strategy '{strategy}' for format '{resolved_format}' requires pandas "
                "(or Spark). Install pandas to proceed."
            )
        elif strategy == "append" and _holds_data(target_file):
            rows_written = _append_without_pandas(df, target_file, resolved_format)
        else:
            _write_frame(df, target_file, resolved_format)
            rows_written = _row_count(df)
        logger.info(f"Materialized {rows_written if rows_written is not None else '?'} rows to {target_file}")
        return {
            "target": str(target_file),
            "rows_written": rows_written,
            "format": resolved_format,
        }

    # Prefer native Polars writes for csv/parquet to avoid pyarrow dependency.
    if (
        _is_polars_frame(df)
        and resolved_format in ["csv", "parquet"]
        and not partition_by
        and strategy in ["overwrite", "append"]
    ):
        if strategy == "append" and _holds_data(target_file):
            rows_written = _append_without_pandas(df, target_file, resolved_format)
        else:
            _write_frame(df, target_file, resolved_format)
            rows_written = _row_count(df)
            if rows_written is None and hasattr(df, "collect"):
                try:
                    rows_written = int(df.collect().height)
                except Exception as exc:
                    logger.debug(f"Could not determine row count via collect: {exc}")
        logger.info(f"Materialized {rows_written if rows_written is not None else '?'} rows to {target_file}")
        return {
            "target": str(target_file),
            "rows_written": rows_written,
            "format": resolved_format,
        }

    pdf = _to_pandas(df)

    # Empty-frame guard — nothing to write, avoid partition-column validation errors
    if pdf.empty:
        is_delta_init = False
        if resolved_format == "delta":
            try:
                from deltalake import DeltaTable

                target_str = str(target_file)
                _dt_opts = _build_storage_options() if _is_remote_path(target_str) else None
                DeltaTable(target_str, storage_options=_dt_opts)
            except Exception:
                is_delta_init = True

        if is_delta_init:
            logger.info(
                f"materialize: empty DataFrame, but falling through to initialize empty Delta table schema at {target_file}"  # noqa: E501
            )
        else:
            logger.info("materialize: empty DataFrame — target exists or not Delta, skipping write.")
            return {
                "target": str(target_file),
                "rows_written": 0,
                "format": resolved_format,
            }

    if replace_partitions:
        _need_partition_columns(pdf.columns, partition_by, str(target_file))
    declared_partitions = [col for col in partition_by if col in pdf.columns]
    if partition_by:
        missing = [col for col in partition_by if col not in pdf.columns]
        if missing:
            logger.warning(
                f"Partition columns not present in data (pruned): {', '.join(missing)}. "
                f"This is expected when _system.yaml defines a superset of partition columns "
                f"shared across multiple contracts."
            )
            partition_by = [col for col in partition_by if col not in missing]

    if strategy in ["merge", "scd2"]:
        missing_pk = [col for col in primary_key if col not in pdf.columns]
        if missing_pk:
            raise ValueError(f"Primary key columns missing from data: {', '.join(missing_pk)}")
    rows_written = 0

    # ── Delta: use write_deltalake natively (handles partitioning + schema evolution) ──
    # The Hive-style file loop below is for parquet/csv only.
    # Delta tables must be managed at the root path with partition_by passed
    # to write_deltalake, not via directory-per-partition file writes.
    if resolved_format == "delta":
        try:
            from deltalake import write_deltalake  # noqa: F401
            import pyarrow as pa
        except ImportError as exc:
            raise ImportError("Delta materialization requires the deltalake package: pip install deltalake") from exc

        # Resolve Arrow table from any engine frame
        if _is_polars_frame(pdf):
            # pdf may already be a Polars frame if we took the early path
            arrow_data = (pdf.collect() if hasattr(pdf, "collect") else pdf).to_arrow()
        elif hasattr(pdf, "to_arrow"):
            arrow_data = pdf.to_arrow()
        elif hasattr(pdf, "arrow"):
            arrow_data = pdf.arrow()  # DuckDB relations
        else:
            arrow_data = pa.Table.from_pandas(pdf if hasattr(pdf, "columns") else _to_pandas(pdf))

        arrow_data = _typed_arrow_nulls(arrow_data, contract)  # Delta rejects Arrow Null type

        # ── Cast DataFrame schema to match target Delta table precisely ──
        # Polars defaults ints to Int64 and timestamps to strings, but the Delta
        # table (initialized by DDL_ONLY) expects exact types. This pre-write cast
        # aligns the arrow_data schema with the physical Delta schema, covering
        # both contract fields AND injected system lineage columns.
        resolved_target.mkdir(parents=True, exist_ok=True)
        target_str = str(resolved_target)

        # Check if target Delta table already exists
        try:
            from deltalake import DeltaTable as _DT

            _dt_opts = _build_storage_options() if _is_remote_path(target_str) else None
            _existing_dt = _DT(target_str, storage_options=_dt_opts)
            table_exists = True
        except Exception:
            _existing_dt = None
            table_exists = False

        # An existing table keeps the partitioning it was created with — see the helper.
        partition_by = _deltars_partition_columns(_existing_dt, partition_by, target_str)

        # Phase 1: Try to cast against existing Delta table schema (most accurate)
        if _existing_dt is not None:
            try:
                import pyarrow as pa
                import pyarrow.compute as pc

                delta_schema = _get_pyarrow_schema(_existing_dt)
                delta_type_map = {f.name: f.type for f in delta_schema}
                arrow_data = _decimals_as_stored(arrow_data, delta_schema, contract)
                cast_count = 0

                for i, f in enumerate(arrow_data.schema):
                    if f.name not in delta_type_map:
                        continue
                    target_type = delta_type_map[f.name]
                    if f.type == target_type:
                        continue

                    try:
                        col = arrow_data.column(i)
                        # Handle string → timestamp specially
                        if (pa.types.is_string(f.type) or pa.types.is_large_string(f.type)) and pa.types.is_timestamp(
                            target_type
                        ):
                            # Strategy: use pandas to parse ISO timestamps (handles all tz formats)
                            import pandas as pd

                            pd_series = col.to_pandas()
                            pd_ts = pd.to_datetime(pd_series, utc=True)
                            if target_type.tz is None:
                                # Strip timezone for timestamp[us] (no tz)
                                pd_ts = pd_ts.dt.tz_localize(None)
                            col = pa.array(pd_ts, type=target_type)
                            arrow_data = arrow_data.set_column(i, pa.field(f.name, target_type), col)
                            cast_count += 1
                            continue

                        # General cast for numeric / other types
                        casted_col = col.cast(target_type)
                        arrow_data = arrow_data.set_column(i, pa.field(f.name, target_type), casted_col)
                        cast_count += 1
                    except Exception as col_err:
                        logger.warning(f"Could not cast column '{f.name}' from {f.type} to {target_type}: {col_err}")

                if cast_count:
                    logger.info(f"Cast {cast_count} column(s) to match existing Delta table schema")
            except Exception as e:
                logger.warning(f"Could not cast arrow schema to Delta table schema: {e}")
        else:
            # Phase 2: No existing table — cast using contract field types only
            _srv = contract.effective_server() if hasattr(contract, "effective_server") else None
            _cast_to_string = getattr(_srv, "cast_to_string", False) if _srv else False

            if not _cast_to_string:
                try:
                    import pyarrow as pa
                    from lakelogic.core.ddl import _resolve_arrow_type, _get_fields

                    contract_fields = _get_fields(contract)
                    if contract_fields:
                        field_types = {f.name: _resolve_arrow_type(f.type) for f in contract_fields}
                        new_fields = []
                        for f in arrow_data.schema:
                            if f.name in field_types:
                                target_type = field_types[f.name]
                                if isinstance(target_type, pa.DataType) and f.type != target_type:
                                    f = pa.field(f.name, target_type)
                            new_fields.append(f)

                        target_schema = pa.schema(new_fields)
                        if target_schema != arrow_data.schema:
                            diffs_count = sum(1 for a, b in zip(arrow_data.schema, target_schema) if a.type != b.type)
                            msg_lines = [
                                f"Casting {diffs_count} column(s) to match contract types before Delta write (new table):",  # noqa: E501
                                f"{'Column Name':<35} | {'From Type':<15} | {'To Type':<15}",
                                "-" * 71,
                            ]
                            for a, b in zip(arrow_data.schema, target_schema):
                                if a.type != b.type:
                                    msg_lines.append(f"{a.name:<35} | {str(a.type):<15} | {str(b.type):<15}")

                            logger.info("\n" + "\n".join(msg_lines))
                            # Column by column: one value that will not cast must not cost
                            # every other column its declared type (an ISO "now" with a
                            # +00:00 offset used to abandon the whole cast).
                            arrow_data = _coerce_declared_temporal(arrow_data, contract)
                            for i, want in enumerate(target_schema):
                                have = arrow_data.schema.field(i)
                                if have.type == want.type:
                                    continue
                                try:
                                    arrow_data = arrow_data.set_column(
                                        i, want, _cast_rounding(arrow_data.column(i), want.type)
                                    )
                                except Exception as col_err:  # noqa: BLE001
                                    logger.warning(
                                        f"Could not cast column '{want.name}' from {have.type} "
                                        f"to {want.type}: {col_err}"
                                    )
                except Exception as e:
                    logger.warning(f"Could not cast arrow schema to contract types: {e}")

        if replace_keys:
            _need_replace_keys(arrow_data.schema.names, replace_keys, target_str)
            if table_exists:
                if arrow_data.num_rows:
                    _replace_keys_delta_rs(_existing_dt, arrow_data, replace_keys, _delta_schema_mode is not None)
                return {"target": target_str, "rows_written": arrow_data.num_rows, "format": resolved_format}

        # ── Merge / SCD2 strategy for non-partitioned Delta tables ────────
        if strategy in ("merge", "scd2") and primary_key:
            if table_exists:
                from deltalake import DeltaTable

                if strategy == "scd2":
                    # SCD2: apply full frame logic then overwrite
                    scd2_cfg_local = getattr(mat, "scd2", None)
                    scd2_cfg_local = dict(scd2_cfg_local) if isinstance(scd2_cfg_local, dict) else {}
                    # Pass the dedup guard flag into the local cfg
                    scd2_cfg_local["merge_dedup_guard"] = bool(getattr(mat, "merge_dedup_guard", False))
                    dt = DeltaTable(target_str, storage_options=_dt_opts)
                    existing = _delta_to_pandas(dt)
                    logger.info(f"SCD2 merge: existing={len(existing)} rows, incoming={len(_to_pandas(pdf))} rows")
                    merged = _scd2_frames(existing, _to_pandas(pdf), primary_key, scd2_cfg_local)
                    # Inject unknown member once (non-partitioned delta SCD2)
                    _um_cfg = scd2_cfg_local.get("unknown_member")
                    if _um_cfg is not None and _um_cfg.get("enabled", True):
                        merged = _inject_unknown_member_pandas(merged, primary_key, scd2_cfg_local, _um_cfg)
                    logger.info(f"SCD2 merge result: {len(merged)} rows (existing {len(existing)} + changes)")
                    arrow_data = pa.Table.from_pandas(merged, preserve_index=False)
                    arrow_data = _typed_arrow_nulls(arrow_data, contract)
                    # Re-align to the table's own schema. The incoming frame was
                    # cast to the table schema ABOVE, but that was before this
                    # merge: the pandas concat (and the unknown-member row, whose
                    # Python ints are always 64-bit) can widen a column again, and
                    # Delta then rejects the overwrite with "Schema of data does
                    # not match table schema". Caught by OLC-SCD2-001 once the
                    # type registry made `integer` a real INT32 rather than
                    # everything being int64 by accident.
                    try:
                        _existing_schema = pa.schema(dt.schema().to_arrow())
                        arrow_data = _coerce_declared_temporal(arrow_data, contract, _existing_schema)
                        _fields = [
                            _existing_schema.field(name)
                            if name in _existing_schema.names
                            else arrow_data.schema.field(name)
                            for name in arrow_data.schema.names
                        ]
                        arrow_data = arrow_data.cast(pa.schema(_fields))
                    except Exception as exc:  # pragma: no cover - defensive
                        logger.warning(f"Could not re-align SCD2 result to the table schema: {exc}")
                    _safe_write_deltalake(
                        target_str,
                        arrow_data,
                        mode="overwrite",
                        schema_mode=_delta_schema_mode,
                        storage_options=_dt_opts,
                    )
                    rows_written = len(merged)
                else:
                    # Merge: use DeltaTable.merge() for upsert
                    # ── Dedup guard: incoming batch must not contain duplicate PKs ──
                    # Disabled by default. Enable via merge_dedup_guard: true.
                    _dedup_enabled = bool(getattr(mat, "merge_dedup_guard", False))
                    if _dedup_enabled:
                        _incoming_pdf = _arrow_to_pandas_exact(arrow_data)
                        _pre_dedup = len(_incoming_pdf)
                        _incoming_pdf = _incoming_pdf.drop_duplicates(subset=primary_key, keep="last")
                        _post_dedup = len(_incoming_pdf)
                        if _pre_dedup != _post_dedup:
                            logger.warning(
                                f"Merge dedup guard: {_pre_dedup} → {_post_dedup} rows "
                                f"(dropped {_pre_dedup - _post_dedup} duplicate PKs). "
                                f"Consider adding explicit dedup in your contract SQL."
                            )
                            arrow_data = pa.Table.from_pandas(_incoming_pdf, preserve_index=False)
                            arrow_data = _typed_arrow_nulls(arrow_data, contract)
                    pk_predicate = " AND ".join(f"source.{pk} = target.{pk}" for pk in primary_key)
                    dt = DeltaTable(target_str, storage_options=_dt_opts)
                    _src_cfg = getattr(contract, "source", None)
                    _cdc_op = getattr(_src_cfg, "cdc_op_field", None) if _src_cfg else None
                    _cdc_deletes = getattr(_src_cfg, "cdc_delete_values", None) if _src_cfg else None
                    if _cdc_op and _cdc_deletes and _cdc_op in arrow_data.schema.names:
                        # A change feed carries DELETES. The plain upsert below wrote a delete as
                        # an update: the row stayed, unmarked, and nothing said so. The partitioned
                        # and file targets already went through _merge_frames; this one did not.
                        merged = _merge_frames(
                            _delta_to_pandas(dt),
                            _arrow_to_pandas_exact(arrow_data),
                            primary_key,
                            soft_delete_col=getattr(mat, "soft_delete_column", None),
                            soft_delete_val=getattr(mat, "soft_delete_value", True),
                            soft_delete_time_col=getattr(mat, "soft_delete_time_column", None),
                            soft_delete_reason_col=getattr(mat, "soft_delete_reason_column", None),
                            cdc_op_field=_cdc_op,
                            cdc_delete_values=_cdc_deletes,
                            cdc_timestamp_field=getattr(_src_cfg, "cdc_timestamp_field", None),
                            merge_dedup_guard=_dedup_enabled,
                        )
                        arrow_data = _typed_arrow_nulls(pa.Table.from_pandas(merged, preserve_index=False), contract)
                        try:  # keep the table's own types: pandas widens integers on the way through
                            _existing_schema = pa.schema(dt.schema().to_arrow())
                            arrow_data = _coerce_declared_temporal(arrow_data, contract, _existing_schema)
                            arrow_data = arrow_data.cast(
                                pa.schema(
                                    [
                                        _existing_schema.field(name)
                                        if name in _existing_schema.names
                                        and not pa.types.is_null(_existing_schema.field(name).type)
                                        else arrow_data.schema.field(name)
                                        for name in arrow_data.schema.names
                                    ]
                                )
                            )
                        except Exception as exc:  # pragma: no cover - defensive
                            logger.warning(f"Could not re-align the merged change feed to the table schema: {exc}")
                        _safe_write_deltalake(
                            target_str,
                            arrow_data,
                            mode="overwrite",
                            schema_mode="overwrite",  # the soft-delete columns may be new to the table
                            storage_options=_dt_opts,
                        )
                    else:
                        _scd1 = _scd1_config(mat)
                        if _scd1.get("surrogate_key"):
                            # The key is a hash of the primary key, so the incoming rows carry the
                            # same key the table holds; the unknown member is added once, below.
                            arrow_data = _scd1_seeded_arrow(
                                _arrow_to_pandas_exact(arrow_data),
                                primary_key,
                                {**_scd1, "unknown_member": {}},
                                contract,
                            )
                        # A stored key is kept: facts point at it, and a ``uuid`` is new every run.
                        _sk = _scd1.get("surrogate_key")
                        _keep = {"except_cols": [_sk]} if _sk and _sk in [f.name for f in dt.schema().fields] else {}
                        (
                            dt.merge(
                                source=arrow_data,
                                predicate=pk_predicate,
                                source_alias="source",
                                target_alias="target",
                            )
                            .when_matched_update_all(**_keep)
                            .when_not_matched_insert_all()
                            .execute()
                        )
                        if _scd1.get("surrogate_key"):
                            _ensure_scd1_unknown_member_deltars(target_str, primary_key, _scd1, contract, _dt_opts)
                    rows_written = len(arrow_data)
            else:
                # First write — seed the table
                if strategy == "scd2":
                    scd2_cfg_local = getattr(mat, "scd2", None)
                    scd2_cfg_local = dict(scd2_cfg_local) if isinstance(scd2_cfg_local, dict) else {}
                    import pandas as _pd

                    empty_existing = _pd.DataFrame(columns=_to_pandas(pdf).columns)
                    merged = _scd2_frames(empty_existing, _to_pandas(pdf), primary_key, scd2_cfg_local)
                    # Inject unknown member once (initial load delta SCD2)
                    _um_cfg = scd2_cfg_local.get("unknown_member")
                    if _um_cfg is not None and _um_cfg.get("enabled", True):
                        merged = _inject_unknown_member_pandas(merged, primary_key, scd2_cfg_local, _um_cfg)
                    arrow_data = pa.Table.from_pandas(merged, preserve_index=False)
                    arrow_data = _typed_arrow_nulls(arrow_data, contract)
                    arrow_data = _coerce_declared_temporal(arrow_data, contract)
                    rows_written = len(merged)
                elif _scd1_config(mat).get("surrogate_key"):
                    # A type-1 dimension's first write: the surrogate key and unknown member,
                    # as every other merge path writes them. This one wrote neither, so on any
                    # non-Spark runtime each fact's lookup of the dimension read -1 (2026-11-24).
                    arrow_data = _scd1_seeded_arrow(pdf, primary_key, _scd1_config(mat), contract)
                    rows_written = len(arrow_data)
                else:
                    if getattr(mat, "soft_delete_column", None):
                        # The flag exists from the first load, as on Spark and on a partitioned
                        # table: it appeared only with the first delete, so a query on it failed.
                        _src_cfg = getattr(contract, "source", None)
                        _seeded = _seed_soft_delete_columns_pandas(
                            _arrow_to_pandas_exact(arrow_data),
                            mat.soft_delete_column,
                            getattr(mat, "soft_delete_time_column", None),
                            getattr(mat, "soft_delete_reason_column", None),
                            getattr(_src_cfg, "cdc_op_field", None),
                            getattr(_src_cfg, "cdc_delete_values", None),
                            getattr(mat, "soft_delete_value", True),
                            getattr(_src_cfg, "cdc_timestamp_field", None),
                        )
                        _types = arrow_data.schema
                        arrow_data = _typed_arrow_nulls(pa.Table.from_pandas(_seeded, preserve_index=False), contract)
                        arrow_data = _coerce_declared_temporal(arrow_data, contract).cast(
                            pa.schema(
                                [_types.field(f.name) if f.name in _types.names else f for f in arrow_data.schema]
                            )
                        )
                    # The dedup guard applies to the first merge too: the later-run branch
                    # dropped repeated keys, the seeding write kept them.
                    if bool(getattr(mat, "merge_dedup_guard", False)):
                        _first = _arrow_to_pandas_exact(arrow_data)
                        _deduped = _first.drop_duplicates(subset=primary_key, keep="last")
                        if len(_deduped) != len(_first):
                            logger.warning(
                                f"Merge dedup guard: {len(_first)} → {len(_deduped)} rows "
                                f"(dropped {len(_first) - len(_deduped)} duplicate PKs) on the first write."
                            )
                            arrow_data = arrow_data.take(pa.array(_deduped.index.to_numpy()))
                    rows_written = len(arrow_data)
                _safe_write_deltalake(
                    target_str,
                    arrow_data,
                    mode="overwrite",
                    schema_mode=_delta_schema_mode,
                    storage_options=_dt_opts,
                )

            logger.info(
                f"Materialized {rows_written} rows to Delta table: {resolved_target} "
                f"(strategy={strategy}, pk={primary_key})"
            )
            _after_deltars_write(target_str, contract)
            _result = {
                "target": target_str,
                "rows_written": rows_written,
                "format": "delta",
            }
            return _run_secondary_targets(mat, contract, arrow_data, strategy, primary_key, rows_written, _result)

        # ── Append / Overwrite strategy ───────────────────────────────────
        delta_mode = "overwrite" if strategy == "overwrite" else "append"
        delta_partition_by = partition_by if partition_by else None

        # ── Diagnostic: log pre-write row count ──
        _pre_write_count = None
        if table_exists and delta_mode == "append":
            try:
                from deltalake import DeltaTable as _DT_pre

                _dt_pre_opts = _build_storage_options() if _is_remote_path(target_str) else None
                import pyarrow.compute as pc

                _dt_pre = _DT_pre(target_str, storage_options=_dt_pre_opts)
                _actions = _dt_pre.get_add_actions(flatten=True)
                if "num_records" in _actions.column_names:
                    _pre_write_count = pc.sum(_actions["num_records"]).as_py()
                else:
                    _pre_write_count = _dt_pre.to_pyarrow_dataset().scanner().count_rows()
                logger.info(
                    f"Delta pre-write state: {_pre_write_count} rows in {target_str} "
                    f"(appending {len(arrow_data)} new rows)"
                )
            except Exception as _pre_err:
                logger.debug(f"Could not read pre-write row count: {_pre_err}")

        if table_exists and _follow_contract:
            from deltalake import DeltaTable as _DT_now

            _now = _DT_now(
                target_str, storage_options=_build_storage_options() if _is_remote_path(target_str) else None
            )
            if set(arrow_data.schema.names) == {f.name for f in _now.schema().fields}:
                _delta_schema_mode = None  # same columns: rewriting the shape loses the descriptions

        # Build storage_options for cloud targets
        _write_opts = _build_storage_options() if _is_remote_path(target_str) else None
        _write_kwargs = {
            "mode": delta_mode,
            "partition_by": delta_partition_by,
            "schema_mode": _delta_schema_mode,  # schema evolution: new columns auto-added
        }
        if _write_opts:
            _write_kwargs["storage_options"] = _write_opts
        if (
            is_reprocess
            and strategy in ("append", "overwrite")
            and table_exists
            and declared_partitions
            and len(arrow_data)
            and reprocess_policy in ("overwrite_partition", "overwrite_partition_safe")
        ):
            # Replace the partitions this batch holds, as Spark's dynamic overwrite does. An append
            # doubled a reprocessed day; an overwrite deleted every other day.
            delta_mode = _write_kwargs["mode"] = "overwrite"
            # By the contract's columns, not the table's layout: a table created without partitions
            # has none, and the whole table was replaced.
            _write_kwargs["predicate"] = _partitions_held(arrow_data, declared_partitions)
            if _write_kwargs["schema_mode"] == "overwrite":
                _write_kwargs["schema_mode"] = "merge"  # the rows that stay keep their columns

        try:
            _safe_write_deltalake(
                target_str,
                arrow_data,
                **_write_kwargs,
            )
        except Exception as e:
            err_msg = str(e)
            if "DeletionVectors" in err_msg or "reader features required" in err_msg:
                raise RuntimeError(
                    f"\n{'=' * 80}\n"
                    f"ENGINE INCOMPATIBILITY ERROR: DELTA PROTOCOL v3\n"
                    f"{'=' * 80}\n"
                    f"LakeLogic (Polars/Delta-RS) failed to write to the Delta table at:\n"
                    f"  {resolved_target}\n\n"
                    f"REASON:\n"
                    f"This table was likely created by Databricks/Spark, which enables 'DeletionVectors' \n"
                    f"by default. The open-source Python 'deltalake' package does not yet support \n"
                    f"writing to tables with this Databricks-specific feature enabled.\n\n"
                    f"HOW TO FIX:\n"
                    f"  Option 1 (Colab/Local): Add 'bronze' to the RESET_LAYERS list in your pipeline \n"
                    f"           runner block to wipe and recreate a clean OSS-compatible table.\n"
                    f"           Example: RESET_LAYERS = ['bronze']\n"
                    f"  Option 2 (Databricks) : Run this SQL in Databricks to downgrade the table:\n"
                    f"           ALTER TABLE <your-table> SET TBLPROPERTIES ('delta.enableDeletionVectors' = false);\n"
                    f"           REORG TABLE <your-table> APPLY (PURGE);\n"
                    f"{'=' * 80}"
                ) from e
            raise

        rows_written = len(arrow_data)

        # ── Diagnostic: log post-write row count ──
        if delta_mode == "append":
            try:
                from deltalake import DeltaTable as _DT_post

                _dt_post_opts = _build_storage_options() if _is_remote_path(target_str) else None
                _dt_post = _DT_post(target_str, storage_options=_dt_post_opts)
                _post_write_count = len(_dt_post.to_pyarrow_table())

                if _pre_write_count is not None and _post_write_count < _pre_write_count:
                    logger.error(
                        f"⚠️ DATA LOSS DETECTED: table went from {_pre_write_count} to "
                        f"{_post_write_count} rows after mode=append write!"
                    )
            except Exception as _post_err:
                logger.debug(f"Could not read post-write row count: {_post_err}")

        logger.info(
            f"Materialized {rows_written} rows to Delta table: {resolved_target} "
            f"(strategy={strategy}, mode={delta_mode})"
        )
        _after_deltars_write(target_str, contract)
        _result = {
            "target": target_str,
            "rows_written": rows_written,
            "format": "delta",
        }
        return _run_secondary_targets(mat, contract, arrow_data, strategy, primary_key, rows_written, _result)

    if partition_by:
        base_dir = resolved_target
        base_dir.mkdir(parents=True, exist_ok=True)
        timestamp_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

        for part_values, group in _partition_groups(pdf, partition_by, _date_partition_columns(contract, partition_by)):
            part_dir = base_dir
            for col, val in part_values.items():
                part_dir = part_dir / f"{col}={_safe_partition_value(val)}"

            safe_overwrite = reprocess_policy == "overwrite_partition_safe"
            overwrite_partition = (
                is_reprocess and (reprocess_policy == "overwrite_partition" or safe_overwrite)
            ) or strategy == "overwrite"

            if overwrite_partition and not safe_overwrite:
                if part_dir.exists():
                    shutil.rmtree(part_dir)
            part_dir.mkdir(parents=True, exist_ok=True)

            if strategy == "append" and not overwrite_partition:
                file_name = f"data_{timestamp_tag}.{resolved_format}"
            else:
                file_name = f"data.{resolved_format}"

            if safe_overwrite:
                tmp_dir = part_dir.parent / f".{part_dir.name}.tmp_{uuid4().hex}"
                if tmp_dir.exists():
                    shutil.rmtree(tmp_dir)
                tmp_dir.mkdir(parents=True, exist_ok=True)
                out_path = tmp_dir / file_name
                try:
                    _write_frame(group, out_path, resolved_format)
                except Exception:
                    shutil.rmtree(tmp_dir, ignore_errors=True)
                    raise
                if part_dir.exists():
                    shutil.rmtree(part_dir)
                shutil.move(str(tmp_dir), str(part_dir))
            else:
                out_path = part_dir / file_name
                _write_frame(group, out_path, resolved_format)
            rows_written += len(group)

        logger.info(f"Materialized {rows_written} rows to partitioned path: {base_dir}")
        return {
            "target": str(base_dir),
            "rows_written": rows_written,
            "format": resolved_format,
        }

    if strategy == "overwrite":
        _write_frame(pdf, target_file, resolved_format)
        rows_written = len(pdf)
    elif strategy == "append":
        if _holds_data(target_file):
            import pandas as pd

            existing = _read_frame(target_file, resolved_format)
            combined = pd.concat([existing, pdf], ignore_index=True)
            _write_frame(combined, target_file, resolved_format)
            rows_written = len(combined)
        else:
            _write_frame(pdf, target_file, resolved_format)
            rows_written = len(pdf)
    elif strategy == "merge":
        # Extract CDC and Soft Delete settings (needed by both branches below)
        cdc_op_field = getattr(contract.source, "cdc_op_field", None) if contract.source else None
        cdc_delete_values = getattr(contract.source, "cdc_delete_values", None) if contract.source else None
        soft_delete_col = getattr(mat, "soft_delete_column", None)
        soft_delete_val = getattr(mat, "soft_delete_value", True)
        soft_delete_time_col = getattr(mat, "soft_delete_time_column", None)
        soft_delete_reason_col = getattr(mat, "soft_delete_reason_column", None)

        if _holds_data(target_file):
            existing = _read_frame(target_file, resolved_format)

            scd1_cfg = getattr(mat, "scd1", None)
            scd1_cfg = dict(scd1_cfg) if isinstance(scd1_cfg, dict) else {}
            unknown_member = getattr(mat, "unknown_member", None)
            if unknown_member and "unknown_member" not in scd1_cfg:
                scd1_cfg["unknown_member"] = dict(unknown_member) if isinstance(unknown_member, dict) else {}

            merged = _merge_frames(
                existing,
                pdf,
                primary_key,
                soft_delete_col=soft_delete_col,
                soft_delete_val=soft_delete_val,
                soft_delete_time_col=soft_delete_time_col,
                soft_delete_reason_col=soft_delete_reason_col,
                cdc_op_field=cdc_op_field,
                cdc_delete_values=cdc_delete_values,
                scd1_cfg=scd1_cfg,
            )
            # Inject unknown member once
            unknown_cfg = scd1_cfg.get("unknown_member", {})
            # Only when configured - as every other path here and Spark's after-write injection
            # do. It was added to EVERY merge table here, again on each run (no surrogate key to
            # find it by), and the third run failed on the duplicate key.
            if unknown_cfg and unknown_cfg.get("enabled", True):
                merged = _inject_unknown_member_pandas(merged, primary_key, scd1_cfg, unknown_cfg)
        else:
            scd1_cfg = getattr(mat, "scd1", None)
            scd1_cfg = dict(scd1_cfg) if isinstance(scd1_cfg, dict) else {}
            unknown_member = getattr(mat, "unknown_member", None)
            if unknown_member and "unknown_member" not in scd1_cfg:
                scd1_cfg["unknown_member"] = dict(unknown_member) if isinstance(unknown_member, dict) else {}

            # If target doesn't exist, process it against an empty dataframe to inject SK/Unknown Member
            merged = _merge_frames(
                _to_pandas(pdf)[:0],
                pdf,
                primary_key,
                soft_delete_col=soft_delete_col,
                soft_delete_val=soft_delete_val,
                soft_delete_time_col=soft_delete_time_col,
                soft_delete_reason_col=soft_delete_reason_col,
                cdc_op_field=cdc_op_field,
                cdc_delete_values=cdc_delete_values,
                scd1_cfg=scd1_cfg,
            )
            # Inject unknown member once
            unknown_cfg = scd1_cfg.get("unknown_member", {})
            # Only when configured - as every other path here and Spark's after-write injection
            # do. It was added to EVERY merge table here, again on each run (no surrogate key to
            # find it by), and the third run failed on the duplicate key.
            if unknown_cfg and unknown_cfg.get("enabled", True):
                merged = _inject_unknown_member_pandas(merged, primary_key, scd1_cfg, unknown_cfg)
        _write_frame(merged, target_file, resolved_format)
        rows_written = len(merged)
    elif strategy == "scd2":
        if _holds_data(target_file):
            existing = _read_frame(target_file, resolved_format)
            merged = _scd2_frames(existing, pdf, primary_key, scd2_cfg)
        else:
            merged = _scd2_frames(_to_pandas(pdf)[:0], pdf, primary_key, scd2_cfg)
        # Inject unknown member once (non-partitioned file-based SCD2)
        unknown_cfg = scd2_cfg.get("unknown_member") if scd2_cfg else None
        if unknown_cfg is not None and unknown_cfg.get("enabled", True):
            merged = _inject_unknown_member_pandas(merged, primary_key, scd2_cfg, unknown_cfg)
        _write_frame(merged, target_file, resolved_format)
        rows_written = len(merged)
    else:
        raise ValueError(f"Unsupported materialization strategy: {strategy}")

    logger.info(f"Materialized {rows_written} rows to {target_file}")

    result = {
        "target": str(target_file),
        "rows_written": rows_written,
        "format": resolved_format,
    }
    # Use the final data (merged/pdf) for secondary targets
    _sec_df = merged if "merged" in locals() else pdf if "pdf" in locals() else df
    return _run_secondary_targets(mat, contract, _sec_df, strategy, primary_key, rows_written, result)


# ── Delta Compaction ─────────────────────────────────────────────────────────


#: The delete-signal column snapshot reconciliation writes, and its values. The same column
#: Core's CDC support defaults to, so every merge path already knows how to apply it.
SNAPSHOT_OP_COLUMN = "_lakelogic_cdc_op"
SNAPSHOT_DELETE_REASON = "missing_from_snapshot"


class SnapshotReconcileRefused(RuntimeError):
    """A load would delete more of the table than `deletion.max_delete_ratio` allows."""


def _read_current_target(
    df: Any,
    contract: Any,
    target_path: Optional[Path],
    engine_name: Optional[str],
    storage_options: Optional[Dict[str, str]],
) -> Any:
    """What the merge target holds now, as the engine's own frame, or None when it holds nothing.
    Resolved exactly as `_materialize_primary` resolves the target it writes."""
    mat = contract.materialization
    resolved, fmt = _resolve_target(contract, target_path)
    if resolved is None:
        return None
    fmt = (fmt or getattr(mat, "format", None) or "").lower()
    where = str(resolved)
    if engine_name == "spark":  # pragma: no cover - exercised on Databricks
        spark = df.sparkSession
        if where.startswith("table:"):
            name = where[len("table:") :]
            return spark.table(name) if spark.catalog.tableExists(name) else None
        try:
            return spark.read.format(fmt or "delta").load(where)
        except Exception:
            return None
    import polars as pl

    if where.startswith("table:"):
        from lakelogic.engines.catalog_resolver import local_table_path

        location = getattr(mat, "location", None) or local_table_path(where)
        if not location:
            return None
        where, fmt = str(location), "delta"
    target = URIPath(where)
    if not _holds_data(target):
        return None
    if fmt == "delta":
        from lakelogic.core.delta_compat import read_delta

        frame = read_delta(where, storage_options=storage_options or None)
        return frame if isinstance(frame, pl.DataFrame) else pl.from_pandas(frame)
    frame = _read_frame(target, fmt)
    return frame if isinstance(frame, pl.DataFrame) else pl.from_pandas(frame)


def _unknown_member_mask_polars(frame: Any, keys: List[str]) -> Any:
    """The unknown-member placeholder row: stamped `_lakelogic_source = 'Unknown'`, its key
    `Unknown` or `-1`. No source file contains it, so it is never "missing"."""
    import polars as pl

    mask = pl.lit(False)
    if "_lakelogic_source" in frame.columns:
        mask = mask | (pl.col("_lakelogic_source") == "Unknown")
    for k in keys:
        mask = mask | pl.col(k).cast(pl.Utf8).is_in(["Unknown", "-1"])
    return frame.select(mask.alias("m"))["m"].fill_null(False)


def _check_ratio(n: int, total: int, limit: float) -> None:
    if total and n / total > limit:
        raise SnapshotReconcileRefused(
            f"Snapshot reconcile stopped the run: this load would delete {n} of {total} current records "
            f"({n / total:.0%}), more than max_delete_ratio {limit:.0%}. Nothing was deleted. Check the "
            "file is complete; raise max_delete_ratio only if the source really shrank that much."
        )


def _apply_snapshot_reconcile(
    df: Any,
    contract: Any,
    target_path: Optional[Path],
    engine_name: Optional[str],
    storage_options: Optional[Dict[str, str]],
) -> Tuple[Any, Any]:
    """``materialization.deletion: {strategy: snapshot_reconcile}``: the load is the COMPLETE
    current set, so a key the table holds (and has not already deleted) but the load lacks is
    deleted.

    It becomes the delete SIGNAL Core's merge already applies on every engine (soft flag, time
    and reason, or a hard delete when no `soft_delete_column`): each missing record is re-sent as
    its CURRENT target row with `_lakelogic_cdc_op = 'D'`, so its data survives (Spark's MERGE
    updates every column from the incoming row). Incoming rows carry `'U'` and the flag set back
    to false, so a deleted key that comes back is restored.

    Refuses, deleting nothing, when more than `max_delete_ratio` of the current records would go:
    an empty or truncated file must never wipe a table.
    """
    mat = getattr(contract, "materialization", None) if contract is not None else None
    deletion = getattr(mat, "deletion", None) if mat is not None else None
    if deletion is None:
        return df, contract
    if isinstance(deletion, dict):
        from olc.models._nested import DeletionConfig

        deletion = DeletionConfig.model_validate(deletion)
    if str(mat.strategy or "").lower() != "merge":
        raise ValueError("materialization.deletion needs strategy: merge")
    keys = list(contract.primary_key or [])
    if not keys:
        raise ValueError("materialization.deletion: snapshot_reconcile needs primary_key")
    soft_col = getattr(mat, "soft_delete_column", None)
    soft_val = getattr(mat, "soft_delete_value", True)
    reason_col = getattr(mat, "soft_delete_reason_column", None)
    restored = False if soft_val is True else None
    scope = list(deletion.scope or [])

    existing = _read_current_target(df, contract, target_path, engine_name, storage_options)
    if existing is None:
        logger.info("Snapshot reconcile: the target holds nothing yet, so nothing can be missing.")
        return df, contract

    if engine_name == "spark":  # pragma: no cover - exercised on Databricks
        from pyspark.sql import functions as F

        current = existing
        if "_lakelogic_source" in current.columns:
            current = current.filter(F.col("_lakelogic_source").isNull() | (F.col("_lakelogic_source") != "Unknown"))
        for k in keys:
            current = current.filter(~F.col(k).cast("string").isin("Unknown", "-1"))
        if soft_col and soft_col in current.columns:
            current = current.filter(F.col(soft_col).isNull() | (F.col(soft_col) != F.lit(soft_val)))
        if scope:
            current = current.join(df.select(*scope).distinct(), on=scope, how="left_semi")
        total = current.count()
        missing = current.join(df.select(*keys).distinct(), on=keys, how="left_anti")
        n = missing.count()
        _check_ratio(n, total, deletion.max_delete_ratio)
        deletes = missing.withColumn(SNAPSHOT_OP_COLUMN, F.lit("D"))
        if reason_col:
            deletes = deletes.withColumn(reason_col, F.lit(SNAPSHOT_DELETE_REASON))
        incoming = df.withColumn(SNAPSHOT_OP_COLUMN, F.lit("U"))
        if soft_col:
            incoming = incoming.withColumn(soft_col, F.lit(restored).cast("boolean"))
            if soft_col in deletes.columns and soft_val is True:
                deletes = deletes.withColumn(soft_col, F.col(soft_col).cast("boolean"))
        out = incoming.unionByName(deletes, allowMissingColumns=True)
    else:
        import polars as pl

        is_pandas = type(df).__module__.startswith("pandas")
        if isinstance(df, pl.DataFrame):
            incoming = df
        elif is_pandas:
            incoming = pl.from_pandas(df)
        elif hasattr(df, "pl"):
            incoming = df.pl()
        else:
            incoming = pl.DataFrame(df)
        current = existing.filter(~_unknown_member_mask_polars(existing, keys))
        if soft_col and soft_col in current.columns:
            current = current.filter(pl.col(soft_col).is_null() | (pl.col(soft_col) != soft_val))
        if scope:
            current = current.join(incoming.select(scope).unique(), on=scope, how="semi")
        total = current.height
        missing = current.join(incoming.select(keys).unique(), on=keys, how="anti")
        n = missing.height
        _check_ratio(n, total, deletion.max_delete_ratio)
        deletes = missing.with_columns(pl.lit("D").alias(SNAPSHOT_OP_COLUMN))
        if reason_col:
            deletes = deletes.with_columns(pl.lit(SNAPSHOT_DELETE_REASON).alias(reason_col))
        incoming = incoming.with_columns(pl.lit("U").alias(SNAPSHOT_OP_COLUMN))
        if soft_col:
            incoming = incoming.with_columns(pl.lit(restored).cast(pl.Boolean).alias(soft_col))
            # A flag column that has only ever been empty is stored as text; combined with the
            # incoming booleans it would become the TEXT "false", which every reader treats as true.
            if soft_col in deletes.columns and soft_val is True:
                deletes = deletes.with_columns(
                    pl.col(soft_col)
                    .cast(pl.Utf8)
                    .str.to_lowercase()
                    .replace_strict({"true": True, "false": False}, default=None, return_dtype=pl.Boolean)
                    .alias(soft_col)
                )
        out = pl.concat([incoming, deletes], how="diagonal_relaxed")
        if is_pandas:
            out = out.to_pandas()

    how = f"marked as deleted in '{soft_col}'" if soft_col else "removed for good (no soft_delete_column is set)"
    logger.info(f"Snapshot reconcile: {n} of {total} current record(s) missing from this load, {how}.")
    reconciled = contract.model_copy(deep=True)
    if reconciled.source is None:
        # Without one the delete signal had nowhere to go: the log said "deleted" and no row was.
        from lakelogic.core.models import SourceConfig

        reconciled.source = SourceConfig.model_construct()
    reconciled.source.cdc_op_field = SNAPSHOT_OP_COLUMN
    reconciled.source.cdc_delete_values = ["D"]
    return out, reconciled


#: ``replace`` and ``upsert`` are older words some writers still read.
_STRATEGIES = {"append", "overwrite", "replace", "merge", "upsert", "scd2", REPLACE_PARTITIONS, REPLACE_KEYS}


def _known_strategy(contract: Any) -> None:
    """Refuse a strategy this version does not know. Spark took any such word for an overwrite of
    the whole table and the other engines took it for an append, both without saying so."""
    mat = getattr(contract, "materialization", None) if contract is not None else None
    word = str(getattr(mat, "strategy", None) or "append").lower() if mat is not None else "append"
    if word not in _STRATEGIES:
        raise ValueError(
            f"materialization.strategy '{word}' is not known to this version of LakeLogic; "
            "use append, overwrite, merge, scd2, replace_partitions or replace_keys. Nothing was written."
        )


def materialize_dataframe(
    df: Any,
    contract,
    target_path: Optional[Path] = None,
    *,
    output_format: Optional[str] = None,
    engine_name: Optional[str] = None,
    storage_options: Optional[Dict[str, str]] = None,
    incremental_metadata: Optional[Dict[str, Any]] = None,
    is_reprocess: bool = False,
) -> Dict[str, Any]:
    """
    Materialize validated data to the configured target, then to every ``secondary_targets``
    entry.

    Secondary targets used to run only after a Delta write, so a Parquet, CSV, Iceberg or dlt
    primary skipped them without a word. Paths that already ran them (Delta) are left as they
    are; every other path gets them here.

    Args:
        df: Engine dataframe (polars/pandas/duckdb/spark).
        contract: DataContract with materialization settings.
        target_path: Optional override target path.
        output_format: Optional override output format.
        engine_name: Optional engine name for engine-specific write paths.

    Returns:
        Metadata about the write (target, rows_written, format, secondary_writes).
    """
    _known_strategy(contract)
    # A full snapshot that never says what was deleted: compare it with what the table holds.
    if not is_reprocess:
        df, contract = _apply_snapshot_reconcile(df, contract, target_path, engine_name, storage_options)
    result = _materialize_primary(
        df,
        contract,
        target_path,
        output_format=output_format,
        engine_name=engine_name,
        storage_options=storage_options,
        incremental_metadata=incremental_metadata,
        is_reprocess=is_reprocess,
    )
    mat = getattr(contract, "materialization", None) if contract is not None else None
    if not result or mat is None or not getattr(mat, "secondary_targets", None) or "secondary_writes" in result:
        return result
    return _run_secondary_targets(
        mat,
        contract,
        df,
        (mat.strategy or "append").lower(),
        list(contract.primary_key or []),
        result.get("rows_written") or 0,
        result,
    )


def optimize_delta(
    target: str,
    *,
    vacuum: bool = True,
    vacuum_retention_hours: int = 168,
    storage_options: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """
    Compact small files in a Delta table and optionally vacuum old versions.

    Uses the ``deltalake`` Python package (delta-rs) — no Spark required.
    Safe to call from Azure Functions, containers, or any Python process.

    Args:
        target: Delta table path (local or ``abfss://...``).
        vacuum: Whether to run vacuum after compaction.
        vacuum_retention_hours: Minimum age of files to vacuum (default 7 days).
        storage_options: Azure/S3/GCS credentials for cloud storage.

    Returns:
        Metadata dict with compaction results.

    Usage::

        from lakelogic.core.materialization import optimize_delta

        # Manual call
        optimize_delta("abfss://bronze@storage.dfs.core.windows.net/orders")

        # Or from contract config (auto mode)
        # materialization:
        #   compaction:
        #     auto: true
        #     vacuum_retention_hours: 168
    """
    try:
        from deltalake import DeltaTable
    except ImportError:
        raise ImportError("Delta compaction requires the deltalake package: pip install deltalake")

    result: Dict[str, Any] = {"target": target}

    try:
        dt = DeltaTable(target, storage_options=storage_options)

        # ── Compact (bin-pack small files) ──────────────────────────────────
        compact_result = dt.optimize.compact()
        metrics = compact_result if isinstance(compact_result, dict) else {}
        result["compaction"] = {
            "status": "ok",
            "metrics": metrics,
        }
        logger.info(f"Compacted Delta table: {target}")

        # ── Vacuum (remove old file versions) ───────────────────────────────
        if vacuum:
            vacuum_result = dt.vacuum(
                retention_hours=vacuum_retention_hours,
                enforce_retention_duration=True,
                dry_run=False,
            )
            result["vacuum"] = {
                "status": "ok",
                "retention_hours": vacuum_retention_hours,
                "files_removed": len(vacuum_result) if isinstance(vacuum_result, list) else 0,
            }
            logger.info(f"Vacuumed Delta table: {target} (retention={vacuum_retention_hours}h)")

    except Exception as exc:
        logger.warning(f"Delta compaction failed for {target}: {exc}")
        result["error"] = str(exc)

    return result


def _after_deltars_write(target: str, contract) -> None:
    """Every delta-rs write ends here: the contract's descriptions, then any auto-compaction."""
    if contract is not None:
        from lakelogic.core.table_descriptions import apply_deltars_descriptions

        opts = _build_storage_options() if _is_remote_path(target) else None
        apply_deltars_descriptions(target, contract, storage_options=opts)
    _maybe_compact_delta(target, contract)


def _maybe_compact_delta(target: str, contract) -> Optional[Dict[str, Any]]:
    """
    Run compaction if the contract has ``compaction.auto: true``.

    Called automatically after Delta materialization writes.
    """
    mat = getattr(contract, "materialization", None)
    compaction_cfg = getattr(mat, "compaction", None) if mat else None
    if not compaction_cfg or not compaction_cfg.get("auto"):
        return None

    vacuum = compaction_cfg.get("vacuum", True)
    retention = compaction_cfg.get("vacuum_retention_hours", 168)

    return optimize_delta(
        target,
        vacuum=vacuum,
        vacuum_retention_hours=retention,
    )


# ── Re-exports for backwards compatibility ──────────────────────────────────
# Quarantine and run-log persistence have been extracted to focused modules.
# The functions below are re-exported so existing imports continue to work.

from lakelogic.core.quarantine import materialize_quarantine  # noqa: F401, E402
from lakelogic.core.run_log import write_run_log, get_last_run_watermark  # noqa: F401, E402
