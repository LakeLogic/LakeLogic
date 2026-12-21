"""
DDL generation for LakeLogic.

Generates CREATE TABLE, ALTER TABLE, and DROP TABLE statements from
DataContract schema definitions, targeting multiple backends.

Supports: Spark/Databricks, DuckDB, SQLite, Snowflake, BigQuery, PostgreSQL.

Usage (Python API):
    from lakelogic.core.ddl import generate_ddl, create_table

    ddl = generate_ddl(contract, backend="spark")
    create_table(contract, backend="duckdb", db_path="warehouse.duckdb")

Usage (CLI):
    lakelogic init-tables ./contracts/ --backend spark --dry-run
    lakelogic init-tables ./contracts/orders.yaml --backend duckdb
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import types as _types

from loguru import logger

from lakelogic.core.models import DataContract, FieldDefinition, Materialization


# ── Type Mappings ────────────────────────────────────────────────────────────
# Contract types → backend-specific SQL types.
# Contract types are intentionally simple (string, int, float, boolean, etc.)
# and mapped to the most appropriate backend type.

# Derived from lakelogic.core.types — the single registry of what a contract type
# means. It used to be a literal here, which is how it came to disagree with the
# engines' own cast maps about the width of `float` and `integer`. Kept under the
# same name so existing callers are unaffected.
_TYPE_MAP: Dict[str, Dict[str, str]] = _types.as_ddl_map()

# Backends that support PARTITIONED BY / PARTITION BY
_PARTITION_BACKENDS = {"spark", "databricks", "bigquery"}

# Backends that support CLUSTER BY
_CLUSTER_BACKENDS = {"spark", "databricks", "bigquery", "snowflake"}

# Table formats per backend
_DEFAULT_FORMATS = {
    "spark": "DELTA",
    "databricks": "DELTA",
}

# ── Safe Type Widening ───────────────────────────────────────────────────────
# Defines lossless type promotions that can be auto-applied without data loss.
# Keys are normalised base types; values are sets of safe target types.

_SAFE_WIDENINGS: Dict[str, set] = {
    "tinyint": {"smallint", "int", "integer", "bigint", "long", "float", "double"},
    "smallint": {"int", "integer", "bigint", "long", "float", "double"},
    "int": {"bigint", "long", "double"},
    "integer": {"bigint", "long", "double"},
    "bigint": {"double"},
    "long": {"double"},
    "float": {"double"},
    "boolean": {"int", "integer", "bigint", "long", "string", "varchar", "text"},
    "bool": {"int", "integer", "bigint", "long", "string", "varchar", "text"},
    "date": {"timestamp", "timestamp_ntz", "timestamp_tz"},
    "varchar": {"text", "string"},
    "char": {"varchar", "text", "string"},
}


def _normalize_base_type(sql_type: str) -> str:
    """
    Extract the base type name from a potentially parameterised SQL type
    and map it to a canonical synonym for comparison.

    Examples:
        VARCHAR(255) → varchar
        STRING → varchar
        DECIMAL(10,2) → decimal
        INT → integer
    """
    import re

    m = re.match(r"^(\w+)", sql_type.strip())
    base = m.group(1).lower() if m else sql_type.strip().lower()

    _synonyms = {
        "string": "varchar",
        "text": "varchar",
        "int": "integer",
        "int4": "integer",
        "int8": "bigint",
        "long": "bigint",
        "float4": "float",
        "float8": "double",
        "bool": "boolean",
    }
    return _synonyms.get(base, base)


def _extract_varchar_length(sql_type: str) -> Optional[int]:
    """Extract length from VARCHAR(N) / CHAR(N). Returns None if unbounded."""
    import re

    m = re.match(r"^(?:var)?char\s*\((\d+)\)", sql_type.strip(), re.IGNORECASE)
    return int(m.group(1)) if m else None


def _extract_decimal_params(sql_type: str) -> Optional[tuple]:
    """``(precision, scale)`` from DECIMAL(p,s) / NUMERIC(p) (scale 0). None if unstated."""
    import re

    m = re.match(r"^(?:decimal|numeric)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)", sql_type.strip(), re.IGNORECASE)
    if not m:
        return None
    return int(m.group(1)), int(m.group(2) or 0)


def is_safe_widening(from_type: str, to_type: str) -> bool:
    """
    Check whether a type change is a safe (lossless) widening.

    Handles both base type promotions (int → bigint) and
    parameterised widenings (varchar(50) → varchar(255)).

    Args:
        from_type: Current SQL type (e.g. 'INT', 'VARCHAR(50)').
        to_type: Desired SQL type (e.g. 'BIGINT', 'VARCHAR(255)').

    Returns:
        True if the change is lossless.
    """
    from_base = _normalize_base_type(from_type)
    to_base = _normalize_base_type(to_type)

    # Same base type — check parameterised widening (varchar(50) → varchar(255))
    if from_base == to_base:
        if from_base in ("varchar", "char"):
            from_len = _extract_varchar_length(from_type)
            to_len = _extract_varchar_length(to_type)
            # Unbounded → unbounded is a no-op; bounded → unbounded is safe
            if from_len is None and to_len is None:
                return True  # no-op
            if from_len is None and to_len is not None:
                return False  # restricting an unbounded string is a narrowing!
            if to_len is None:
                return True  # removing length constraint is safe
            return to_len >= from_len
        if from_base in ("decimal", "numeric"):
            # DECIMAL(12,2) → DECIMAL(10,2) loses digits. Safe only when neither the scale nor
            # the integer digits shrink; an unstated precision is not comparable, so not safe.
            old, new = _extract_decimal_params(from_type), _extract_decimal_params(to_type)
            if old == new:
                return True
            if old is None or new is None:
                return False
            return new[1] >= old[1] and (new[0] - new[1]) >= (old[0] - old[1])
        # Same base, same type — no change needed
        return True

    # Check the widening map
    allowed = _SAFE_WIDENINGS.get(from_base, set())
    return to_base in allowed


def _resolve_type(contract_type: str, backend: str) -> str:
    """
    Resolve a contract field type to a backend-specific SQL type.

    Handles parameterised types like decimal(10,2) and varchar(255).

    Args:
        contract_type: Type from the contract FieldDefinition.
        backend: Target backend name.

    Returns:
        SQL type string for the backend.
    """
    raw = contract_type.strip()
    lower = raw.lower()

    # Handle parameterised types: decimal(10,2), numeric(p,s), varchar(n)
    import re

    param_match = re.match(r"^(\w+)\((.+)\)$", lower)
    if param_match:
        base_type = param_match.group(1)
        params = param_match.group(2)

        if base_type in ("decimal", "numeric"):
            backend_base = {
                "spark": "DECIMAL",
                "databricks": "DECIMAL",
                "duckdb": "DECIMAL",
                "sqlite": "REAL",
                "snowflake": "NUMBER",
                "bigquery": "NUMERIC",
                "postgresql": "NUMERIC",
            }.get(backend, "DECIMAL")
            if backend == "sqlite":
                return backend_base  # SQLite ignores precision
            return f"{backend_base}({params})"

        if base_type in ("varchar", "char"):
            backend_base = {
                "spark": "STRING",
                "databricks": "STRING",
                "duckdb": "VARCHAR",
                "sqlite": "TEXT",
                "snowflake": "VARCHAR",
                "bigquery": "STRING",
                "postgresql": "VARCHAR",
            }.get(backend, "VARCHAR")
            if backend in ("spark", "databricks", "sqlite", "bigquery", "polars", "pandas", "python"):
                return backend_base  # These ignore length constraints
            return f"{backend_base}({params})"

        # Pass through unknown parameterised types
        return raw.upper()

    # Exact match in type map
    mapping = _TYPE_MAP.get(lower)
    if mapping:
        return mapping.get(backend, raw.upper())

    # Unknown type — pass through as-is (user may have used a native type)
    logger.debug(f"Unknown contract type '{contract_type}' for backend '{backend}', passing through as-is.")
    return raw.upper()


def _resolve_table_name(contract: DataContract) -> Optional[str]:
    """
    Extract the target table name from the contract.

    Resolution order:
      1. materialization.target_path (table:...)
      2. server.path (table:...)
      3. info.table_name (explicit table name from contract)
      4. dataset (contract dataset identifier)
      5. info.title (sanitised fallback)

    Args:
        contract: DataContract instance.

    Returns:
        Table name string or None.
    """
    mat = contract.materialization
    if mat and mat.target_path:
        target = str(mat.target_path)
        if target.startswith("table:"):
            return target[6:]

    if contract.server and contract.server.path:
        target = str(contract.server.path)
        if target.startswith("table:"):
            return target[6:]

    # info.table_name — explicit table name (may have been template-resolved)
    if contract.info and getattr(contract.info, "table_name", None):
        return contract.info.table_name

    # Fallback: use dataset name
    if contract.dataset:
        return contract.dataset

    # Last resort: sanitize title for table name
    if contract.info and contract.info.title:
        import re

        return re.sub(r"[^a-zA-Z0-9_]", "_", contract.info.title).lower()

    return None


def _get_fields(contract: DataContract) -> List[FieldDefinition]:
    """Extract field definitions from the contract model."""
    if contract.model and contract.model.fields:
        return contract.model.fields
    return []


# ── Public API ───────────────────────────────────────────────────────────────


def _present_layout_columns(columns: List[str], available: set, *, kind: str, table: str) -> List[str]:
    """The partition / cluster columns this table actually has, in declared order.

    Registry defaults are deliberately a SUPERSET: ``_system.yaml`` / ``_domain.yaml`` can set
    ``materialization.<layer>.partition_by: [country_code, event_date]`` for every table in the
    layer, and a table that has only ``country_code`` — or neither — must still work. The writers
    already honour that (``materialization.py`` prunes with a warning, and so does
    ``_init_delta_table_from_contract``); this DDL generator did not, and emitted
    ``PARTITIONED BY (country_code, event_date)`` for a table without those columns — DDL naming a
    column the CREATE TABLE does not declare.

    Pruning is against every column the DDL declares — model fields, lineage system columns and
    soft-delete columns — so a partition on a runtime column (``_lakelogic_processed_at``) is kept.
    """
    kept = [c for c in columns if c in available]
    missing = [c for c in columns if c not in available]
    if missing:
        logger.warning(
            f"{kind} columns not present in data (pruned) for {table}: {', '.join(missing)}. "
            f"This is expected when _system.yaml defines a superset of {kind.lower()} columns "
            f"shared across multiple contracts."
        )
    return kept


#: BigQuery limits clustering to four columns.
_BIGQUERY_MAX_CLUSTER_COLUMNS = 4

#: Logical types BigQuery can partition on directly (DATE) or by day (TIMESTAMP / DATETIME).
_BQ_DATE_TYPES = {"date"}
_BQ_TIMESTAMP_TYPES = {"timestamp", "timestamp_ntz", "timestamp_ltz", "timestamp_tz", "datetime"}


def _logical_type(value: Optional[str]) -> str:
    """Base logical type, lowercased, without precision: ``TIMESTAMP(6)`` -> ``timestamp``."""
    return str(value or "string").split("(")[0].strip().lower()


def _bigquery_layout(
    partition_by: List[str], cluster_by: List[str], types: Dict[str, str], *, table: str
) -> Tuple[Optional[str], List[str]]:
    """``(partition expression, cluster columns)`` for a BigQuery CREATE TABLE.

    BigQuery partitions on exactly ONE column, and only a DATE, a TIMESTAMP / DATETIME truncated
    to a day, or an INTEGER range with explicit bounds. It was given
    ``PARTITION BY <each declared column>`` verbatim, so ``partition_by: [country_code]`` — the
    natural key for a country-partitioned mesh — produced DDL BigQuery rejects, with no warning.

    * the first DATE column         -> ``PARTITION BY col``
    * else the first TIMESTAMP-like -> ``PARTITION BY DATE(col)``
    * every other partition column  -> moved to CLUSTER BY, with a warning. BigQuery clustering
      prunes on any type and costs nothing to maintain, so it is the faithful equivalent.
      (INTEGER is moved too: RANGE_BUCKET needs bounds the contract does not state.)
    * clustering is capped at BigQuery's four columns; anything past that is dropped, loudly.
    """
    partition_expr: Optional[str] = None
    moved: List[str] = []
    for col in partition_by:
        kind = _logical_type(types.get(col))
        if partition_expr is None and kind in _BQ_DATE_TYPES:
            partition_expr = col
        elif partition_expr is None and kind in _BQ_TIMESTAMP_TYPES:
            partition_expr = f"DATE({col})"
        else:
            moved.append(col)
    if moved:
        why = (
            "BigQuery partitions on one DATE / TIMESTAMP (or bounded INTEGER range) column"
            if partition_expr
            else "BigQuery can only partition on a DATE / TIMESTAMP (or bounded INTEGER range) column"
        )
        logger.warning(
            f"{why}; partition_by [{', '.join(moved)}] on {table} is clustered instead "
            f"(CLUSTER BY prunes on any type and has no maintenance cost in BigQuery)."
        )
    clustered = list(dict.fromkeys(list(cluster_by) + moved))
    if len(clustered) > _BIGQUERY_MAX_CLUSTER_COLUMNS:
        dropped = clustered[_BIGQUERY_MAX_CLUSTER_COLUMNS:]
        clustered = clustered[:_BIGQUERY_MAX_CLUSTER_COLUMNS]
        logger.warning(
            f"BigQuery clusters on at most {_BIGQUERY_MAX_CLUSTER_COLUMNS} columns; "
            f"{', '.join(dropped)} dropped from {table}'s CLUSTER BY."
        )
    return partition_expr, clustered


def _warn_unpartitionable(backend: str, partition_by: List[str], *, table: str) -> None:
    """Say so when a backend has no user-defined partitioning, instead of dropping it silently.

    ``partition_by`` on Snowflake (and any other backend outside ``_PARTITION_BACKENDS``)
    produced no clause and no message: a contract declaring a country partition read as
    partitioned on every platform and was on only some. Snowflake is NOT auto-converted to
    clustering the way BigQuery is — Snowflake Automatic Clustering is billed compute, and a
    cost should be opted into, not inherited from a partition key.
    """
    cols = ", ".join(partition_by)
    if backend == "snowflake":
        logger.warning(
            f"Snowflake has no user-defined partitions — it micro-partitions automatically — so "
            f"partition_by [{cols}] on {table} was not emitted. For the same pruning set "
            f"cluster_by: [{cols}] (Snowflake Automatic Clustering is billed)."
        )
    else:
        logger.warning(f"The {backend} backend has no PARTITION BY; partition_by [{cols}] on {table} was not emitted.")


def _spark_cluster_clause(cluster_by: List[str], table_format: Optional[str], *, partitioned: bool, table: str) -> str:
    """The clustering clause for a Spark / Databricks CREATE TABLE, by storage format.

    It was always ``CLUSTERED BY (...) INTO 32 BUCKETS`` — Hive bucketing — and Spark and
    Databricks default to DELTA, so every default table with ``cluster_by`` got bucketing on a
    Delta table. Per the Delta / Databricks documentation Delta does not support bucketing;
    clustering a Delta table is liquid clustering, ``CLUSTER BY (...)``.

    * DELTA, not partitioned -> ``CLUSTER BY (cols)`` (liquid clustering).
    * DELTA and partitioned  -> no clause, and a warning: liquid clustering cannot be combined
      with ``PARTITIONED BY``. Partitioning wins because it is the physical layout (and may be a
      separation requirement); ``OPTIMIZE ... ZORDER BY`` clusters within partitions instead.
    * ICEBERG               -> no clause, and a warning: neither syntax applies; Iceberg uses a
      write sort order or a ``bucket(n, col)`` partition transform.
    * anything else (parquet / orc Hive tables) -> ``CLUSTERED BY (...) INTO 32 BUCKETS``, which
      is valid bucketing for those tables.
    """
    cols = ", ".join(cluster_by)
    fmt = (table_format or "").upper()
    if fmt == "DELTA":
        if partitioned:
            logger.warning(
                f"Liquid clustering cannot be combined with PARTITIONED BY on a Delta table "
                f"({table}); cluster_by [{cols}] was not emitted. Partitioning is kept; cluster "
                f"within partitions with OPTIMIZE {table} ZORDER BY ({cols})."
            )
            return ""
        return f"\nCLUSTER BY ({cols})"
    if fmt == "ICEBERG":
        logger.warning(
            f"cluster_by [{cols}] has no Iceberg CREATE TABLE clause ({table}); not emitted. "
            f"Use a write sort order or a bucket() partition transform."
        )
        return ""
    return f"\nCLUSTERED BY ({cols}) INTO 32 BUCKETS"


def generate_ddl(
    contract: DataContract,
    backend: str,
    *,
    table_name: Optional[str] = None,
    if_not_exists: bool = True,
    include_comments: bool = True,
) -> str:
    """
    Generate a CREATE TABLE DDL statement from a DataContract.

    Args:
        contract: DataContract with schema model.
        backend: Target backend (spark, databricks, duckdb, sqlite,
                 snowflake, bigquery, postgresql).
        table_name: Override table name (defaults to contract target).
        if_not_exists: Include IF NOT EXISTS clause.
        include_comments: Include column comments/descriptions.

    Returns:
        SQL DDL string.

    Raises:
        ValueError: If no fields or table name can be resolved.
    """
    backend = backend.lower()
    fields = _get_fields(contract)
    if not fields:
        raise ValueError(
            "Cannot generate DDL: contract has no model.fields defined. "
            "Add a 'model' section with field definitions to your contract."
        )

    resolved_table = table_name or _resolve_table_name(contract)
    if not resolved_table:
        raise ValueError(
            "Cannot generate DDL: no table name resolved. "
            "Set materialization.target_path to 'table:schema.table_name' or provide table_name parameter."
        )

    primary_key = list(contract.primary_key or [])
    mat = contract.materialization or Materialization()
    partition_by = list(mat.partition_by or [])
    cluster_by = list(mat.cluster_by or [])

    # Build column definitions
    col_defs = []
    for field in fields:
        sql_type = _resolve_type(field.type, backend)
        nullable = "" if not field.required else " NOT NULL"

        # Column comment
        comment = ""
        if (
            include_comments
            and field.description
            and backend in ("spark", "databricks", "snowflake", "bigquery", "postgresql")
        ):
            # Spark's parser does NOT handle '' escaping inside inline
            # COMMENT clauses, so strip single quotes for Spark/Databricks.
            if backend in ("spark", "databricks"):
                escaped = field.description.replace("'", "")
            else:
                escaped = field.description.replace("'", "''")
            if backend in ("spark", "databricks"):
                comment = f" COMMENT '{escaped}'"
            # For other backends, comments are added post-CREATE

        col_def = f"  {field.name} {sql_type}{nullable}{comment}"

        # Classification marker as comment for documentation (PII takes precedence
        # over SENSITIVE when a field is somehow flagged as both).
        _marker = "PII" if field.pii else ("SENSITIVE" if field.sensitive else None)
        if _marker and include_comments:
            if backend in ("spark", "databricks") and not comment:
                col_def += f" COMMENT '{_marker}'"
            elif backend in ("spark", "databricks"):
                pass  # Already has a comment
            else:
                col_def += f" /* {_marker} */"

        col_defs.append(col_def)

    # Every column this CREATE TABLE declares — what partition/cluster columns are checked against.
    ddl_columns = {f.name for f in fields}
    # ... and their logical types, for backends whose partitioning depends on type (BigQuery).
    ddl_types: Dict[str, str] = {f.name: str(getattr(f, "type", None) or "string") for f in fields}

    # ── LakeLogic system columns (when lineage is enabled) ──────────────────
    lineage_cfg = getattr(contract, "lineage", None)
    if lineage_cfg and getattr(lineage_cfg, "enabled", False):
        _sys_cols = []
        if getattr(lineage_cfg, "capture_source_path", True):
            _sys_cols.append((getattr(lineage_cfg, "source_column_name", "_lakelogic_source"), "string"))
        if getattr(lineage_cfg, "capture_timestamp", True):
            _sys_cols.append((getattr(lineage_cfg, "timestamp_column_name", "_lakelogic_processed_at"), "timestamp"))
        if getattr(lineage_cfg, "capture_run_id", True):
            _sys_cols.append((getattr(lineage_cfg, "run_id_column_name", "_lakelogic_run_id"), "string"))
        if getattr(lineage_cfg, "capture_contract_name", False):
            _sys_cols.append((getattr(lineage_cfg, "contract_name_column_name", "_lakelogic_contract_name"), "string"))
        if getattr(lineage_cfg, "capture_domain", True):
            _sys_cols.append((getattr(lineage_cfg, "domain_column_name", "_lakelogic_domain"), "string"))
        if getattr(lineage_cfg, "capture_system", True):
            _sys_cols.append((getattr(lineage_cfg, "system_column_name", "_lakelogic_system"), "string"))
        if getattr(lineage_cfg, "capture_created_at", True):
            _sys_cols.append((getattr(lineage_cfg, "created_at_column_name", "_lakelogic_created_at"), "timestamp"))
        if getattr(lineage_cfg, "capture_created_by", True):
            _sys_cols.append((getattr(lineage_cfg, "created_by_column_name", "_lakelogic_created_by"), "string"))

        # Deduplicate against user-defined fields
        existing_names = {f.name for f in fields}
        for col_name, col_type in _sys_cols:
            if col_name not in existing_names:
                sql_type = _resolve_type(col_type, backend)
                col_defs.append(f"  {col_name} {sql_type}")
                ddl_columns.add(col_name)
                ddl_types[col_name] = str(col_type)

    # ── Soft-delete system columns ──────────────────────────────────────────
    if mat:
        existing_names = {f.name for f in fields}
        _sd_cols = []
        sd_col = getattr(mat, "soft_delete_column", None)
        sd_time_col = getattr(mat, "soft_delete_time_column", None)
        sd_reason_col = getattr(mat, "soft_delete_reason_column", None)
        if sd_col:
            _sd_cols.append((sd_col, "boolean"))
        if sd_time_col:
            _sd_cols.append((sd_time_col, "string"))
        if sd_reason_col:
            _sd_cols.append((sd_reason_col, "string"))
        for col_name, col_type in _sd_cols:
            if col_name not in existing_names:
                sql_type = _resolve_type(col_type, backend)
                col_defs.append(f"  {col_name} {sql_type}")
                ddl_columns.add(col_name)
                ddl_types[col_name] = str(col_type)

    # ── SCD2 columns the materializer writes but a model may not declare ────
    # The first SCD2 load overwrites the table with these columns; a table created
    # without them fails that overwrite with DELTA_METADATA_MISMATCH wherever an
    # overwrite cannot replace the schema (Fabric, UC Table ACLs).
    scd2_cfg = getattr(mat, "scd2", None) if getattr(mat, "strategy", None) == "scd2" else None
    if isinstance(scd2_cfg, dict):
        existing_names = {f.name for f in fields} | ddl_columns
        for col_name, col_type in (
            (scd2_cfg.get("surrogate_key", "_sk"), "string"),
            (scd2_cfg.get("version_column", "_version"), "long"),
            (scd2_cfg.get("change_reason_column", "_change_reason"), "string"),
        ):
            if col_name and col_name not in existing_names:
                col_defs.append(f"  {col_name} {_resolve_type(col_type, backend)}")
                ddl_columns.add(col_name)
                ddl_types[col_name] = col_type

    # Inherited layout defaults may name columns this table lacks — keep only the ones it has.
    partition_by = _present_layout_columns(partition_by, ddl_columns, kind="Partition", table=resolved_table)
    cluster_by = _present_layout_columns(cluster_by, ddl_columns, kind="Cluster", table=resolved_table)

    # Primary key constraint
    if primary_key:
        if backend in ("duckdb", "postgresql", "sqlite"):
            pk_name = f"pk_{resolved_table.replace('.', '_')}"
            pk_cols = ", ".join(primary_key)
            col_defs.append(f"  CONSTRAINT {pk_name} PRIMARY KEY ({pk_cols})")
        elif backend == "snowflake":
            pk_cols = ", ".join(primary_key)
            col_defs.append(f"  PRIMARY KEY ({pk_cols})")
        # Spark/Databricks/BigQuery don't enforce PK constraints in DDL

    columns_sql = ",\n".join(col_defs)

    # IF NOT EXISTS
    exists_clause = " IF NOT EXISTS" if if_not_exists else ""

    # Build CREATE TABLE
    ddl = f"CREATE TABLE{exists_clause} {resolved_table} (\n{columns_sql}\n)"

    # Table format (Spark/Databricks: USING DELTA)
    table_format = None
    if mat.format:
        table_format = mat.format.upper()
    elif backend in _DEFAULT_FORMATS:
        table_format = _DEFAULT_FORMATS[backend]

    if table_format and backend in ("spark", "databricks"):
        ddl += f"\nUSING {table_format}"

    # PARTITIONED BY
    if backend == "bigquery" and partition_by:
        # Type-checked: BigQuery rejects PARTITION BY on anything but one date-like column.
        _bq_partition, cluster_by = _bigquery_layout(partition_by, cluster_by, ddl_types, table=resolved_table)
        if _bq_partition:
            ddl += f"\nPARTITION BY {_bq_partition}"
    elif partition_by and backend in _PARTITION_BACKENDS:
        part_cols = ", ".join(partition_by)
        ddl += f"\nPARTITIONED BY ({part_cols})"
    elif partition_by:
        _warn_unpartitionable(backend, partition_by, table=resolved_table)

    # CLUSTER BY / CLUSTERED BY
    if cluster_by and backend in _CLUSTER_BACKENDS:
        cluster_cols = ", ".join(cluster_by)
        if backend == "bigquery":
            ddl += f"\nCLUSTER BY {cluster_cols}"
        elif backend in ("spark", "databricks"):
            ddl += _spark_cluster_clause(cluster_by, table_format, partitioned=bool(partition_by), table=resolved_table)
        elif backend == "snowflake":
            ddl += f"\nCLUSTER BY ({cluster_cols})"

    # TBLPROPERTIES (Spark/Databricks)
    table_props = getattr(mat, "table_properties", None) or {}
    if backend in ("spark", "databricks"):
        props_dict = dict(table_props)
        # Default deletion vectors OFF unless the contract asks otherwise. Not because
        # Polars/DuckDB cannot read them — as of deltalake 1.6.3 they can — but because
        # `to_pyarrow_table()`/`to_pyarrow_dataset()` still cannot, and this framework
        # reads through those in ~17 places with one fallback between them. Full
        # reasoning and exit criteria: `core/materialization` (the write-time disable).
        if "delta.enableDeletionVectors" not in props_dict:
            props_dict["delta.enableDeletionVectors"] = "false"
        props = ", ".join(
            f"'{k}' = {v if str(v).lower() in ('true', 'false') else f'{v}'}" for k, v in props_dict.items()
        )
        ddl += f"\nTBLPROPERTIES ({props})"

    # LOCATION (Spark/Databricks external tables)
    ext_location = getattr(mat, "location", None)
    if ext_location and backend in ("spark", "databricks"):
        ddl += f"\nLOCATION '{ext_location}'"

    ddl += ";"

    # Add table-level comment for Snowflake / PostgreSQL
    if include_comments and contract.info and contract.info.description:
        escaped = contract.info.description.replace("'", "''")
        if backend == "snowflake":
            ddl += f"\n\nCOMMENT ON TABLE {resolved_table} IS '{escaped}';"
        elif backend == "postgresql":
            ddl += f"\n\nCOMMENT ON TABLE {resolved_table} IS '{escaped}';"
        elif backend == "bigquery":
            # BigQuery uses OPTIONS in ALTER
            ddl += f"\n\nALTER TABLE {resolved_table} SET OPTIONS (description='{escaped}');"

    # Add column-level comments for backends that need separate statements
    if include_comments and backend in ("snowflake", "postgresql"):
        for field in fields:
            if field.description:
                escaped = field.description.replace("'", "''")
                ddl += f"\nCOMMENT ON COLUMN {resolved_table}.{field.name} IS '{escaped}';"

    return ddl


def generate_drop_ddl(
    contract: DataContract,
    backend: str,
    *,
    table_name: Optional[str] = None,
    if_exists: bool = True,
) -> str:
    """
    Generate a DROP TABLE DDL statement.

    Args:
        contract: DataContract instance.
        backend: Target backend.
        table_name: Override table name.
        if_exists: Include IF EXISTS clause.

    Returns:
        SQL DROP TABLE string.
    """
    backend = backend.lower()
    resolved_table = table_name or _resolve_table_name(contract)
    if not resolved_table:
        raise ValueError("Cannot generate DROP DDL: no table name resolved.")

    exists_clause = " IF EXISTS" if if_exists else ""
    return f"DROP TABLE{exists_clause} {resolved_table};"


def generate_alter_ddl(
    contract: DataContract,
    backend: str,
    existing_columns: List[str],
    *,
    existing_column_types: Optional[Dict[str, str]] = None,
    table_name: Optional[str] = None,
) -> List[str]:
    """
    Generate ALTER TABLE statements for schema evolution.

    Handles three categories of schema change:

    1. **New columns** — emits ``ALTER TABLE ADD COLUMN``.
    2. **Safe type widenings** — emits ``ALTER COLUMN TYPE`` for lossless
       promotions (e.g. INT → BIGINT, VARCHAR(50) → VARCHAR(255)).
    3. **Unsafe type changes** — logs a WARNING and skips.
    4. **Removed columns** — logs an INFO and skips (physical column stays;
       runtime ``schema_policy`` handles pruning).

    Args:
        contract: DataContract with updated schema.
        backend: Target backend.
        existing_columns: List of column names already in the table.
        existing_column_types: Optional mapping of column name → current SQL
            type string. When provided, enables type-change detection.
        table_name: Override table name.

    Returns:
        List of ALTER TABLE SQL statements (safe operations only).
    """
    backend = backend.lower()
    fields = _get_fields(contract)
    resolved_table = table_name or _resolve_table_name(contract)
    if not resolved_table:
        raise ValueError("Cannot generate ALTER DDL: no table name resolved.")

    existing_set = {c.lower() for c in existing_columns}
    expected_set = {f.name.lower() for f in fields}
    existing_types_lower = {k.lower(): v for k, v in existing_column_types.items()} if existing_column_types else {}
    statements: List[str] = []

    # ── Resolve Evolution Policy ──────────────────────────────────────────
    server = contract.effective_server() if hasattr(contract, "effective_server") else None
    from lakelogic.core.models import SchemaPolicy as _SP

    _default_evo = _SP().evolution
    evolution = _default_evo
    from lakelogic.core.models import effective_schema_policy

    evolution = getattr(effective_schema_policy(contract, server), "evolution", None) or _default_evo
    evolution = str(evolution).lower()

    # ── 1. New columns ────────────────────────────────────────────────────
    for field in fields:
        if field.name.lower() not in existing_set:
            if evolution == "strict":
                raise ValueError(
                    f"Schema evolution error: New column '{field.name}' detected in contract "
                    f"but not in target table '{resolved_table}'. "
                    f"Schema evolution policy is 'strict'."
                )

            sql_type = _resolve_type(field.type, backend)
            if backend in ("duckdb",):
                statements.append(f"ALTER TABLE {resolved_table} ADD COLUMN IF NOT EXISTS {field.name} {sql_type};")
            else:
                statements.append(f"ALTER TABLE {resolved_table} ADD COLUMN {field.name} {sql_type};")
            logger.info(f"Schema evolution: ADD COLUMN {field.name} {sql_type} → {resolved_table}")

    # ── 2. Type changes (requires existing_column_types) ──────────────────
    if existing_types_lower:
        for field in fields:
            col_lower = field.name.lower()
            if col_lower not in existing_types_lower:
                continue  # new column — already handled above

            current_sql_type = existing_types_lower[col_lower]
            desired_sql_type = _resolve_type(field.type, backend)

            # Intelligent type equivalence check
            # Treat synonyms with identical parameters (like VARCHAR / STRING) as equal
            base_cur = _normalize_base_type(current_sql_type)
            base_des = _normalize_base_type(desired_sql_type)

            # Strip base to compare parameters, e.g. "(10,2)" vs "(10,2)"
            import re

            p_cur = re.sub(r"^[a-zA-Z0-9_]+", "", current_sql_type.strip()).replace(" ", "")
            p_des = re.sub(r"^[a-zA-Z0-9_]+", "", desired_sql_type.strip()).replace(" ", "")

            is_identical = False
            if current_sql_type.upper().strip() == desired_sql_type.upper().strip():
                is_identical = True
            elif base_cur == base_des and p_cur == p_des:
                is_identical = True
            # Delta/PyArrow backends don't enforce string lengths — treat
            # VARCHAR vs VARCHAR(N) as identical when targeting Delta tables.
            elif base_cur == base_des and base_cur in ("varchar", "char", "string", "text"):
                if backend in ("polars", "pandas", "python", "duckdb"):
                    is_identical = True

            if is_identical:
                continue  # Types are identical (or synonymous) — skip DDL generation

            if evolution == "strict":
                raise ValueError(
                    f"Schema evolution error: Type mismatch for '{field.name}' "
                    f"({current_sql_type} → {desired_sql_type}) in target table '{resolved_table}'. "
                    f"Schema evolution policy is 'strict'."
                )

            if is_safe_widening(current_sql_type, desired_sql_type):
                # Generate ALTER COLUMN TYPE for safe widenings
                if backend in ("spark", "databricks"):
                    # Spark/Databricks: ALTER TABLE ... ALTER COLUMN ... TYPE ...
                    statements.append(
                        f"ALTER TABLE {resolved_table} ALTER COLUMN {field.name} TYPE {desired_sql_type};"
                    )
                elif backend == "snowflake":
                    statements.append(f"ALTER TABLE {resolved_table} MODIFY COLUMN {field.name} {desired_sql_type};")
                elif backend == "bigquery":
                    # BigQuery doesn't support ALTER COLUMN TYPE directly;
                    # widening happens automatically for compatible types.
                    logger.info(
                        f"Schema evolution: BigQuery auto-widens {field.name} "
                        f"{current_sql_type} → {desired_sql_type} (no DDL needed)"
                    )
                    continue
                elif backend in ("duckdb",):
                    statements.append(
                        f"ALTER TABLE {resolved_table} ALTER COLUMN {field.name} TYPE {desired_sql_type};"
                    )
                elif backend == "postgresql":
                    statements.append(
                        f"ALTER TABLE {resolved_table} ALTER COLUMN {field.name} TYPE {desired_sql_type};"
                    )
                else:
                    statements.append(
                        f"ALTER TABLE {resolved_table} ALTER COLUMN {field.name} TYPE {desired_sql_type};"
                    )
                logger.info(
                    f"Schema evolution: SAFE WIDENING {field.name} "
                    f"{current_sql_type} → {desired_sql_type} → {resolved_table}"
                )
            else:
                # Unsafe type change — warn but do NOT generate DDL
                logger.warning(
                    f"Schema evolution: UNSAFE type change detected for "
                    f"{resolved_table}.{field.name}: {current_sql_type} → {desired_sql_type}. "
                    f"This change may cause data loss and must be applied manually. "
                    f"Consider using a migration script or 'overwriteSchema' option."
                )

    # ── 3. Removed columns (in table but no longer in contract) ───────────
    # Exclude lineage/system columns from the removed check
    _system_prefixes = ("_lakelogic_", "_rule_", "quarantine_")
    for col in sorted(existing_set - expected_set):
        if any(col.startswith(p) for p in _system_prefixes):
            continue
        logger.info(
            f"Schema evolution: Column '{col}' exists in {resolved_table} but is "
            f"no longer in the contract. Physical column retained; runtime "
            f"schema_policy controls whether it is pruned from output."
        )

    return statements


# ── Execution helpers ────────────────────────────────────────────────────────


def split_sql_statements(sql: str) -> List[str]:
    """Split a DDL script into statements on top-level semicolons only.

    A naive ``sql.split(";")`` truncates any statement whose string literal or
    quoted identifier contains a semicolon - e.g. a column comment reading
    ``COMMENT 'Surrogate key; new for each version'`` is cut mid-literal and the
    backend rejects it with a parse error. This walks the script instead,
    tracking single quotes, double quotes, backticks and SQL comments, so a
    semicolon only ends a statement when it appears outside all of them.

    Blank statements are dropped and each returned statement is stripped.
    """
    statements: List[str] = []
    buf: List[str] = []
    quote: Optional[str] = None  # active quote char, or None
    in_line_comment = False
    in_block_comment = False
    i, n = 0, len(sql)

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                in_block_comment = False
                i += 2
                continue
            i += 1
            continue

        if quote:
            buf.append(ch)
            # Backslash escape (Spark/MySQL style) - consume the next char.
            if ch == "\\" and nxt:
                buf.append(nxt)
                i += 2
                continue
            if ch == quote:
                # A doubled quote ('' or "") is an escaped quote, not a close.
                if nxt == quote:
                    buf.append(nxt)
                    i += 2
                    continue
                quote = None
            i += 1
            continue

        # Outside quotes and comments
        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            buf.append(ch)
            buf.append(nxt)
            i += 2
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


# Contract type → PyArrow type mapping for Delta table initialization
# Derived from the same registry, so an Arrow schema can never disagree with the
# column the DDL creates.
_CONTRACT_TO_ARROW: Dict[str, str] = _types.as_arrow_map()


def _resolve_arrow_type(contract_type: str):
    """Map a contract field type string to a PyArrow data type."""
    import re
    import pyarrow as pa

    lower = contract_type.strip().lower()

    # Parameterised types: decimal(10,2), varchar(255)
    param_match = re.match(r"^(\w+)\((.+)\)$", lower)
    if param_match:
        base = param_match.group(1)
        params = param_match.group(2)
        if base in ("decimal", "numeric"):
            parts = [int(p.strip()) for p in params.split(",")]
            return pa.decimal128(parts[0], parts[1] if len(parts) > 1 else 0)
        if base in ("varchar", "char"):
            return pa.string()  # Arrow strings are unbounded

    # Direct lookup
    arrow_key = _CONTRACT_TO_ARROW.get(lower, "string")
    if arrow_key == "string":
        return pa.string()
    elif arrow_key == "int8":
        return pa.int8()
    elif arrow_key == "int16":
        return pa.int16()
    elif arrow_key == "int32":
        return pa.int32()
    elif arrow_key == "int64":
        return pa.int64()
    elif arrow_key == "float32":
        return pa.float32()
    elif arrow_key == "float64":
        return pa.float64()
    elif arrow_key == "bool":
        return pa.bool_()
    elif arrow_key == "date32":
        return pa.date32()
    elif arrow_key.startswith("timestamp"):
        return pa.timestamp("us")
    elif arrow_key == "binary":
        return pa.binary()
    else:
        return pa.string()


def _init_delta_table_from_contract(contract: DataContract) -> None:
    """Initialize a Delta table with correct schema using an empty write.

    Builds a PyArrow schema from the contract model fields and writes an
    empty (zero-row) table via ``write_deltalake``.  This creates the
    ``_delta_log/`` metadata folder and records the schema without
    materializing any data rows.

    If the Delta table already exists at the target path, this is a no-op.

    Args:
        contract: DataContract with model fields and materialization target.
    """
    fields = _get_fields(contract)
    if not fields:
        logger.warning(
            "Cannot initialize Delta table: contract has no model.fields. Table will be created on first data write."
        )
        return

    mat = contract.materialization
    if not mat or not mat.target_path:
        logger.info("No materialization.target_path configured — Delta table will be created on first data write.")
        return

    target = str(mat.target_path)
    if target.startswith("table:"):
        # A local run (LAKELOGIC_TABLE_ROOT set) keeps each catalog table as a Delta folder,
        # the same folder the first data write uses. Without this, an empty first load
        # left no table, and the next layer failed on a missing path.
        from lakelogic.engines.catalog_resolver import local_table_path

        target = local_table_path(target) or target
    if target.startswith("table:"):
        # Catalog-managed table — Delta init not applicable
        logger.info(
            f"Target '{target}' is a catalog table reference — "
            "DDL must be applied via the catalog engine (Spark/Databricks)."
        )
        return

    try:
        import pyarrow as pa
        from deltalake import write_deltalake, DeltaTable
    except ImportError:
        logger.warning(
            "deltalake and pyarrow are required for Delta DDL init. Install them: pip install deltalake pyarrow"
        )
        return

    # Build storage options for cloud paths
    storage_opts = None
    if any(target.startswith(p) for p in ("abfss://", "abfs://", "s3://", "s3a://", "gs://", "gcs://")):
        from lakelogic.core.materialization import _build_storage_options

        storage_opts = _build_storage_options()
        if not storage_opts:
            logger.warning(
                f"Cloud path detected ({target[:30]}...) but no storage credentials "
                "found in environment. Set AZURE_*/AWS_*/GOOGLE_* env vars."
            )
            return

    from lakelogic.core.table_descriptions import apply_deltars_descriptions, arrow_field_metadata

    # Check if already initialized
    try:
        DeltaTable(target, storage_options=storage_opts)
        exists = True
    except Exception:
        exists = False  # Table doesn't exist yet — proceed with creation
    if exists:
        table_label = _resolve_table_name(contract) or target
        logger.info(
            f"Delta table already exists at {table_label} — schema evolution "
            "will be applied during the next data write."
        )
        # Descriptions edited in the contract still reach an existing table.
        apply_deltars_descriptions(target, contract, storage_options=storage_opts, label=table_label)
        return

    # Build PyArrow schema from contract fields; each column carries its description.
    col_meta = arrow_field_metadata(contract)
    pa_fields = []
    for field in fields:
        arrow_type = _resolve_arrow_type(field.type)
        pa_fields.append(
            pa.field(field.name, arrow_type, nullable=not field.required, metadata=col_meta.get(field.name))
        )

    # Add lineage system columns if enabled
    lineage_cfg = getattr(contract, "lineage", None)
    if lineage_cfg and getattr(lineage_cfg, "enabled", False):
        _sys_defs = [
            ("capture_source_path", "source_column_name", "_lakelogic_source", pa.string()),
            ("capture_timestamp", "timestamp_column_name", "_lakelogic_processed_at", pa.timestamp("us")),
            ("capture_run_id", "run_id_column_name", "_lakelogic_run_id", pa.string()),
            ("capture_domain", "domain_column_name", "_lakelogic_domain", pa.string()),
            ("capture_system", "system_column_name", "_lakelogic_system", pa.string()),
            ("capture_created_at", "created_at_column_name", "_lakelogic_created_at", pa.timestamp("us")),
            ("capture_created_by", "created_by_column_name", "_lakelogic_created_by", pa.string()),
        ]
        existing_names = {f.name for f in fields}
        for flag_attr, name_attr, default_name, arrow_t in _sys_defs:
            if getattr(lineage_cfg, flag_attr, True):
                col_name = getattr(lineage_cfg, name_attr, default_name)
                if col_name not in existing_names:
                    pa_fields.append(pa.field(col_name, arrow_t, nullable=True))

    schema = pa.schema(pa_fields)

    # Resolve partition columns
    partition_by = list(mat.partition_by or [])
    # Prune partition columns not in the schema
    schema_names = set(schema.names)
    partition_by = [c for c in partition_by if c in schema_names]

    table_label = _resolve_table_name(contract) or target

    try:
        # Use write_deltalake with engine="pyarrow" for local paths to ensure
        # minReaderVersion: 1 (compatible with Delta Spark 4.0.x). The Rust
        # engine defaults to v3 (timestampNtz) which Delta Spark 4.0 cannot read.
        _is_cloud = any(target.startswith(p) for p in ("abfss://", "s3://", "gs://", "adl://"))
        _ddl_engine = "rust" if _is_cloud else "pyarrow"

        empty_table = pa.table(
            {f.name: pa.array([], type=f.type) for f in schema},
            schema=schema,
        )
        wdl_kwargs_init: Dict[str, Any] = {"mode": "overwrite", "engine": _ddl_engine}
        if partition_by:
            wdl_kwargs_init["partition_by"] = partition_by
        if storage_opts:
            wdl_kwargs_init["storage_options"] = storage_opts
        # deltalake 1.0+ removed the `engine` kwarg; drop it if unsupported.
        import inspect as _inspect

        if "engine" not in _inspect.signature(write_deltalake).parameters:
            wdl_kwargs_init.pop("engine", None)
        write_deltalake(target, empty_table, **wdl_kwargs_init)

        logger.info(f"Initialized Delta table schema for {table_label} ({len(fields)} columns, 0 rows) at {target}")
        # The table description, and any column comment the create did not keep.
        apply_deltars_descriptions(target, contract, storage_options=storage_opts, label=table_label)
    except TypeError:
        # Older deltalake versions may not have DeltaTable.create()
        # Fall back to write_deltalake with an empty table
        try:
            empty_table = pa.table(
                {f.name: pa.array([], type=f.type) for f in schema},
                schema=schema,
            )
            wdl_kwargs: Dict[str, Any] = {"mode": "overwrite"}
            if partition_by:
                wdl_kwargs["partition_by"] = partition_by
            if storage_opts:
                wdl_kwargs["storage_options"] = storage_opts

            write_deltalake(target, empty_table, **wdl_kwargs)

            logger.info(f"Initialized Delta table schema for {table_label} ({len(fields)} columns, 0 rows) at {target}")
        except Exception as fallback_err:
            logger.warning(
                f"Could not initialize Delta table at {target}: {fallback_err}. "
                "Table will be created on first data write."
            )
    except Exception as e:
        logger.warning(f"Could not initialize Delta table at {target}: {e}. Table will be created on first data write.")


def create_table(
    contract: DataContract,
    backend: str,
    *,
    table_name: Optional[str] = None,
    db_path: Optional[str] = None,
    connection: Any = None,
    dry_run: bool = False,
) -> str:
    """
    Generate and optionally execute CREATE TABLE DDL.

    Args:
        contract: DataContract with schema model.
        backend: Target backend.
        table_name: Override table name.
        db_path: Database file path (for DuckDB/SQLite).
        connection: Existing database connection to use.
        dry_run: If True, only return the DDL without executing.

    Returns:
        The generated DDL string.
    """
    ddl = generate_ddl(contract, backend, table_name=table_name)

    if dry_run:
        logger.info(f"[DRY RUN] DDL for {backend}:\n{ddl}")
        return ddl

    backend = backend.lower()

    if backend in ("duckdb",):
        mat = contract.materialization
        is_delta = mat and str(mat.format or "").lower() == "delta"
        if is_delta:
            _init_delta_table_from_contract(contract)
            return ddl

        from lakelogic.engines.duckdb_version import open_file

        con = connection or open_file(str(db_path or ":memory:"))
        try:
            for statement in split_sql_statements(ddl):
                if statement:
                    con.execute(statement)
            # Print a cleaner summary instead of just the first line
            table_lbl = table_name or _resolve_table_name(contract)
            logger.info(f"Created table {table_lbl} via DuckDB")
        finally:
            if not connection:
                con.close()

    elif backend == "sqlite":
        import sqlite3

        con = connection or sqlite3.connect(str(db_path or ":memory:"))
        try:
            for statement in split_sql_statements(ddl):
                if statement:
                    con.execute(statement)
            con.commit()
            logger.info(f"Created table via SQLite: {ddl.splitlines()[0]}")
        finally:
            if not connection:
                con.close()

    elif backend in ("spark", "databricks"):
        # If Spark is targeting direct storage (not a catalog table), use
        # the empty-DataFrame Delta init — spark.sql("CREATE TABLE ...") would
        # register a managed table in the default catalog, not at the path.
        mat = contract.materialization
        target_str = str(mat.target_path) if mat and mat.target_path else ""
        is_direct_storage = target_str and not target_str.startswith("table:")
        if is_direct_storage:
            _init_delta_table_from_contract(contract)
            return ddl

        try:
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()

            # Ensure the target schema exists before CREATE TABLE
            _resolved = table_name or _resolve_table_name(contract)
            if _resolved:
                _parts = _resolved.replace("`", "").split(".")
                if len(_parts) >= 2:
                    _schema_ref = ".".join([f"`{p}`" if "-" in p else p for p in _parts[:-1]])
                    try:
                        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {_schema_ref}")
                    except Exception as schema_exc:
                        logger.warning(
                            f"Could not create schema {_schema_ref}: {schema_exc}. "
                            f"CREATE TABLE may fail if schema does not exist."
                        )

            for statement in split_sql_statements(ddl):
                if statement:
                    spark.sql(statement)

            logger.info(f"Created table via Spark: {ddl.splitlines()[0]}")

            # An EXISTING table is skipped by `IF NOT EXISTS`, so the CLUSTER BY above never
            # reaches it — declaring cluster_by on a live table did nothing in DDL mode. Reconcile
            # now: a new table already matches (no-op), an existing one is altered.
            _cluster_by = list(getattr(mat, "cluster_by", None) or []) if mat else []
            if _cluster_by and _resolved:
                from lakelogic.core.clustering import reconcile_delta_clustering

                reconcile_delta_clustering(spark, _resolved, _cluster_by)

            # Same for descriptions: the inline COMMENTs reach a NEW table only, and the table
            # description never did. Sets only what differs, so a fresh table costs nothing.
            if _resolved:
                from lakelogic.core.table_descriptions import apply_spark_descriptions

                apply_spark_descriptions(spark, _resolved, contract)
        except ImportError:
            raise ValueError("Spark backend requires pyspark installed.")

    elif backend == "snowflake":
        if not connection:
            raise ValueError("Snowflake backend requires a connection object.")
        cursor = connection.cursor()
        try:
            for statement in split_sql_statements(ddl):
                if statement:
                    cursor.execute(statement)
            logger.info(f"Created table via Snowflake: {ddl.splitlines()[0]}")
        finally:
            cursor.close()

    elif backend == "bigquery":
        if not connection:
            raise ValueError("BigQuery backend requires a client object as connection.")
        for statement in split_sql_statements(ddl):
            if statement:
                connection.query(statement).result()
        logger.info(f"Created table via BigQuery: {ddl.splitlines()[0]}")

    elif backend == "postgresql":
        if not connection:
            raise ValueError("PostgreSQL backend requires a connection object.")
        cursor = connection.cursor()
        try:
            for statement in split_sql_statements(ddl):
                if statement:
                    cursor.execute(statement)
            connection.commit()
            logger.info(f"Created table via PostgreSQL: {ddl.splitlines()[0]}")
        finally:
            cursor.close()

    elif backend in ("polars", "pandas", "python"):
        _init_delta_table_from_contract(contract)

    else:
        raise ValueError(f"Unsupported backend for table creation: {backend}")

    return ddl


def init_tables_from_directory(
    contracts_dir: Path,
    backend: str,
    *,
    db_path: Optional[str] = None,
    connection: Any = None,
    dry_run: bool = False,
    pattern: str = "*.yaml",
) -> Dict[str, str]:
    """
    Scan a directory for contracts and generate/execute DDL for each.

    Args:
        contracts_dir: Directory containing contract YAML files.
        backend: Target backend.
        db_path: Database file path (for DuckDB/SQLite).
        connection: Existing database connection.
        dry_run: If True, only return DDL without executing.
        pattern: Glob pattern for contract files.

    Returns:
        Dict mapping contract file path to generated DDL.
    """
    import yaml

    contracts_dir = Path(contracts_dir)
    if not contracts_dir.is_dir():
        raise ValueError(f"Not a directory: {contracts_dir}")

    results = {}
    for yaml_file in sorted(contracts_dir.glob(pattern)):
        try:
            with open(yaml_file, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f)
            if not isinstance(data, dict):
                logger.debug(f"Skipping {yaml_file}: not a valid contract")
                continue

            contract = DataContract(**data)
            fields = _get_fields(contract)
            if not fields:
                logger.debug(f"Skipping {yaml_file}: no model.fields defined")
                continue

            ddl = create_table(
                contract,
                backend,
                db_path=db_path,
                connection=connection,
                dry_run=dry_run,
            )
            results[str(yaml_file)] = ddl
            logger.info(f"{'[DRY RUN] ' if dry_run else ''}Processed {yaml_file.name}")

        except Exception as exc:
            logger.warning(f"Failed to process {yaml_file}: {exc}")
            results[str(yaml_file)] = f"-- ERROR: {exc}"

    # Also scan for .yml files
    for yaml_file in sorted(contracts_dir.glob("*.yml")):
        if str(yaml_file) not in results:
            try:
                with open(yaml_file, "r", encoding="utf-8") as f:
                    data = yaml.safe_load(f)
                if not isinstance(data, dict):
                    continue
                contract = DataContract(**data)
                fields = _get_fields(contract)
                if not fields:
                    continue
                ddl = create_table(
                    contract,
                    backend,
                    db_path=db_path,
                    connection=connection,
                    dry_run=dry_run,
                )
                results[str(yaml_file)] = ddl
            except Exception as exc:
                logger.warning(f"Failed to process {yaml_file}: {exc}")
                results[str(yaml_file)] = f"-- ERROR: {exc}"

    return results
