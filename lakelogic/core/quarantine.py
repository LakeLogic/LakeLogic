"""
Quarantine materialization for LakeLogic.

Handles writing quarantined (bad) records to file-based targets and
multi-backend table targets (Spark, DuckDB, SQLite, Snowflake, BigQuery, Iceberg).

Extracted from materialization.py to keep concerns focused.
"""

import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from loguru import logger

# Import shared helpers from materialization to avoid duplication.
from lakelogic.core.materialization import (
    _resolve_path,
    _resolve_env_value,
    _to_pandas,
    _write_frame,
    _read_frame,
    _is_polars_frame,
    _frame_has_columns,
    _append_without_pandas,
    _pandas_available,
)


def _default_quarantine_db(base_path: Optional[Path], backend: str) -> Path:
    """
    Resolve a default database path for quarantine table backends.

    Args:
        base_path: Contract base path.
        backend: Backend identifier.

    Returns:
        Path to the backend database file.
    """
    root = base_path or Path.cwd()
    folder = root / ".lakelogic"
    folder.mkdir(parents=True, exist_ok=True)
    filename = "quarantine.duckdb" if backend == "duckdb" else "quarantine.sqlite"
    return folder / filename


def _normalize_quarantine_backend(metadata: Dict[str, Any], engine_name: Optional[str]) -> str:
    """
    Normalize quarantine table backend selection.

    Args:
        metadata: Contract metadata.
        engine_name: Execution engine name.

    Returns:
        Backend identifier string.
    """
    backend = (metadata.get("quarantine_table_backend") or "").lower()
    if backend:
        return backend
    if engine_name:
        if engine_name in ["polars", "pandas", "duckdb"]:
            return "duckdb"
        return engine_name.lower()
    return "duckdb"


def _prepare_table_name(name: str, backend: str) -> str:
    """Normalize table names for backend constraints (e.g., SQLite schemas)."""
    if backend == "sqlite":
        if "." in name:
            cleaned = name.replace(".", "_")
            logger.warning(f"SQLite does not support schemas. Using table name '{cleaned}' instead of '{name}'.")
            return cleaned
    return name


# ── Table writers ──


def _write_quarantine_table(
    df: Any,
    contract,
    table_name: str,
    *,
    engine_name: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Write quarantined records to a table backend.

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract with metadata.
        table_name: Target table name.
        engine_name: Engine name for backend defaults.

    Returns:
        Metadata about the write.
    """
    metadata = contract.metadata or {}
    backend = _normalize_quarantine_backend(metadata, engine_name)

    if backend == "spark":
        return _write_quarantine_table_spark(df, contract, table_name, metadata)
    if backend == "duckdb":
        return _write_quarantine_table_duckdb(df, contract, table_name, metadata)
    if backend == "sqlite":
        return _write_quarantine_table_sqlite(df, contract, table_name, metadata)
    if backend == "snowflake":
        return _write_quarantine_table_snowflake(df, contract, table_name, metadata)
    if backend == "bigquery":
        return _write_quarantine_table_bigquery(df, contract, table_name, metadata)
    if backend == "iceberg":
        return _write_quarantine_table_iceberg(df, contract, table_name, metadata)

    logger.warning(f"Unsupported quarantine table backend: {backend}")
    return {}


def _write_quarantine_table_spark(df: Any, contract, table_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Write quarantined records to a Spark table with schema evolution enabled.

    Args:
        df: Spark DataFrame.
        contract: DataContract instance.
        table_name: Table name.
        metadata: Contract metadata.

    Returns:
        Metadata about the write.
    """
    if not hasattr(df, "write"):
        raise ValueError("Spark quarantine table requires a Spark DataFrame.")

    # Format precedence: explicit metadata override → the contract's declared
    # `quarantine.format` → 'delta' default. Previously the contract's format was
    # ignored and this always defaulted to Delta, which fails on Iceberg-only
    # engines (e.g. Glue/EMR) with "Unsupported format in USING: delta" and
    # silently drops the quarantined rows.
    _q_cfg = getattr(contract, "quarantine", None)
    _contract_q_format = (getattr(_q_cfg, "format", None) or "").lower() if _q_cfg is not None else ""
    table_format = (metadata.get("quarantine_table_format") or _contract_q_format or "delta").lower()
    mode = (
        metadata.get("quarantine_table_mode")
        or (getattr(_q_cfg, "write_mode", None) if _q_cfg is not None else None)
        or "append"
    ).lower()

    spark = df.sparkSession
    parts = table_name.split(".")
    if len(parts) == 2:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {parts[0]}")
    elif len(parts) >= 3:
        # Avoid issues with quoted catalog names by ensuring we don't double-quote or break the string
        catalog_schema = ".".join(parts[:-1])
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_schema}")

    # Count rows before writing — counting the table after append would
    # return the cumulative total, not just the rows from this run.
    try:
        rows_written = df.count()
    except Exception:
        rows_written = 0

    writer = df.write.mode(mode).format(table_format)
    # Enable schema evolution so new quarantine columns (from contract changes)
    # are merged into the existing table rather than causing a schema mismatch.
    if table_format == "delta":
        writer = writer.option("mergeSchema", "true")
    elif table_format == "iceberg":
        writer = writer.option("merge-schema", "true")

    q_location = getattr(contract.quarantine, "location", None) if getattr(contract, "quarantine", None) else None
    if q_location:
        writer = writer.option("path", q_location)

    writer.saveAsTable(table_name)

    logger.info(f"Wrote {rows_written} quarantined rows to {table_name} (format={table_format}, mode={mode})")
    return {"target": table_name, "rows_written": rows_written, "format": table_format}


def _write_quarantine_table_duckdb(df: Any, contract, table_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Write quarantined records to a DuckDB table with schema evolution.

    New columns present in the incoming frame but absent from the existing
    table are added automatically via ``ALTER TABLE ADD COLUMN IF NOT EXISTS``
    before inserting, so quarantine never fails as the contract schema grows.

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract instance.
        table_name: Table name.
        metadata: Contract metadata.

    Returns:
        Metadata about the write.
    """
    try:
        from lakelogic.engines.duckdb_version import open_file
    except Exception as exc:
        raise ValueError("DuckDB backend requires duckdb installed.") from exc

    # Storage paths are resolved by the registry's storage block, not by the
    # contract YAML's directory. _base_path is for contract-local files
    # (external scripts, fixtures), never for output / cache locations.
    db_path = metadata.get("quarantine_table_database")
    if db_path:
        db_path = _resolve_path(str(db_path), None)
    else:
        db_path = _default_quarantine_db(None, "duckdb")

    pdf = _to_pandas(df)
    table_name = _prepare_table_name(table_name, "duckdb")
    parts = table_name.split(".")
    if len(parts) >= 2:
        schema_name = parts[-2]
        table_only = parts[-1]
        full_table = f"{schema_name}.{table_only}"
    else:
        schema_name = None
        full_table = table_name

    con = open_file(db_path)
    try:
        if schema_name:
            from lakelogic.core.run_log import _duckdb_schema_ref

            schema_ref = _duckdb_schema_ref(con, schema_name)
            full_table = f"{schema_ref}.{table_only}"
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_ref}")

        con.register("incoming_quarantine", pdf)

        # Create table from first batch if it doesn't exist yet.
        con.execute(f"CREATE TABLE IF NOT EXISTS {full_table} AS SELECT * FROM incoming_quarantine WHERE 1=0")

        # ── Schema evolution: add any new columns from the incoming frame ──
        # Query the existing column names, then ALTER TABLE for each new one.
        existing_cols = {
            row[0].lower()
            for row in con.execute(
                f"SELECT column_name FROM information_schema.columns "
                f"WHERE table_name = '{full_table.split('.')[-1]}'"
                + (f" AND table_schema = '{schema_name}'" if schema_name else "")
            ).fetchall()
        }
        # Map pandas dtypes → DuckDB types for ALTER TABLE
        _PD_TO_DUCK = {
            "object": "VARCHAR",
            "string": "VARCHAR",
            "int64": "BIGINT",
            "int32": "INTEGER",
            "float64": "DOUBLE",
            "float32": "FLOAT",
            "bool": "BOOLEAN",
            "boolean": "BOOLEAN",
            "datetime64[ns]": "TIMESTAMP",
            "datetime64[ns, UTC]": "TIMESTAMPTZ",
        }
        for col in pdf.columns:
            if col.lower() not in existing_cols:
                dtype = str(pdf[col].dtype)
                duck_type = _PD_TO_DUCK.get(dtype, "VARCHAR")
                try:
                    con.execute(f'ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS "{col}" {duck_type}')
                    logger.debug(f"Quarantine schema evolved: added column '{col}' ({duck_type}) to {full_table}")
                except Exception as e:
                    logger.warning(f"Could not add column '{col}' to quarantine table: {e}")

        from lakelogic.core.db_writer import BATCH_KEY_COLUMN

        if BATCH_KEY_COLUMN in pdf.columns:
            # A re-run's rejects replace their own earlier copies (see _forget_earlier_batch).
            con.execute(
                f'DELETE FROM {full_table} WHERE "{BATCH_KEY_COLUMN}" IN '
                f'(SELECT DISTINCT "{BATCH_KEY_COLUMN}" FROM incoming_quarantine)'
            )
        # By name: an older table gained columns at its end, in a different order.
        cols = ", ".join(f'"{c}"' for c in pdf.columns)
        con.execute(f"INSERT INTO {full_table} ({cols}) SELECT {cols} FROM incoming_quarantine")
    finally:
        con.close()

    rows_written = len(pdf)
    logger.info(f"Wrote {rows_written} quarantined rows to DuckDB table {full_table} (schema evolution enabled)")
    return {
        "target": f"{db_path}:{full_table}",
        "rows_written": rows_written,
        "format": "duckdb",
    }


def _write_quarantine_table_sqlite(df: Any, contract, table_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Write quarantined records to a SQLite table.

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract instance.
        table_name: Table name.
        metadata: Contract metadata.

    Returns:
        Metadata about the write.
    """
    import sqlite3

    # Same rationale as the duckdb branch above — storage paths are not
    # anchored on the contract YAML's location.
    db_path = metadata.get("quarantine_table_database")
    if db_path:
        db_path = _resolve_path(str(db_path), None)
    else:
        db_path = _default_quarantine_db(None, "sqlite")

    pdf = _to_pandas(df)
    table_name = _prepare_table_name(table_name, "sqlite")
    conn = sqlite3.connect(str(db_path))
    try:
        from lakelogic.core.db_writer import BATCH_KEY_COLUMN

        existing = [r[1] for r in conn.execute(f'PRAGMA table_info("{table_name}")').fetchall()]
        if existing:
            for col in pdf.columns:  # an older table: add what it lacks, or to_sql fails
                if col not in existing:
                    conn.execute(f'ALTER TABLE "{table_name}" ADD COLUMN "{col}"')
            if BATCH_KEY_COLUMN in pdf.columns:
                keys = [k for k in pdf[BATCH_KEY_COLUMN].dropna().unique().tolist()]
                for i in range(0, len(keys), 500):
                    chunk = keys[i : i + 500]
                    conn.execute(
                        f'DELETE FROM "{table_name}" WHERE "{BATCH_KEY_COLUMN}" IN ({", ".join("?" for _ in chunk)})',
                        chunk,
                    )
            conn.commit()
        pdf.to_sql(table_name, conn, if_exists="append", index=False)
    finally:
        conn.close()

    rows_written = len(pdf)
    logger.info(f"Wrote {rows_written} quarantined rows to {table_name}")
    return {
        "target": f"{db_path}:{table_name}",
        "rows_written": rows_written,
        "format": "sqlite",
    }


def _write_quarantine_table_snowflake(df: Any, contract, table_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Write quarantined records to a Snowflake table.

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract instance.
        table_name: Table name.
        metadata: Contract metadata.

    Returns:
        Metadata about the write.
    """
    try:
        import snowflake.connector
        from snowflake.connector.pandas_tools import write_pandas
    except Exception as exc:
        raise ValueError("Snowflake backend requires snowflake-connector-python installed.") from exc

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

    parts = table_name.split(".")
    if len(parts) >= 3:
        params["database"] = parts[-3]
        params["schema"] = parts[-2]
        table_only = parts[-1]
    elif len(parts) == 2:
        params["schema"] = parts[-2]
        table_only = parts[-1]
    else:
        table_only = table_name

    pdf = _to_pandas(df)
    conn = snowflake.connector.connect(**{k: v for k, v in params.items() if v})
    try:
        write_pandas(
            conn,
            pdf,
            table_name=table_only,
            database=params.get("database"),
            schema=params.get("schema"),
            auto_create_table=True,
            overwrite=False,
        )
    finally:
        try:
            conn.close()
        except Exception:
            pass

    rows_written = len(pdf)
    target_full = ".".join([p for p in [params.get("database"), params.get("schema"), table_only] if p])
    logger.info(f"Wrote {rows_written} quarantined rows to {target_full}")
    return {"target": target_full, "rows_written": rows_written, "format": "snowflake"}


def _write_quarantine_table_bigquery(df: Any, contract, table_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Write quarantined records to a BigQuery table.

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract instance.
        table_name: Table name.
        metadata: Contract metadata.

    Returns:
        Metadata about the write.
    """
    try:
        from google.cloud import bigquery  # type: ignore
    except Exception as exc:
        raise ValueError("BigQuery backend requires google-cloud-bigquery installed.") from exc

    parts = table_name.split(".")
    project = metadata.get("bigquery_project") or os.getenv("BIGQUERY_PROJECT") or os.getenv("GOOGLE_CLOUD_PROJECT")
    if len(parts) == 3:
        project = parts[0]
        dataset = parts[1]
        table_only = parts[2]
    elif len(parts) == 2:
        dataset = parts[0]
        table_only = parts[1]
    else:
        raise ValueError("BigQuery table name must be dataset.table or project.dataset.table")

    if not project:
        raise ValueError("BigQuery project not provided (bigquery_project or GOOGLE_CLOUD_PROJECT).")

    table_id = f"{project}.{dataset}.{table_only}"
    client = bigquery.Client(project=project)
    pdf = _to_pandas(df)
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        create_disposition="CREATE_IF_NEEDED",
        autodetect=True,
    )
    job = client.load_table_from_dataframe(pdf, table_id, job_config=job_config)
    job.result()

    rows_written = len(pdf)
    logger.info(f"Wrote {rows_written} quarantined rows to {table_id}")
    return {"target": table_id, "rows_written": rows_written, "format": "bigquery"}


def _write_quarantine_table_iceberg(df: Any, contract, table_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Write quarantined records to an Apache Iceberg table via pyiceberg.

    Requires ``pyiceberg`` and ``pyarrow``.  The catalog is resolved from
    metadata (``iceberg_catalog_name``, ``iceberg_catalog_uri``) or
    environment variables (``ICEBERG_CATALOG_NAME``, ``ICEBERG_CATALOG_URI``).

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract instance.
        table_name: Fully qualified Iceberg table identifier (e.g. ``db.quarantine_orders``).
        metadata: Contract metadata.

    Returns:
        Metadata about the write.
    """
    try:
        from pyiceberg.catalog import load_catalog
        import pyarrow as pa
    except ImportError as exc:
        raise ImportError(
            "Iceberg quarantine backend requires pyiceberg and pyarrow: pip install pyiceberg pyarrow"
        ) from exc

    catalog_name = metadata.get("iceberg_catalog_name") or os.getenv("ICEBERG_CATALOG_NAME", "default")
    catalog_props = {}
    catalog_uri = metadata.get("iceberg_catalog_uri") or os.getenv("ICEBERG_CATALOG_URI")
    if catalog_uri:
        catalog_props["uri"] = catalog_uri
    catalog_warehouse = metadata.get("iceberg_catalog_warehouse") or os.getenv("ICEBERG_CATALOG_WAREHOUSE")
    if catalog_warehouse:
        catalog_props["warehouse"] = catalog_warehouse

    catalog = load_catalog(catalog_name, **catalog_props)

    # Convert to Arrow table
    if hasattr(df, "to_arrow"):
        # Polars DataFrame
        collected = df.collect() if hasattr(df, "collect") else df
        arrow_table = collected.to_arrow()
    elif hasattr(df, "to_pandas"):
        import pyarrow as pa

        arrow_table = pa.Table.from_pandas(df.to_pandas())
    else:
        import pyarrow as pa

        arrow_table = pa.Table.from_pandas(_to_pandas(df))

    rows_written = arrow_table.num_rows

    # Parse namespace and table
    parts = table_name.split(".")
    if len(parts) >= 2:
        namespace = tuple(parts[:-1])
        tbl_name = parts[-1]
    else:
        namespace = ("default",)
        tbl_name = table_name

    try:
        iceberg_table = catalog.load_table(f"{'.'.join(namespace)}.{tbl_name}")
    except Exception:
        # Table doesn't exist — create it
        iceberg_table = catalog.create_table(
            f"{'.'.join(namespace)}.{tbl_name}",
            schema=arrow_table.schema,
        )

    iceberg_table.append(arrow_table)

    logger.info(f"Wrote {rows_written} quarantined rows to Iceberg table {table_name}")
    return {"target": table_name, "rows_written": rows_written, "format": "iceberg"}


# ── Lineage stamping ──


def _stamp_quarantine_lineage(
    df: Any,
    contract,
    *,
    run_id: Optional[str] = None,
) -> Any:
    """
    Inject _lakelogic_* lineage columns into the quarantine DataFrame.

    This ensures every quarantined record can be traced back to the
    pipeline run, contract, domain, and system that produced it.

    Supports Spark, Polars, and Pandas DataFrames.
    """
    now_iso = datetime.now(timezone.utc).isoformat()
    rid = run_id or str(uuid.uuid4())

    # Extract lineage config from contract metadata
    metadata = getattr(contract, "metadata", None) or {}
    lineage_cfg = metadata.get("lineage") or {}

    # Resolve column names from lineage config or use defaults
    col_run_id = lineage_cfg.get("run_id_column_name", "_lakelogic_run_id")
    col_processed_at = lineage_cfg.get("timestamp_column_name", "_lakelogic_processed_at")
    col_source = lineage_cfg.get("source_column_name", "_lakelogic_source")
    col_contract = lineage_cfg.get("contract_name_column_name", "_lakelogic_contract_name")
    col_domain = lineage_cfg.get("domain_column_name", "_lakelogic_domain")
    col_system = lineage_cfg.get("system_column_name", "_lakelogic_system")

    # Resolve values
    contract_name = ""
    if hasattr(contract, "info") and contract.info:
        contract_name = getattr(contract.info, "title", "") or ""
    if not contract_name:
        contract_name = getattr(contract, "dataset", "") or ""

    domain_name = metadata.get("domain", "")
    system_name = metadata.get("system", "")
    source_path = ""
    if hasattr(contract, "source") and contract.source:
        source_path = getattr(contract.source, "path", "") or ""

    lineage_values = {
        col_run_id: rid,
        col_processed_at: now_iso,
        col_source: str(source_path),
        col_contract: contract_name,
        col_domain: domain_name,
        col_system: system_name,
    }

    # Use the unified lineage injector which correctly sorts all _lakelogic_*
    # columns (including errors and categories) to the far right of the schema.
    try:
        from lakelogic.core.lineage import add_columns

        # Determine engine name for add_columns
        engine_name = "pandas"
        if hasattr(df, "sparkSession"):
            engine_name = "spark"
        elif _is_polars_frame(df):
            engine_name = "polars"
        elif hasattr(df, "connection") or type(df).__name__ == "DuckDBPyRelation":
            engine_name = "duckdb"

        return add_columns(df, lineage_values, engine_name=engine_name)
    except Exception as e:
        logger.warning(f"Failed to stamp quarantine lineage: {e}")
        return df


ERROR_TEXT_COLUMN = "_lakelogic_error_text"
_ERROR_TEXT_SEPARATOR = "; "


def add_error_text(df: Any, errors_column: str = "_lakelogic_errors") -> Any:
    """Add ``_lakelogic_error_text``: the row's rejection reasons joined into one string.

    ``_lakelogic_errors`` is a list (a row can fail several rules). Readers that cannot see list
    columns -- Fabric's SQL endpoint, and so every Power BI report on a lakehouse -- showed no
    reason at all (Tagus Air, 2026-11-16). The list stays the authority; this is a readable copy.
    A frame without the errors column, or of an unknown kind, is returned unchanged.
    """
    try:
        cols = list(df.columns) if hasattr(df, "columns") else []
    except Exception:
        return df
    if errors_column not in cols or ERROR_TEXT_COLUMN in cols:
        return df
    try:
        if hasattr(df, "sparkSession"):
            from pyspark.sql import functions as F
            from pyspark.sql.types import ArrayType

            dtype = df.schema[errors_column].dataType
            src = F.col(errors_column)
            text = F.concat_ws(_ERROR_TEXT_SEPARATOR, src) if isinstance(dtype, ArrayType) else src.cast("string")
            return df.withColumn(ERROR_TEXT_COLUMN, text)
        if _is_polars_frame(df):
            import polars as pl

            dtype = df.collect_schema()[errors_column] if hasattr(df, "collect_schema") else df.schema[errors_column]
            src = pl.col(errors_column)
            text = src.list.join(_ERROR_TEXT_SEPARATOR) if isinstance(dtype, pl.List) else src.cast(pl.Utf8)
            return df.with_columns(text.alias(ERROR_TEXT_COLUMN))
        if type(df).__name__ == "DataFrame" and hasattr(df, "assign"):  # pandas

            def _join(v):
                if v is None:
                    return None
                if isinstance(v, (list, tuple)) or type(v).__name__ == "ndarray":
                    return _ERROR_TEXT_SEPARATOR.join(str(x) for x in v if x is not None)
                return str(v)

            import pandas as pd

            # An object Series built from the list, not `.map`: pandas 3 infers a string dtype
            # from `.map` and turns a row with no errors (None) into NaN.
            values = [_join(v) for v in df[errors_column].tolist()]
            return df.assign(**{ERROR_TEXT_COLUMN: pd.Series(values, index=df.index, dtype=object)})
    except Exception as exc:  # never lose quarantine rows over a convenience column
        logger.warning(f"Could not add {ERROR_TEXT_COLUMN}: {exc}")
    return df


# ──
def quarantine_dlt_config(q: Any) -> Dict[str, Any]:
    """The ``dlt_*`` settings of a quarantine block, declared or extra.

    OLC 0.33 DECLARES ``dlt_destination`` / ``dlt_credentials`` / ``dlt_dataset_name`` /
    ``dlt_pipeline_name`` on quarantine; before, they were extras. Reading only ``model_extra``
    lost the destination the moment they were declared (2026-11-18)."""
    out = {k: v for k, v in dict(getattr(q, "model_extra", None) or {}).items() if k.startswith("dlt_")}
    for key in ("dlt_destination", "dlt_credentials", "dlt_dataset_name", "dlt_pipeline_name"):
        value = getattr(q, key, None)
        if value is not None:
            out[key] = value
    return out


def writes_to_database(q: Any) -> bool:
    """True when quarantine goes to a database - through dlt (``format: dlt``) or the native
    writer (``format: database``) - so no path is needed."""
    return q is not None and str(getattr(q, "format", None) or "").lower() in ("dlt", "database")


def has_destination(q: Any) -> bool:
    """Whether quarantined rows have somewhere to go: a path/table ``target``, or a database.
    The ONE check the processor uses before saving or warning that rows were discarded."""
    return q is not None and bool(getattr(q, "target", None) or writes_to_database(q))


def _write_quarantine_dlt(df: Any, contract) -> Dict[str, Any]:
    """Quarantine to a database through the one dlt writer (dlt_sink): secret references
    resolved, passwords scrubbed from errors. Table = ``quarantine.table``, else ``dlt_dataset_name``."""
    import pyarrow as pa

    from lakelogic.core.dlt_sink import write_dlt

    q = contract.quarantine
    dlt_config = quarantine_dlt_config(q)
    dlt_config.setdefault("dlt_dataset_name", "quarantine")
    # Table = quarantine.table, else the dataset name - the default existing contracts write to.
    q_table_name = getattr(q, "table", None) or dlt_config["dlt_dataset_name"]
    dlt_config.setdefault("dlt_pipeline_name", f"lakelogic_{q_table_name}_quarantine")
    if isinstance(df, pa.Table) or hasattr(df, "to_arrow"):
        frame = df
    elif hasattr(df, "to_pandas"):
        frame = df.to_pandas()
    else:
        frame = _to_pandas(df)
    written = write_dlt(frame, table_name=q_table_name, config=dlt_config, strategy="append", require_credentials=False)
    logger.info(f"Wrote {written['rows_written']} quarantined rows via dlt to {written['target']}")
    return {k: written[k] for k in ("target", "rows_written", "format", "dlt_destination")}


def _forget_earlier_batch(df: Any, target_file: Any, fmt: str, batch_key: str) -> Any:
    """Stamp ``_lakelogic_batch_key`` on the rejects and remove rows an earlier write of the
    same batch left in a Delta table or a parquet/csv file. Returns the stamped frame."""
    import polars as pl

    from lakelogic.core.db_writer import BATCH_KEY_COLUMN, ROW_KEYS, _keys_to_replace
    from lakelogic.core.materialization import _is_remote_path, _build_storage_options

    df = df.collect() if hasattr(df, "collect") and not isinstance(df, pl.DataFrame) else df
    if batch_key != ROW_KEYS:  # per-row keys arrive already stamped
        df = df.with_columns(pl.lit(batch_key).alias(BATCH_KEY_COLUMN))
    keys = _keys_to_replace(df, batch_key)
    if not keys:
        return df
    remote = _is_remote_path(target_file)
    opts = _build_storage_options(None) if remote else None
    try:
        if fmt == "delta":
            from deltalake import DeltaTable

            try:
                table = DeltaTable(str(target_file), storage_options=opts)
            except Exception:  # noqa: BLE001 - no table yet: nothing to forget
                return df
            if BATCH_KEY_COLUMN in [f.name for f in table.schema().fields]:
                for i in range(0, len(keys), 500):
                    listed = ", ".join("'" + k.replace("'", "''") + "'" for k in keys[i : i + 500])
                    table.delete(f"{BATCH_KEY_COLUMN} IN ({listed})")
            return df
        if not remote and not Path(str(target_file)).exists():
            return df
        read = pl.read_csv if fmt == "csv" else pl.read_parquet
        existing = read(str(target_file), **({"storage_options": opts} if remote else {}))
        if BATCH_KEY_COLUMN in existing.columns:
            key = pl.col(BATCH_KEY_COLUMN)
            kept = existing.filter(key.is_null() | ~key.cast(pl.String).is_in(keys))
            if kept.height != existing.height:
                from lakelogic.core.materialization import _write_frame

                _write_frame(kept, target_file, fmt)
    except Exception as exc:  # noqa: BLE001 - never lose rejects over the clean-up
        logger.warning(f"Could not remove the earlier copy of this batch's rejects: {exc}")
    return df


def materialize_quarantine(
    df: Any,
    contract,
    target_path: Optional[Path] = None,
    *,
    output_format: Optional[str] = None,
    engine_name: Optional[str] = None,
    quarantine_mode: Optional[str] = None,
    batch_key: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Materialize quarantined records to the quarantine target.

    Args:
        df: Engine dataframe for quarantined data.
        contract: DataContract with quarantine settings.
        target_path: Optional override target path.
        output_format: Optional override output format.
        engine_name: Engine name for backend defaults.
        quarantine_mode: Runtime mode — "path" (file target), "table" (shared table).
            Defaults to "path". When "table", uses quarantine.table instead of quarantine.target.

    Returns:
        Metadata about the write.
    """
    if contract is None or contract.quarantine is None:
        return {}

    # Stamp lineage columns onto the quarantine DataFrame so every bad
    # record can be traced back to the pipeline run that produced it.
    # SKIP if lineage was already injected by the processor's inject_lineage()
    # (indicated by the presence of _lakelogic_run_id or equivalent column).
    _already_stamped = False
    _df_cols = df.columns if hasattr(df, "columns") else []
    lineage_cfg = getattr(contract, "lineage", None)
    _run_id_col = (
        getattr(lineage_cfg, "run_id_column_name", "_lakelogic_run_id") if lineage_cfg else "_lakelogic_run_id"
    )
    if _run_id_col in _df_cols:
        _already_stamped = True
    if not _already_stamped:
        df = _stamp_quarantine_lineage(df, contract)
    df = add_error_text(df)

    # ── Empty row guard (skip writing altogether to avoid writer crashes) ──
    try:
        from lakelogic.core.materialization import _row_count

        _rc = _row_count(df)
        if _rc is None and hasattr(df, "collect"):
            _rc = int(df.collect().height)

        if _rc == 0:
            logger.info("Quarantine materialization skipped: 0 bad rows.")
            _qtarget = contract.quarantine.target if contract.quarantine else "quarantine"
            return {
                "target": str(target_path or _qtarget),
                "rows_written": 0,
                "format": output_format or "unknown",
            }
    except Exception:
        pass

    mode = (quarantine_mode or "path").lower().strip()
    q = contract.quarantine

    # ── Table mode: route to quarantine.table via table backend ──
    if mode == "table":
        table_name = getattr(q, "table", None)
        if not table_name:
            logger.warning("quarantine_mode='table' but no quarantine.table defined — falling back to path")
            mode = "path"
        else:
            return _write_quarantine_table(
                df,
                contract,
                table_name,
                engine_name=engine_name,
            )

    # ── Database (format: dlt): no path, the destination is the dlt_* settings ──
    # Checked BEFORE the target requirement: a database quarantine has no path, and requiring
    # one discarded every reject (fresh-agent test, 2026-11-18).
    if writes_to_database(q) and output_format in (None, "dlt", "database"):
        if str(getattr(q, "format", "")).lower() == "database":
            # Native writer (db_writer): always append, one transaction, rows carry their reasons.
            from lakelogic.core.db_writer import write_database

            dataset = contract.dataset or (getattr(contract.info, "table_name", None) if contract.info else None)
            return write_database(
                df,
                q,
                strategy="append",
                batch_key=batch_key,
                default_table=f"quarantine.quarantine_{dataset or 'data'}",
                non_finite="null",
            )  # a NaN-rejecting rule's rows must still be kept
        return _write_quarantine_dlt(df, contract)

    # ── Path mode (default): write to quarantine.target ──
    if not q.target:
        return {}

    # Quarantine target is a STORAGE path — fully resolved by the registry
    # from {quarantine_root}/{domain}/{system} placeholders. Don't anchor it
    # on the contract YAML's directory.
    raw_target = str(target_path or contract.quarantine.target)

    # Guard: reject unresolved or invalid targets — quarantine data loss is
    # a data integrity issue, so we fail hard rather than silently skipping.
    if not raw_target or raw_target == "None" or "{" in raw_target:
        raise ValueError(
            f"Quarantine target not fully resolved: '{raw_target}'. "
            f"Check that quarantine.target template variables (e.g. {{quarantine_path}}) "
            f"are defined in _system.yaml storage and environments."
        )

    _local_table = False
    if raw_target.startswith("table:") and engine_name != "spark":
        from lakelogic.engines.catalog_resolver import local_table_path

        # A local run (LAKELOGIC_TABLE_ROOT) keeps the quarantine table as a Delta folder under
        # the root, beside the tables it rejects rows from; with no root this is None.
        _local = local_table_path(raw_target)
        if _local:
            raw_target, _local_table = _local, True
            output_format = output_format or "delta"
    if raw_target.startswith("table:"):
        table_name = raw_target[len("table:") :]
        return _write_quarantine_table(
            df,
            contract,
            table_name,
            engine_name=engine_name,
        )

    from lakelogic.core.materialization import URIPath

    if raw_target.startswith("table:") or "://" in raw_target:
        quarantine_target = URIPath(raw_target)
    else:
        quarantine_target = _resolve_path(raw_target, None)

    metadata = contract.metadata or {}

    # ── Format resolution (precedence: arg → quarantine.format → metadata → materialization.format → extension → default) ──  # noqa: E501
    q = contract.quarantine
    _mat_format = None
    if contract.materialization:
        _mat_format = getattr(contract.materialization, "format", None)
    # Iceberg is written through a catalog, never to a bare path, so a path quarantine does not
    # inherit it from the table: it is Delta. Inheriting it made every quarantine write fail
    # beside an Iceberg table (2026-11-02). An explicit quarantine format still wins.
    if str(_mat_format or "").lower() == "iceberg" and not str(q.target).startswith("table:"):
        _mat_format = "delta"
    explicit_format = output_format or getattr(q, "format", None) or metadata.get("quarantine_format") or _mat_format
    resolved_format = str(explicit_format).lower() if explicit_format else None

    # ── Write-mode resolution (quarantine.write_mode → metadata → default append) ──
    write_mode = (getattr(q, "write_mode", None) or metadata.get("quarantine_table_mode") or "append").lower()

    # ── Resolve target path / extension ──────────────────────────────────────
    is_cloud = any(raw_target.startswith(p) for p in ("abfss://", "abfs://", "s3://", "s3a://", "gs://", "gcs://"))

    target_file = quarantine_target

    # Auto-append dataset name to the path to ensure table isolation
    dataset_name = contract.dataset or (getattr(contract.info, "table_name", None) if contract.info else None)
    if dataset_name and not raw_target.startswith("table:") and not _local_table:
        _target_str = str(target_file).replace("\\", "/")
        if not _target_str.endswith(dataset_name):
            target_file = target_file / dataset_name

    if target_file.suffix == "":
        resolved_format = resolved_format or "parquet"
        if resolved_format == "delta":
            # Delta is a directory — keep path as-is (no suffix)
            pass
        else:
            target_file = target_file.with_suffix(f".{resolved_format}")
    else:
        if resolved_format is None:
            resolved_format = target_file.suffix.lstrip(".").lower()

    if not is_cloud:
        target_file.parent.mkdir(parents=True, exist_ok=True)

    resolved_format = resolved_format or "parquet"

    # ── Spark engine ──────────────────────────────────────────────────────────
    if engine_name == "spark" and hasattr(df, "write"):
        spark_formats = {"parquet", "csv", "json", "delta", "iceberg"}
        if resolved_format in spark_formats:
            spark_write_mode = metadata.get("quarantine_table_mode") or write_mode
            writer = df.write.format(resolved_format).mode(spark_write_mode)
            if resolved_format in ["csv", "json"]:
                writer = writer.option("header", "true")
            elif resolved_format in ["delta", "iceberg"]:
                writer = writer.option("mergeSchema", "true")
            writer.save(str(target_file))
            rows_written = int(df.count())
            logger.info(
                f"Wrote {rows_written} quarantined rows to {target_file} ({resolved_format}, mode={spark_write_mode})"
            )
            return {
                "target": str(target_file),
                "rows_written": rows_written,
                "format": resolved_format,
                "write_mode": spark_write_mode,
            }

    if not _frame_has_columns(df):
        logger.info("Quarantine materialization skipped: dataframe has no columns.")
        return {
            "target": str(target_file),
            "rows_written": 0,
            "format": resolved_format,
        }

    # ── Table backends (duckdb / sqlite) ──────────────────────────────────────
    # Mirrors the run_log "backend as format" UX: setting `quarantine.format:
    # duckdb` in _system.yaml routes here instead of erroring at the file-format
    # dispatch below. The target path is reused as the duckdb/sqlite file
    # directory; a default table name `quarantine_rows` is created.
    if resolved_format in ("duckdb", "sqlite") and batch_key and write_mode == "append" and _is_polars_frame(df):
        import polars as _pl

        from lakelogic.core.db_writer import BATCH_KEY_COLUMN as _BK, ROW_KEYS as _RK

        df = df.collect() if hasattr(df, "collect") and not isinstance(df, _pl.DataFrame) else df
        if batch_key != _RK:
            df = df.with_columns(_pl.lit(batch_key).alias(_BK))
    if resolved_format in ("duckdb", "sqlite"):
        try:
            from pathlib import Path as _P

            backend_name = resolved_format
            dir_path = _P(str(quarantine_target))
            dir_path.mkdir(parents=True, exist_ok=True)
            db_file = "quarantine.duckdb" if backend_name == "duckdb" else "quarantine.sqlite"
            db_path = dir_path / db_file
            # Per-dataset table so multiple contracts don't collide.
            tbl_name = (dataset_name or "quarantine_rows").replace("-", "_")

            _table_metadata = dict(metadata or {})
            _table_metadata["quarantine_table_backend"] = backend_name
            _table_metadata["quarantine_table_database"] = str(db_path)
            _table_metadata["quarantine_table_mode"] = write_mode

            if backend_name == "duckdb":
                return _write_quarantine_table_duckdb(df, contract, tbl_name, _table_metadata)
            else:
                return _write_quarantine_table_sqlite(df, contract, tbl_name, _table_metadata)
        except Exception as exc:
            raise ValueError(f"{resolved_format} quarantine backend failed: {exc}") from exc

    # ── Re-runs: a batch's rejects replace its own earlier rejects ──────────
    # The database quarantine already did this; files and Delta appended the same rejects on
    # every re-run (SYM0042: 13, 26, 39 rows; 2026-11-19).
    if batch_key and write_mode == "append" and _is_polars_frame(df) and resolved_format in ("delta", "csv", "parquet"):
        df = _forget_earlier_batch(df, target_file, resolved_format, batch_key)

    # ── Delta format (Polars / DuckDB via deltalake) ──────────────────────────
    if resolved_format == "delta":
        try:
            from deltalake.writer import write_deltalake

            def _safe_write_deltalake(path, data, **kwargs):
                if hasattr(data, "__len__") and len(data) == 0:
                    kwargs.pop("schema_mode", None)
                    kwargs.pop("engine", None)

                import inspect

                sig = inspect.signature(write_deltalake)
                if "engine" in sig.parameters and kwargs.get("schema_mode") == "merge":
                    kwargs["engine"] = "rust"
                elif "engine" not in sig.parameters and "engine" in kwargs:
                    del kwargs["engine"]
                return write_deltalake(path, data, **kwargs)

        except ImportError as exc:
            raise ImportError("Delta quarantine format requires the deltalake package: pip install deltalake") from exc

        delta_path = str(target_file)
        delta_write_mode = "overwrite" if write_mode == "overwrite" else "append"

        if hasattr(df, "write") and not _is_polars_frame(df):
            # Spark DataFrame passed
            df.write.format("delta").mode(delta_write_mode).save(delta_path)
            rows_written = int(df.count())
        else:
            if _is_polars_frame(df):
                collected = df.collect() if hasattr(df, "collect") else df
                arrow_data = collected.to_arrow()
                rows_written = collected.height
            else:
                pdf = _to_pandas(df)
                import pyarrow as pa

                arrow_data = pa.Table.from_pandas(pdf)
                rows_written = len(pdf)

            # ── Align Arrow schema to existing Delta table schema ──────────
            # Quarantine tables may have been written by a different engine
            # (e.g. DuckDB → Polars switch), causing type divergence.
            # We rebuild the Arrow table to EXACTLY match the Delta schema,
            # casting columns where possible and null-filling the rest.
            try:
                from deltalake import DeltaTable as _DT
                from lakelogic.core.materialization import _build_storage_options, _is_remote_path, _get_pyarrow_schema
                import pyarrow as pa

                _dt_opts = _build_storage_options() if _is_remote_path(delta_path) else None
                _existing_dt = _DT(delta_path, storage_options=_dt_opts)
                # Use the robust helper to extract a native PyArrow Schema
                delta_schema = _get_pyarrow_schema(_existing_dt)

                # Case-insensitive lookup: incoming column name → index
                incoming_by_name = {f.name.lower(): i for i, f in enumerate(arrow_data.schema)}

                result_columns = []
                result_fields = []
                cast_count = 0

                # Phase 1: Emit all Delta-schema columns in Delta order
                for delta_field in delta_schema:
                    key = delta_field.name.lower()
                    if key in incoming_by_name:
                        idx = incoming_by_name[key]
                        col = arrow_data.column(idx)

                        if col.type == delta_field.type:
                            result_columns.append(col)
                            result_fields.append(delta_field)
                        else:
                            # Cast incoming column to Delta type
                            try:
                                is_str = pa.types.is_string(col.type) or pa.types.is_large_string(col.type)
                                tgt_type = delta_field.type

                                # Handle string -> numeric cast by coercing errors to Null
                                if is_str and (pa.types.is_integer(tgt_type) or pa.types.is_floating(tgt_type)):
                                    import pandas as pd

                                    pd_series = col.to_pandas()
                                    pd_num = pd.to_numeric(pd_series, errors="coerce").astype(
                                        "Int64" if pa.types.is_integer(tgt_type) else "Float64"
                                    )
                                    casted = pa.array(pd_num, type=tgt_type)

                                # Handle string -> timestamp cast
                                elif is_str and pa.types.is_timestamp(tgt_type):
                                    import pandas as pd

                                    pd_series = col.to_pandas()
                                    pd_ts = pd.to_datetime(pd_series, errors="coerce", utc=True)
                                    if getattr(tgt_type, "tz", None) is None:
                                        pd_ts = pd_ts.dt.tz_localize(None)
                                    casted = pa.array(pd_ts, type=tgt_type)

                                # Handle string -> date cast
                                elif is_str and pa.types.is_date(tgt_type):
                                    import pandas as pd

                                    pd_series = col.to_pandas()
                                    pd_dt = pd.to_datetime(pd_series, errors="coerce").dt.date
                                    casted = pa.array(pd_dt, type=tgt_type)

                                else:
                                    # Standard strict casting (e.g. int -> string, or string -> string)
                                    casted = col.cast(tgt_type)

                                result_columns.append(casted)
                                result_fields.append(delta_field)
                                cast_count += 1
                            except Exception:
                                # Cast failed — null-fill with the Delta type
                                logger.debug(
                                    f"Quarantine: casting '{delta_field.name}' "
                                    f"({col.type} -> {delta_field.type}) failed, null-filling"
                                )
                                result_columns.append(pa.nulls(len(arrow_data), type=delta_field.type))
                                result_fields.append(delta_field)
                                cast_count += 1
                    else:
                        # Column in Delta but not in incoming — null-fill
                        result_columns.append(pa.nulls(len(arrow_data), type=delta_field.type))
                        result_fields.append(delta_field)

                # Phase 2: Append any NEW columns (not in Delta schema)
                delta_names_lower = {f.name.lower() for f in delta_schema}
                for i, field in enumerate(arrow_data.schema):
                    if field.name.lower() not in delta_names_lower:
                        result_columns.append(arrow_data.column(i))
                        result_fields.append(field)

                arrow_data = pa.table(result_columns, schema=pa.schema(result_fields))

                if cast_count > 0:
                    logger.info(f"Aligned {cast_count} quarantine column(s) to match existing Delta table schema")

            except Exception as e:
                err_str = str(e).lower()
                # All flavors of "target dir not yet on disk" — common right
                # after a reset wipes the per-contract quarantine path.
                _missing_markers = (
                    "no log files",
                    "doesn't exist",
                    "invalid table location",
                    "no such file",
                    "the system cannot find the file",  # Windows
                    "kind: notfound",  # delta-rs OS error
                )
                if any(m in err_str for m in _missing_markers):
                    logger.debug(f"Quarantine table does not exist yet at {delta_path}. Skipping alignment.")
                else:
                    logger.warning(f"Quarantine schema alignment failed: {e}")

            _safe_write_deltalake(
                delta_path,
                arrow_data,
                mode=delta_write_mode,
                schema_mode="merge",
            )

        logger.info(f"Wrote {rows_written} quarantined rows to {delta_path} (mode={delta_write_mode})")
        return {
            "target": delta_path,
            "rows_written": rows_written,
            "format": "delta",
            "write_mode": delta_write_mode,
        }

    # ── Iceberg format (Polars / DuckDB via pyiceberg) ────────────────────────
    if resolved_format == "iceberg":
        try:
            from pyiceberg.catalog import load_catalog
            import pyarrow as pa
        except ImportError as exc:
            raise ImportError(
                "Iceberg quarantine format requires pyiceberg and pyarrow: pip install pyiceberg pyarrow"
            ) from exc

        metadata = contract.metadata or {}
        catalog_name = metadata.get("iceberg_catalog_name") or os.getenv("ICEBERG_CATALOG_NAME", "default")
        catalog_props = {}
        catalog_uri = metadata.get("iceberg_catalog_uri") or os.getenv("ICEBERG_CATALOG_URI")
        if catalog_uri:
            catalog_props["uri"] = catalog_uri
        catalog_warehouse = metadata.get("iceberg_catalog_warehouse") or os.getenv("ICEBERG_CATALOG_WAREHOUSE")
        if catalog_warehouse:
            catalog_props["warehouse"] = catalog_warehouse

        catalog = load_catalog(catalog_name, **catalog_props)

        # Convert to Arrow
        if _is_polars_frame(df):
            collected = df.collect() if hasattr(df, "collect") else df
            arrow_table = collected.to_arrow()
            rows_written = collected.height
        else:
            pdf = _to_pandas(df)
            arrow_table = pa.Table.from_pandas(pdf)
            rows_written = len(pdf)

        # Parse table identifier from target path
        ice_table_id = str(target_file).replace("/", ".").replace("\\", ".")
        # Strip leading dots and normalize
        ice_table_id = ice_table_id.strip(".")

        try:
            iceberg_table = catalog.load_table(ice_table_id)
        except Exception:
            iceberg_table = catalog.create_table(ice_table_id, schema=arrow_table.schema)

        iceberg_table.append(arrow_table)

        logger.info(f"Wrote {rows_written} quarantined rows to Iceberg table {ice_table_id}")
        return {
            "target": ice_table_id,
            "rows_written": rows_written,
            "format": "iceberg",
            "write_mode": write_mode,
        }

    # ── dlt format ────────────────────────────────────────────────────────
    # This branch must run BEFORE the csv/parquet allowlist below; previously
    # it sat after and was therefore dead code (the allowlist always raised
    # 'Unsupported quarantine format dlt' first).
    if resolved_format == "dlt":
        return _write_quarantine_dlt(df, contract)

    # ── File formats: csv / parquet ───────────────────────────────────────────
    if resolved_format not in ["csv", "parquet"]:
        raise ValueError(
            f"Unsupported quarantine format '{resolved_format}'. "
            "Supported: parquet, csv, duckdb, sqlite, delta (requires deltalake), "
            "iceberg (requires pyiceberg), dlt (requires dlt), "
            "or use Spark for json."
        )

    # Prefer native Polars writes to avoid pyarrow dependency.
    if _is_polars_frame(df):
        if write_mode == "overwrite" or not target_file.exists():
            _write_frame(df, target_file, resolved_format)
            rows_written = _row_count(df)
            if rows_written is None and hasattr(df, "collect"):
                try:
                    rows_written = int(df.collect().height)
                except Exception:
                    pass
        else:
            rows_written = _append_without_pandas(df, target_file, resolved_format)
        logger.info(
            f"Wrote {rows_written if rows_written is not None else '?'} "
            f"quarantined rows to {target_file} (mode={write_mode})"
        )
        return {
            "target": str(target_file),
            "rows_written": rows_written,
            "format": resolved_format,
            "write_mode": write_mode,
        }

    if not _pandas_available():
        if write_mode == "overwrite" or not target_file.exists():
            _write_frame(df, target_file, resolved_format)
            rows_written = _row_count(df)
        else:
            rows_written = _append_without_pandas(df, target_file, resolved_format)
        logger.info(
            f"Wrote {rows_written if rows_written is not None else '?'} "
            f"quarantined rows to {target_file} (mode={write_mode})"
        )
        return {
            "target": str(target_file),
            "rows_written": rows_written,
            "format": resolved_format,
            "write_mode": write_mode,
        }

    import pandas as pd

    pdf = _to_pandas(df)
    if write_mode == "overwrite" or not target_file.exists():
        _write_frame(pdf, target_file, resolved_format)
        rows_written = len(pdf)
    else:
        existing = _read_frame(target_file, resolved_format)
        combined = pd.concat([existing, pdf], ignore_index=True)
        _write_frame(combined, target_file, resolved_format)
        rows_written = len(combined)

    logger.info(f"Wrote {rows_written} quarantined rows to {target_file} (mode={write_mode})")
    return {
        "target": str(target_file),
        "rows_written": rows_written,
        "format": resolved_format,
        "write_mode": write_mode,
    }
