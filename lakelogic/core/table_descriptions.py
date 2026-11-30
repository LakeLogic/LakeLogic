"""Write a contract's descriptions onto the Delta table it materialises (2026-11-30).

The contract's ``info.description`` becomes the table's description and each field's
``description`` becomes that column's comment, so the catalog (Fabric's table overview,
Databricks' Catalog Explorer, ``DESCRIBE``) shows what the contract says.

Before this module, only one path did it: a Spark write to a CATALOG table set column comments.
So nothing reached:
  - a table written BY PATH (every Fabric lakehouse table: ``abfss://.../Tables/...``),
  - a table created or written by delta-rs (DDL mode on a path, every non-Spark engine),
  - the table-level description, on any path,
  - an existing table whose contract descriptions changed later (``CREATE TABLE IF NOT EXISTS``
    skips it).

One rule for every path: compare what the table holds with what the contract says, and change
only what differs. A rerun with nothing changed makes no commit, and a description edited in the
contract reaches the table on its next create or write.

Best effort: a refused change is logged as a WARNING naming the table, never raised. A write
that succeeded must not fail because a comment could not be set.
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from loguru import logger

# Spark and Delta keep a column's comment under this schema-metadata key.
COMMENT_KEY = "comment"


def contract_descriptions(contract: Any) -> Tuple[Optional[str], Dict[str, str]]:
    """``(table description, {column: comment})`` the contract declares; blanks left out."""
    info = getattr(contract, "info", None)
    table_desc = _clean(getattr(info, "description", None)) if info is not None else None
    columns: Dict[str, str] = {}
    model = getattr(contract, "model", None)
    for field in getattr(model, "fields", None) or []:
        desc = _clean(getattr(field, "description", None))
        name = getattr(field, "name", None)
        if desc and name:
            columns[str(name)] = desc
    return table_desc, columns


def _clean(text: Any) -> Optional[str]:
    """One line, single-spaced: YAML folding leaves newlines a catalog shows as-is."""
    if text is None:
        return None
    out = " ".join(str(text).split())
    return out or None


def _sql_literal(text: str) -> str:
    """A Spark SQL string literal. Spark unescapes backslashes, so they are doubled first."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _quote_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


# ── Spark (catalog table or path) ─────────────────────────────────────────────


def apply_spark_descriptions(spark: Any, table_ref: str, contract: Any, *, label: Optional[str] = None) -> int:
    """Set the table description and column comments on a Delta table Spark can address.

    ``table_ref`` is a catalog name (``cat.schema.table``) or a path reference
    (``delta.`abfss://...```). Returns how many changes were applied.
    """
    table_desc, columns = contract_descriptions(contract)
    if not table_desc and not columns:
        return 0
    label = label or table_ref
    applied = 0

    try:
        schema = spark.table(table_ref).schema
    except Exception as exc:
        logger.warning(f"Could not read {label} to set its descriptions: {exc}")
        return 0
    current = {f.name: (f.metadata or {}).get(COMMENT_KEY) for f in schema.fields}

    for col, desc in columns.items():
        if col not in current or current[col] == desc:
            continue
        sql = f"ALTER TABLE {table_ref} ALTER COLUMN {_quote_ident(col)} COMMENT {_sql_literal(desc)}"
        try:
            spark.sql(sql)
            applied += 1
        except Exception as exc:
            logger.warning(f"Could not set the description of column {col} on {label}: {exc}")

    if table_desc and _spark_table_description(spark, table_ref) != table_desc:
        # `comment` is the property Delta stores as the table's description, by name or by path.
        sql = f"ALTER TABLE {table_ref} SET TBLPROPERTIES ('comment' = {_sql_literal(table_desc)})"
        try:
            spark.sql(sql)
            applied += 1
        except Exception as exc:
            logger.warning(f"Could not set the table description on {label}: {exc}")

    if applied:
        logger.info(f"Set {applied} description(s) on {label} from its contract")
    return applied


def _spark_table_description(spark: Any, table_ref: str) -> Optional[str]:
    """The table's comment, for Delta AND Iceberg (``DESCRIBE DETAIL`` is Delta-only, so on an
    Iceberg table it read as "none" and the description was re-set on every run)."""
    try:
        for row in spark.sql(f"DESCRIBE TABLE EXTENDED {table_ref}").collect():
            if str(row[0]).strip().lower() == "comment":
                return row[1] or None
    except Exception:
        pass
    return None


# ── delta-rs (path tables, non-Spark engines) ────────────────────────────────


def arrow_field_metadata(contract: Any) -> Dict[str, Dict[str, str]]:
    """``{column: {"comment": ...}}`` for building a new table's Arrow schema."""
    _, columns = contract_descriptions(contract)
    return {col: {COMMENT_KEY: desc} for col, desc in columns.items()}


def apply_deltars_descriptions(
    target: str,
    contract: Any,
    *,
    storage_options: Optional[Dict[str, str]] = None,
    label: Optional[str] = None,
) -> int:
    """Set the table description and column comments on a Delta table at a path, via delta-rs.

    Each change is its own commit, so only what differs is written. Returns the number applied.
    """
    table_desc, columns = contract_descriptions(contract)
    if not table_desc and not columns:
        return 0
    label = label or target
    try:
        from deltalake import DeltaTable

        dt = DeltaTable(target, storage_options=storage_options)
    except Exception as exc:
        logger.warning(f"Could not open {label} to set its descriptions: {exc}")
        return 0

    alter = getattr(dt, "alter", None)
    if alter is None or not hasattr(alter, "set_column_metadata"):
        logger.warning(f"This deltalake version cannot set descriptions; {label} keeps none.")
        return 0

    applied = 0
    try:
        current = {f.name: dict(f.metadata or {}).get(COMMENT_KEY) for f in dt.schema().fields}
    except Exception as exc:
        logger.warning(f"Could not read the schema of {label} to set its descriptions: {exc}")
        return 0

    for col, desc in columns.items():
        if col not in current or current[col] == desc:
            continue
        try:
            alter.set_column_metadata(col, {COMMENT_KEY: desc})
            applied += 1
        except Exception as exc:
            logger.warning(f"Could not set the description of column {col} on {label}: {exc}")

    if table_desc:
        try:
            existing = dt.metadata().description
        except Exception:
            existing = None
        if existing != table_desc:
            try:
                alter.set_table_description(table_desc)
                applied += 1
            except Exception as exc:
                logger.warning(f"Could not set the table description on {label}: {exc}")

    if applied:
        logger.info(f"Set {applied} description(s) on {label} from its contract")
    return applied
