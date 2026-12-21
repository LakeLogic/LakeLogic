"""Durable evidence tables: ``lakelogic_erasure_evidence`` and ``lakelogic_retention_evidence``.

Written through the SAME configuration as the run log: the destination sits beside
``metadata.run_log_table`` (same backend, database, catalog and schema), and the table name
comes from :mod:`lakelogic.core.metadata_names`. Nothing is written unless a run-log
destination is configured — the same opt-in as the run log itself.

* identifier ``cat.schema.run_log`` → ``cat.schema.lakelogic_erasure_evidence``
* DuckDB directory-style ``./x/_logs`` → table ``lakelogic_erasure_evidence`` inside the
  run log's own ``.duckdb`` file in that directory
* Delta path ``abfss://.../_logs`` → sibling path ``.../lakelogic_erasure_evidence``
  (underscore-free: Spark/Hadoop hide ``_``-prefixed paths)

Supported backends: spark, delta, duckdb, sqlite. Others log a warning and write nothing.
Best-effort: a failed evidence write never fails the action it records.

Rows never carry a subject identifier or a PII value — only counts.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from loguru import logger

from lakelogic.core.metadata_names import metadata_table_name, resolve_local_file, sibling_table_name
from lakelogic.core.plain_values import plain_record
from lakelogic.core.types import arrow_type, ddl_type, spark_type_object
from lakelogic.engines.duckdb_version import first_row

#: Column name → contract type (resolved per backend by :mod:`lakelogic.core.types`).
EVIDENCE_COLUMNS: Dict[str, Dict[str, str]] = {
    "erasure_evidence": {
        "run_id": "string",
        "timestamp": "timestamp_tz",
        "profile": "string",
        "dataset": "string",
        "table_name": "string",
        "subject_count": "bigint",
        "rows_affected": "bigint",
        "reason": "string",
        "status": "string",
        "contract": "string",
        "contract_version": "string",
        "domain": "string",
        "system": "string",
    },
    "retention_evidence": {
        "run_id": "string",
        "timestamp": "timestamp_tz",
        "table_name": "string",
        "policy": "string",  # the retention window, e.g. "P7D"
        "cutoff": "timestamp_tz",
        "rows_expired": "bigint",
        # Added 2026-09-27: the outcome as one word (passed | breached | error | no_data) and the
        # check's own message. `policy` had been carrying both, emoji included.
        "status": "string",
        "detail": "string",
    },
    # Record matching: see lakelogic.core.match_tables for what each one is for.
    "match_runs": {
        "run_id": "string",
        "timestamp": "timestamp_tz",
        "match_name": "string",
        "contract": "string",
        "contract_version": "string",
        "domain": "string",
        "system": "string",
        "method": "string",
        "model": "string",
        "rules_version": "string",
        "accept_at": "double",
        "review_at": "double",
        "status": "string",
        "detail": "string",
        "records_read": "bigint",
        "records_matched": "bigint",
        "records_for_review": "bigint",
        "records_not_matched": "bigint",
        "records_not_compared": "bigint",
        "pairs_compared": "bigint",
        "pairs_matched": "bigint",
        "pairs_for_review": "bigint",
        "decisions_applied": "bigint",
        "ids_found": "bigint",
    },
    "match_evidence": {
        "row_id": "string",
        "run_id": "string",
        "timestamp": "timestamp_tz",
        "match_name": "string",
        "about": "string",  # pair | record
        "record_source": "string",
        "record_key": "string",
        "other_source": "string",
        "other_key": "string",
        "result": "string",  # matched | review | not_matched | not_compared | ended
        "score": "double",
        "reason": "string",
        "field_results": "string",  # JSON: field -> same | close | different ...; never a value
        "fingerprint": "string",
        "decision_id": "string",
        "rules_version": "string",
    },
    "match_decisions": {
        "decision_id": "string",
        "timestamp": "timestamp_tz",
        "match_name": "string",
        "record_source": "string",
        "record_key": "string",
        "other_source": "string",
        "other_key": "string",
        "decision": "string",  # same | different
        "reason": "string",
        "decided_by": "string",
        "score_seen": "double",
        "fingerprint": "string",
        "replaces": "string",
    },
    "match_members": {
        "row_id": "string",
        "run_id": "string",
        "timestamp": "timestamp_tz",
        "match_name": "string",
        "record_source": "string",
        "record_key": "string",
        "matched_id": "string",
        "previous_id": "string",
        "status": "string",  # present | gone (its table no longer has the record)
        # What the two ids are called in the data, so an erasure request that says
        # `resident_id = 42` finds the record from any system of the domain.
        "key_column": "string",
        "id_column": "string",
    },
}


def _looks_like_path(name: str) -> bool:
    return "/" in name or "\\" in name or name.startswith(".") or "://" in name


def resolve_evidence_target(kind: str, metadata: Dict[str, Any], engine_name: Optional[str] = None):
    """Return ``(backend, target, database)`` for ``kind``, or ``None`` when no run log is configured."""
    run_log_table = (metadata or {}).get("run_log_table")
    if not run_log_table or str(run_log_table) == "None" or "{" in str(run_log_table):
        return None
    run_log_table = str(run_log_table)
    backend = (metadata.get("run_log_backend") or "").lower()
    if not backend:
        backend = "spark" if engine_name == "spark" else "delta"

    if _looks_like_path(run_log_table):
        if backend == "duckdb":
            db = resolve_local_file("run_log", run_log_table, "duckdb")
            return backend, metadata_table_name(kind), str(db)
        parent = run_log_table.replace("\\", "/").rstrip("/").rsplit("/", 1)[0]
        return backend, f"{parent}/{metadata_table_name(kind, path_based=True)}", None

    parts = run_log_table.split(".")
    # Beside the run log, in the run log's own naming style: an estate whose run log is still
    # `lakelogic_run_log` keeps `_lakelogic_` evidence (one convention, history not split).
    parts[-1] = sibling_table_name(kind, run_log_table)
    database = None
    if backend == "duckdb":
        from lakelogic.core.metadata_names import default_local_db_path

        database = metadata.get("run_log_database") or default_local_db_path("run_log", "duckdb")
        parts = parts[-2:]  # DuckDB: schema.table (catalog parts ignored, as for the run log)
    elif backend == "sqlite":
        from lakelogic.core.metadata_names import default_local_db_path

        database = metadata.get("run_log_database") or default_local_db_path("run_log", "sqlite")
        parts = ["_".join(parts)] if len(parts) > 1 else parts
    return backend, ".".join(parts), database


def _coerce(rows: List[Dict[str, Any]], cols: Dict[str, str]) -> List[Dict[str, Any]]:
    out = []
    for r in rows:
        rec = {}
        for c, t in cols.items():
            v = r.get(c)
            if t == "timestamp_tz" and isinstance(v, str):
                v = datetime.fromisoformat(v)
            if t == "timestamp_tz" and isinstance(v, datetime) and v.tzinfo is None:
                v = v.replace(tzinfo=timezone.utc)
            if t == "bigint" and v is not None:
                v = int(v)
            rec[c] = v
        # Evidence is data: no icons in any persisted value.
        out.append(plain_record(rec))
    return out


def write_evidence_rows(
    kind: str,
    rows: List[Dict[str, Any]],
    metadata: Dict[str, Any],
    engine_name: Optional[str] = None,
    strict: bool = False,
) -> Optional[str]:
    """Append ``rows`` to the ``kind`` evidence table. Returns the target written, or None.

    ``strict`` raises instead of warning, for a table the next run depends on.
    """
    if not rows:
        return None
    cols = EVIDENCE_COLUMNS[kind]
    resolved = resolve_evidence_target(kind, metadata, engine_name)
    if resolved is None:
        return None
    backend, target, database = resolved
    records = _coerce(rows, cols)
    try:
        if backend == "duckdb":
            return _write_duckdb(target, database, records, cols)
        if backend == "sqlite":
            return _write_sqlite(target, database, records, cols)
        if backend == "delta":
            return _write_delta(target, records, cols)
        if backend == "spark":
            return _write_spark(target, records, cols)
        unsupported = (
            f"{metadata_table_name(kind)}: run-log backend '{backend}' is not supported for evidence "
            f"tables (spark, delta, duckdb, sqlite)."
        )
        if strict:
            raise ValueError(unsupported)
        logger.warning(f"{unsupported} The run-log row still records the action.")
        return None
    except Exception as exc:
        if strict:
            raise
        logger.warning(f"Failed to write {kind} to {target}: {exc}")
        return None


def delete_evidence_rows(
    kind: str, ids: List[str], metadata: Dict[str, Any], engine_name: Optional[str] = None, *, id_column: str
) -> int:
    """Delete matching rows by their own id (erasure and retention). Raises when it cannot: data
    someone asked to be removed must never be reported gone while it is still there."""
    resolved = resolve_evidence_target(kind, metadata, engine_name)
    if resolved is None or not ids:
        return 0
    backend, target, database = resolved
    if backend not in ("spark", "delta", "duckdb", "sqlite"):
        raise ValueError(f"{metadata_table_name(kind)}: run-log backend '{backend}' is not supported")
    for start in range(0, len(ids), 1000):
        listed = ", ".join("'" + str(i).replace("'", "''") + "'" for i in ids[start : start + 1000])
        where = f"{id_column} IN ({listed})"
        if backend == "spark":
            from pyspark.sql import SparkSession

            SparkSession.builder.getOrCreate().sql(f"DELETE FROM {target} WHERE {where}")
        elif backend == "delta":
            from deltalake import DeltaTable

            from lakelogic.core.run_log import _build_cloud_opts, _is_cloud_path

            options = _build_cloud_opts(target) if _is_cloud_path(target) else None
            DeltaTable(target, storage_options=options).delete(where)
        elif backend == "duckdb":
            from lakelogic.core.run_log import _duckdb_schema_ref
            from lakelogic.engines.duckdb_version import open_file

            con = open_file(database)
            try:
                schema, _, table = target.rpartition(".")
                name = f"{_duckdb_schema_ref(con, schema.split('.')[-1])}.{table}" if schema else target
                con.execute(f"DELETE FROM {name} WHERE {where}")
            finally:
                con.close()
        else:
            import sqlite3

            con = sqlite3.connect(str(database))
            try:
                con.execute(f"DELETE FROM {target} WHERE {where}")
                con.commit()
            finally:
                con.close()
    return len(ids)


def read_evidence_rows(
    kind: str, metadata: Dict[str, Any], engine_name: Optional[str] = None, *, match_name: Optional[str]
) -> List[Dict[str, Any]]:
    """Every row of a matching table for one match, or for all of them (``None``).
    A table nobody has written yet is empty; any other failure raises, because "could not read" must
    never look like "nothing there"."""
    resolved = resolve_evidence_target(kind, metadata, engine_name)
    if resolved is None:
        return []
    backend, target, database = resolved
    cols = list(EVIDENCE_COLUMNS[kind])
    if backend == "spark":
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        spark = SparkSession.builder.getOrCreate()
        if not spark.catalog.tableExists(target):
            return []
        found = spark.table(target).select(*cols)
        if match_name is not None:
            found = found.where(F.col("match_name") == match_name)
        found = found.collect()
        return [r.asDict() for r in found]
    if backend == "delta":
        from deltalake import DeltaTable

        from lakelogic.core.run_log import _build_cloud_opts, _is_cloud_path

        options = _build_cloud_opts(target) if _is_cloud_path(target) else None
        if not DeltaTable.is_deltatable(target, storage_options=options):
            return []
        import polars as pl

        frame = pl.from_arrow(DeltaTable(target, storage_options=options).to_pyarrow_table())
        if match_name is not None:
            frame = frame.filter(pl.col("match_name") == match_name)
        return frame.select(cols).to_dicts()
    if backend not in ("duckdb", "sqlite"):
        raise ValueError(
            f"{metadata_table_name(kind)}: run-log backend '{backend}' is not supported (spark, delta, duckdb, sqlite)"
        )
    if not Path(database).exists():
        return []
    sql = f"SELECT {', '.join(cols)} FROM {{}}" + (" WHERE match_name = ?" if match_name is not None else "")
    params = [match_name] if match_name is not None else []
    if backend == "sqlite":
        import sqlite3

        con = sqlite3.connect(str(database))
        try:
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name = ?", [target]).fetchone():
                return []
            return [dict(zip(cols, r)) for r in con.execute(sql.format(target), params).fetchall()]
        finally:
            con.close()
    from lakelogic.engines.duckdb_version import open_file

    con = open_file(database)
    try:
        schema, _, table = target.rpartition(".")
        if not first_row(
            con.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_name = ? AND table_schema = ?",
                [table, schema.split(".")[-1].strip('"') or "main"],
            )
        ):
            return []
        if schema:
            from lakelogic.core.run_log import _duckdb_schema_ref

            target = f"{_duckdb_schema_ref(con, schema.split('.')[-1])}.{table}"
        return [dict(zip(cols, r)) for r in con.execute(sql.format(target), params).fetchall()]
    finally:
        con.close()


def _write_duckdb(target: str, database: str, records, cols) -> str:
    from lakelogic.engines.duckdb_version import open_file

    db_path = Path(database)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = open_file(db_path)
    try:
        if "." in target:
            from lakelogic.core.run_log import _duckdb_schema_ref

            schema, _, table = target.rpartition(".")
            schema_ref = _duckdb_schema_ref(con, schema.split(".")[-1])
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_ref}")
            target = f"{schema_ref}.{table}"
        ddl = ", ".join(f"{c} {ddl_type(t, 'duckdb')}" for c, t in cols.items())
        con.execute(f"CREATE TABLE IF NOT EXISTS {target} ({ddl})")
        # A table created before a column was added gains it, so an older estate keeps writing.
        for c, t in cols.items():
            con.execute(f"ALTER TABLE {target} ADD COLUMN IF NOT EXISTS {c} {ddl_type(t, 'duckdb')}")
        if len(records) > 500:  # matching writes a row per record: one INSERT each took minutes
            con.register("_evidence_rows", _arrow_table(records, cols))
            con.execute(f"INSERT INTO {target} ({', '.join(cols)}) SELECT {', '.join(cols)} FROM _evidence_rows")
        else:
            ph = ", ".join(["?"] * len(cols))
            for rec in records:
                con.execute(f"INSERT INTO {target} ({', '.join(cols)}) VALUES ({ph})", [rec[c] for c in cols])
    finally:
        con.close()
    logger.info(f"Wrote {len(records)} evidence row(s) to DuckDB {db_path}:{target}")
    return f"{db_path}:{target}"


def _write_sqlite(target: str, database: str, records, cols) -> str:
    import sqlite3

    db_path = Path(database)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path))
    try:
        ddl = ", ".join(f"{c} {ddl_type(t, 'sqlite')}" for c, t in cols.items())
        con.execute(f"CREATE TABLE IF NOT EXISTS {target} ({ddl})")
        have = {row[1] for row in con.execute(f"PRAGMA table_info({target})")}
        for c, t in cols.items():
            if c not in have:
                con.execute(f"ALTER TABLE {target} ADD COLUMN {c} {ddl_type(t, 'sqlite')}")
        ph = ", ".join(["?"] * len(cols))
        for rec in records:
            vals = [rec[c].isoformat() if isinstance(rec[c], datetime) else rec[c] for c in cols]
            con.execute(f"INSERT INTO {target} ({', '.join(cols)}) VALUES ({ph})", vals)
        con.commit()
    finally:
        con.close()
    return f"{db_path}:{target}"


def _arrow_table(records, cols):
    import pyarrow as pa

    from lakelogic.core.ddl import _resolve_arrow_type

    def _arrow(t: str):
        typ = _resolve_arrow_type(t)
        # The registry says timestamp_tz is UTC-aware; keep the zone on the Arrow side too.
        if "tz=UTC" in arrow_type(t) and pa.types.is_timestamp(typ) and typ.tz is None:
            typ = pa.timestamp(typ.unit, tz="UTC")
        return typ

    schema = pa.schema([(c, _arrow(t)) for c, t in cols.items()])
    return pa.table([pa.array([r[c] for r in records], type=f.type) for c, f in zip(cols, schema)], schema=schema)


def _write_delta(target: str, records, cols) -> str:
    from deltalake import DeltaTable, write_deltalake

    from lakelogic.core.run_log import _build_cloud_opts, _is_cloud_path

    storage_options = _build_cloud_opts(target) if _is_cloud_path(target) else None
    try:
        DeltaTable(target, storage_options=storage_options)
        mode = "append"
    except Exception:
        mode = "overwrite"
    write_deltalake(
        target,
        _arrow_table(records, cols),
        mode=mode,
        storage_options=storage_options,
        schema_mode="merge" if mode == "append" else None,
    )
    return target


def _write_spark(target: str, records, cols) -> str:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructField, StructType

    spark = SparkSession.builder.getOrCreate()
    schema = StructType([StructField(c, spark_type_object(t), True) for c, t in cols.items()])
    parts = target.split(".")
    if len(parts) >= 2:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {'.'.join(parts[:-1])}")
    df = spark.createDataFrame([tuple(r[c] for c in cols) for r in records], schema=schema)
    # Several jobs of one domain (one per system) write the same evidence table at once. Letting
    # the first append create it raced: the losers failed with "table already exists" and the
    # evidence landed only on a job retry (2026-09-27, 3 of 4 marketing systems). Create it
    # explicitly first, tolerate losing that race, and retry the append on a concurrent write.
    ddl = ", ".join(f"`{c}` {schema[c].dataType.simpleString()}" for c in cols)
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({ddl}) USING DELTA")
    except Exception as exc:  # another writer created it between the check and the create
        if not _is_concurrency_conflict(exc):
            raise
    for attempt in range(_SPARK_APPEND_ATTEMPTS):
        try:
            df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)
            return target
        except Exception as exc:
            if attempt == _SPARK_APPEND_ATTEMPTS - 1 or not _is_concurrency_conflict(exc):
                raise
            time.sleep(0.5 * (2**attempt))
    return target


_SPARK_APPEND_ATTEMPTS = 5
_CONFLICT_MARKERS = (
    "already exists",
    "ALREADY_EXISTS",
    "ConcurrentAppend",
    "ConcurrentTransaction",
    "ConcurrentModification",
    "MetadataChanged",
    "ProtocolChanged",
    "DELTA_CONCURRENT",
    # Apache Iceberg's wording of the same lost race (AWS Glue, 2026-12-12).
    "Found conflicting",
    "concurrently modified",
    "CommitFailedException",
    "metadata location",
    "Table UUID does not match",
)


def _is_concurrency_conflict(exc: Exception) -> bool:
    """A lost race with another writer (retryable), as opposed to a real failure."""
    text = f"{type(exc).__name__}: {exc}"
    return any(m in text for m in _CONFLICT_MARKERS)
