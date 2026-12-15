"""BigQuery and Amazon Athena (the AWS Glue Data Catalog) for profiles and rule checks.

One executor per platform, for both jobs: the profile's aggregate queries and the rules of a
scheduled check. LakeLogic writes each query once, in DuckDB's words; the executor translates it, runs
it where the data lives, and gets back figures, never the table.

Each executor also answers what ``core.changes`` asks about a table: ``table_state``.
"""

from __future__ import annotations

import re
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Tuple

from lakelogic.core.profile import SqlExecutor

#: BigQuery refuses a query that would read more than this, instead of running it.
BIGQUERY_MAX_BYTES = 10 * 1024**3


def _parts(table: str, n: int, shape: str) -> List[str]:
    parts = table.replace('"', "").replace("`", "").split(".")
    if len(parts) != n or not all(parts):
        raise ValueError(f"Name the table as {shape}")
    return parts


def group_by_expression(tree: Any) -> None:
    """Athena and SQL Server do not know a select alias in GROUP BY: name the expression itself."""
    from sqlglot import exp

    for select in tree.find_all(exp.Select):
        group = select.args.get("group")
        if group is None:
            continue
        named = {s.alias: s.this for s in select.expressions if isinstance(s, exp.Alias)}
        for e in list(group.expressions):
            if isinstance(e, exp.Column) and not e.table and e.name in named:
                e.replace(named[e.name].copy())


class _Translated(SqlExecutor):
    """Queries arrive in DuckDB's words. ``verbatim`` holds the pieces only this platform can say."""

    dialect = ""

    def __init__(self) -> None:
        self._raw: Dict[str, str] = {}

    def verbatim(self, sql: str) -> str:
        """A name that stands for ``sql`` in a later query: put back, untouched, after translation."""
        name = next((k for k, v in self._raw.items() if v == sql), None) or f"_ll_raw_{len(self._raw)}"
        self._raw[name] = sql
        return name

    def translate(self, sql: str) -> str:
        from lakelogic.core.pattern_sql import read_rule

        tree = read_rule(sql)
        group_by_expression(tree)
        out = tree.sql(dialect=self.dialect)
        for name, raw in self._raw.items():
            out = re.sub(rf"[`\"]?\b{name}\b[`\"]?", lambda _m, raw=raw: raw, out)
        return out

    def aggregate_row(self, sql: str) -> Dict[str, Any]:
        names, rows = self.query(sql)
        if len(rows) != 1:
            raise ValueError(f"The query must return one row of figures; got {len(rows)}.")
        return dict(zip([n.lower() for n in names], rows[0]))

    def table_state(self, table: str) -> Optional[Dict[str, Any]]:  # pragma: no cover - interface
        raise NotImplementedError


# ── BigQuery ─────────────────────────────────────────────────────────────────

_BQ_TYPES = {
    "INTEGER": "INT64",
    "FLOAT": "FLOAT64",
    "BOOLEAN": "BOOL",
    "RECORD": "STRUCT",
    "BYTES": "BINARY",  # counted, never read as a value
    "RANGE": "STRUCT",
}


class BigQueryExecutor(_Translated):
    """``client``: a ``google.cloud.bigquery.Client``. Tables are ``project.dataset.table``."""

    dialect = "bigquery"

    def __init__(self, client: Any, *, max_bytes: int = BIGQUERY_MAX_BYTES, timeout_s: int = 300):
        super().__init__()
        self.client, self.max_bytes, self.timeout_s = client, max_bytes, timeout_s

    def _run(self, sql: str, limit: int) -> Tuple[List[str], List[tuple]]:
        from google.cloud import bigquery

        config = bigquery.QueryJobConfig(maximum_bytes_billed=self.max_bytes, job_timeout_ms=self.timeout_s * 1000)
        try:
            result = self.client.query(self.translate(sql), job_config=config).result(
                max_results=limit, timeout=self.timeout_s
            )
        except Exception as exc:
            if "bytes billed" in str(exc).lower():
                raise ValueError(
                    f"This would read more than {self.max_bytes // 1024**3} GB in BigQuery, so it was not run."
                ) from exc
            raise
        return [f.name for f in result.schema], [tuple(r.values()) for r in result]

    def query(self, sql: str):
        return self._run(sql, 2)

    def rows(self, sql: str, limit: int):
        return self._run(sql, int(limit))[1]

    def _table(self, table: str) -> Any:
        return self.client.get_table(".".join(_parts(table, 3, "project.dataset.table")))

    def columns(self, table: str):
        out = []
        for f in self._table(table).schema:
            kind = _BQ_TYPES.get(f.field_type.upper(), f.field_type.upper())
            out.append((f.name, f"ARRAY<{kind}>" if f.mode == "REPEATED" else kind))
        return out

    def table_state(self, table: str) -> Optional[Dict[str, Any]]:
        """Read from the table's own record: no query, no cost. None for a view or an outside table."""
        t = self._table(table)
        if t.table_type != "TABLE" or t.modified is None:
            return None
        return {
            "modified": t.modified.astimezone(timezone.utc).isoformat(),
            "table_id": t.created.astimezone(timezone.utc).isoformat() if t.created else None,
            # Rows still arriving through a stream are not in ``modified`` yet.
            "streaming": t.streaming_buffer is not None,
        }


# ── Athena ───────────────────────────────────────────────────────────────────


def _athena_value(text: Optional[str], kind: str) -> Any:
    """Athena returns every value as text, with the column's type beside it."""
    if text is None:
        return None
    if kind in ("tinyint", "smallint", "integer", "int", "bigint"):
        return int(text)
    if kind in ("double", "float", "real"):
        return float(text)
    if kind == "decimal":
        return Decimal(text)
    if kind == "boolean":
        return text.lower() == "true"
    if kind == "date":
        return date.fromisoformat(text)
    if kind.startswith("timestamp"):
        zoned = text.endswith(" UTC")
        # Athena may give more than six decimals, which Python cannot hold.
        plain = re.sub(r"(\.\d{6})\d+", r"\1", text[:-4] if zoned else text)
        try:
            value = datetime.fromisoformat(plain)
        except ValueError:
            return text
        return value.replace(tzinfo=timezone.utc) if zoned else value
    return text


class AthenaExecutor(_Translated):
    """``athena`` and ``glue``: boto3 clients. Tables are ``database.table``.

    ``workgroup`` decides where Athena keeps its results; ``results`` (an ``s3://`` folder) is only
    needed when the workgroup names none."""

    dialect = "athena"

    def __init__(
        self,
        athena: Any,
        glue: Any,
        *,
        workgroup: Optional[str] = None,
        results: Optional[str] = None,
        catalog_id: Optional[str] = None,
        timeout_s: int = 300,
        wait: Callable[[float], None] = time.sleep,
    ):
        super().__init__()
        self.athena, self.glue, self.wait, self.timeout_s = athena, glue, wait, timeout_s
        self.options: Dict[str, Any] = {"WorkGroup": workgroup or "primary"}
        if results:
            self.options["ResultConfiguration"] = {"OutputLocation": results}
        self.catalog = {"CatalogId": catalog_id} if catalog_id else {}

    def _run(self, sql: str, limit: int) -> Tuple[List[str], List[tuple]]:
        try:
            job = self.athena.start_query_execution(QueryString=self.translate(sql), **self.options)["QueryExecutionId"]
        except Exception as exc:
            if "AccessDenied" in str(exc):
                raise ValueError(
                    "This connection may list the tables but not read them: its AWS role cannot run Athena queries."
                ) from exc
            if "output location" in str(exc).lower():
                raise ValueError(
                    f"Athena has nowhere to keep its results: the workgroup {self.options['WorkGroup']} names no "
                    "folder, so name one on the connection."
                ) from exc
            raise
        deadline, pause = time.monotonic() + self.timeout_s, 0.3
        while True:
            status = self.athena.get_query_execution(QueryExecutionId=job)["QueryExecution"]["Status"]
            if status["State"] == "SUCCEEDED":
                break
            if status["State"] in ("FAILED", "CANCELLED"):
                raise RuntimeError(f"Athena: {status.get('StateChangeReason') or status['State'].lower()}")
            if time.monotonic() > deadline:
                self.athena.stop_query_execution(QueryExecutionId=job)
                raise TimeoutError(f"Athena did not finish within {self.timeout_s} seconds, so the query was stopped.")
            self.wait(pause)
            pause = min(pause * 1.5, 3)
        names: List[str] = []
        kinds: List[str] = []
        rows: List[tuple] = []
        token: Dict[str, str] = {}
        while len(rows) < limit:
            # The first row of the first page is the column names.
            size = min(1000, limit - len(rows) + (0 if token else 1))
            page = self.athena.get_query_results(QueryExecutionId=job, MaxResults=size, **token)
            data = page["ResultSet"]["Rows"]
            if not token:
                info = page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
                names, kinds = [c["Name"] for c in info], [str(c["Type"]).lower() for c in info]
                data = data[1:]
            rows += [tuple(_athena_value(v.get("VarCharValue"), k) for v, k in zip(r["Data"], kinds)) for r in data]
            if not page.get("NextToken"):
                break
            token = {"NextToken": page["NextToken"]}
        return names, rows[:limit]

    def query(self, sql: str):
        return self._run(sql, 2)

    def rows(self, sql: str, limit: int):
        return self._run(sql, int(limit))[1]

    def _table(self, table: str) -> Dict[str, Any]:
        database, name = _parts(table, 2, "database.table")
        return self.glue.get_table(DatabaseName=database, Name=name, **self.catalog)["Table"]

    def columns(self, table: str):
        t = self._table(table)
        found = (t.get("StorageDescriptor") or {}).get("Columns") or []
        # Glue keeps the columns an Iceberg table used to have, marked as no longer current.
        kept = [c for c in found if (c.get("Parameters") or {}).get("iceberg.field.current") != "false"]
        out = [(c["Name"], str(c.get("Type") or "")) for c in kept]
        have = {n for n, _ in out}
        return out + [
            (c["Name"], str(c.get("Type") or "")) for c in t.get("PartitionKeys") or [] if c["Name"] not in have
        ]

    def table_state(self, table: str) -> Optional[Dict[str, Any]]:
        """Read from the Glue catalog: no query, no cost. None unless it is an Iceberg table."""
        t = self._table(table)
        params = {str(k).lower(): v for k, v in (t.get("Parameters") or {}).items()}
        if str(params.get("table_type") or "").upper() != "ICEBERG" or not params.get("metadata_location"):
            return None
        return {
            # Every commit writes a new metadata file, so its name says whether anything was written.
            "metadata": str(params["metadata_location"]),
            "table_id": f"{t.get('CreateTime') or ''}|{(t.get('StorageDescriptor') or {}).get('Location') or ''}",
        }

    def table_files(self, table: str, limit: int) -> List[Tuple[str, Any, Any]]:
        """``(path, None, size)`` of every data file of an Iceberg table, at most ``limit``."""
        database, name = _parts(table, 2, "database.table")
        files = self.verbatim(f'"{database}"."{name}$files"')
        # content 0: rows. The others only say which rows were deleted.
        return [
            (str(p), "", s)
            for p, s in self.rows(f"SELECT file_path, file_size_in_bytes FROM {files} WHERE content = 0", limit)
        ]
