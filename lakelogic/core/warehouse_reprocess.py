"""Carry out a reprocess request where a project runs its tables as warehouse SQL (BigQuery, Snowflake).

Those runtimes hand :meth:`DataProcessor.run` a table and write the result themselves, so the
reprocess step in ``run_source`` never sees them. This is the same step for them: the same request
files, the same run log, the same rules about what is safe (``core/reprocess_requests.py``).

    rp = begin(proc, dialect="bigquery", query=run_sql, target="p.d.t", source="table:p.d.s",
               contract_path=path)          # None: nothing to carry out, run as normal
    ... read rows newer than the target's latest OR ``rp.predicate`` ...
    proc.run(...); write by merge
    if rp: rp.record(proc)                   # the counts that prove it, into the run report

New rows are read in the same run on purpose. The next run starts from the newest row in the target,
and a reprocess stamps its rows now, so a new row left out of this run would never be read.

Only merge tables with a key are carried out: a warehouse runtime appends or replaces whole tables,
which would repeat or lose rows. Anything else waits, says why in the log, and is not marked done.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from loguru import logger

Query = Callable[[str], Sequence[Sequence[Any]]]


def _ident(name: str, dialect: str) -> str:
    if dialect == "bigquery":
        return "`" + str(name).replace("`", "") + "`"
    from lakelogic.engines.snowflake import _fold

    return '"' + _fold(str(name)).replace('"', '""') + '"'


def _table(name: str, dialect: str) -> str:
    name = str(name).removeprefix("table:")
    return "`" + name.replace("`", "") + "`" if dialect == "bigquery" else name


def _text(column: str, dialect: str) -> str:
    return f"CAST({_ident(column, dialect)} AS {'STRING' if dialect == 'bigquery' else 'VARCHAR'})"


def _literal(value: Any, dialect: str) -> str:
    text = str(value)
    return (
        "'"
        + (
            text.replace("\\", "\\\\").replace("'", "\\'")
            if dialect == "bigquery"
            else text.replace("\\", "\\\\").replace("'", "''")
        )
        + "'"
    )


def _read_log(table: str, environment: Optional[str], dialect: str, query: Query) -> List[Dict[str, Any]]:
    where = "stage = 'reprocess'"
    if environment:
        where += f" AND environment = {_literal(environment, dialect)}"
    rows = query(f"SELECT stage, status, report_json FROM {_table(table, dialect)} WHERE {where}")
    return [{"stage": r[0], "status": r[1], "report_json": r[2]} for r in rows]


@dataclass
class WarehouseReprocess:
    request: Any
    date_column: Optional[str]
    keys: List[str]
    target: str
    dialect: str
    query: Query
    fields: List[str] = field(default_factory=list)
    before: Optional[Dict[str, Any]] = None

    @property
    def predicate(self) -> str:
        """The rows the request asks for, as SQL over the source (or the target)."""
        parts = []
        if self.date_column:
            day = f"SUBSTR({_text(self.date_column, self.dialect)}, 1, 10)"
            parts.append(f"{day} >= {_literal(self.request.from_, self.dialect)}")
            if self.request.to:
                parts.append(f"{day} <= {_literal(self.request.to, self.dialect)}")
        if self.request.only:
            values = ", ".join(_literal(v, self.dialect) for v in self.request.only["values"])
            parts.append(f"{_text(self.request.column, self.dialect)} IN ({values})")
        return " AND ".join(parts)

    def profile(self) -> Optional[Dict[str, Any]]:
        """Rows per day, empty values and repeated keys of the target for the request: counts only."""
        if not self.date_column:
            return None
        table, where = _table(self.target, self.dialect), self.predicate
        day = f"SUBSTR({_text(self.date_column, self.dialect)}, 1, 10)"
        try:
            per_day = {
                str(d): int(n)
                for d, n in self.query(f"SELECT {day}, COUNT(*) FROM {table} WHERE {where} GROUP BY 1")
                if d is not None
            }
        except Exception as exc:  # noqa: BLE001 - not counted is "not measured", never a failure
            logger.debug(f"Reprocess counts not measured on {self.target}: {exc}")
            return None
        out: Dict[str, Any] = {
            "rows": sum(per_day.values()),
            "rows_per_day": dict(sorted(per_day.items())),
            "nulls": {},
            "duplicate_keys": None,
        }
        try:
            keys = ", ".join(_ident(k, self.dialect) for k in self.keys)
            out["duplicate_keys"] = int(
                self.query(
                    f"SELECT COUNT(*) FROM (SELECT {keys} FROM {table} WHERE {where} "
                    f"GROUP BY {keys} HAVING COUNT(*) > 1) d"
                )[0][0]
            )
            if self.fields:
                cols = ", ".join(f"COUNT(*) - COUNT({_ident(f, self.dialect)})" for f in self.fields)
                row = self.query(f"SELECT {cols} FROM {table} WHERE {where}")[0]
                out["nulls"] = {f: int(row[i] or 0) for i, f in enumerate(self.fields)}
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Reprocess keys or empty values not measured on {self.target}: {exc}")
        return out

    def record(self, proc: Any) -> None:
        """Add the before and after counts to the run report, once the target is written."""
        report = getattr(proc, "last_report", None)
        if not isinstance(report, dict):
            return
        checks: Dict[str, Any] = {
            "date_column": self.date_column,
            "keys": self.keys,
            "before": self.before,
            "after": self.profile(),
        }
        if self.request.only:
            checks["only"] = {"column": self.request.column, "values": list(self.request.only["values"])}
        report["incremental_metadata"] = {**(report.get("incremental_metadata") or {}), "reprocess_checks": checks}


def _why_not(
    contract: Any, source: Any, date_column: Optional[str], dialect: str, query: Query
) -> Tuple[Optional[str], bool]:
    """``(why this table cannot be carried out here, whether it loads only new rows)``."""
    from lakelogic.core.late_members import period_of

    mat, src = getattr(contract, "materialization", None), getattr(contract, "source", None)
    incremental = str(getattr(src, "load_mode", None) or "full").lower() in ("incremental", "cdc")
    strategy = str(getattr(mat, "strategy", None) or "append").lower()
    if strategy != "merge" or not (getattr(contract, "primary_key", None) or []):
        return (
            f"on this platform only a merge table with a primary key can be repaired in place; this one is '{strategy}'"
        ), incremental
    if not isinstance(source, str) or not (source.startswith("table:") or getattr(src, "type", None) == "table"):
        return "it reads landing files, not a table; load those files again instead", incremental
    if not incremental:
        return None, False  # every run reads all of the source, so this one covers the request
    if period_of(contract):
        return "it adds up by period and loads only new rows; rebuild it in full instead", True
    if not date_column:
        return "no reprocess_date_column (or partition_by) to pick the rows by", True
    try:
        query(f"SELECT {_ident(date_column, dialect)} FROM {_table(source, dialect)} WHERE 1 = 0")
    except Exception as exc:  # noqa: BLE001
        return f"the source has no readable '{date_column}' ({str(exc)[:120]})", True
    return None, True


def begin(
    proc: Any, *, dialect: str, query: Query, target: str, source: Any, contract_path: Optional[Any] = None
) -> Optional[WarehouseReprocess]:
    """The request this run carries out, with ``proc`` set to report it; None to run as normal.
    Raises only when a person named a request this table cannot carry out."""
    from lakelogic.core import reprocess_requests as rr
    from lakelogic.core.telemetry_replay import run_log_source

    contract, named = proc.contract, os.environ.get("LAKELOGIC_REPROCESS_REQUEST") or None
    try:
        requests = rr.requests_for(contract, contract_path)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"Reprocess requests not read: {exc}")
        return None
    if not requests:
        return None
    environment = getattr(proc, "_resolved_environment", None)

    def read(table: str) -> List[Dict[str, Any]]:
        return _read_log(table, environment, dialect, query)

    rows = None
    log = run_log_source(contract, proc.engine_name)
    if log is not None:
        try:
            rows = read(log[1])
        except Exception as exc:  # noqa: BLE001 - pending() then says why the request waits
            logger.warning(f"The run log {log[1]} could not be read: {exc}")
    req = rr.pending(
        contract,
        engine_name=proc.engine_name,
        environment=environment,
        named=named,
        contract_path=contract_path,
        rows=rows,
        read_log=read,
    )
    if req is None:
        return None
    try:
        date_column = proc._resolve_reprocess_date_column(ignore_target_column=True)
    except ValueError:
        date_column = None
    why, _incremental = _why_not(contract, source, date_column, dialect, query)
    if why:
        if named:
            raise ValueError(f"Reprocess request '{req.id}' not carried out on {req.table}: {why}.")
        logger.warning(f"Reprocess request '{req.id}' not carried out on {req.table}: {why}.")
        return None

    names = [getattr(f, "name", None) for f in (getattr(getattr(contract, "model", None), "fields", None) or [])]
    out = WarehouseReprocess(
        req, date_column, list(contract.primary_key), target, dialect, query, fields=[n for n in names if n]
    )
    out.before = out.profile()
    # What ``run`` writes in the run log: stage ``reprocess``, the request, its table and window.
    proc._is_reprocess, proc._reprocess_request = True, req
    proc._reprocess_from, proc._reprocess_to = req.from_, req.to
    logger.info(f"Carrying out reprocess request '{req.id}' for {req.table} from {req.from_} to {req.to or 'now'}")
    return out
