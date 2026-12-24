"""Reprocess requests: generated files in a ``reprocess/`` folder beside ``contracts/``.

A change that alters what tables hold for past loads comes with a request file, reviewed in the
same pull request and deployed with the contracts. Contracts are never touched::

    # reprocess/rp-2026-12-21-housing-repairs-01.yaml
    id: rp-2026-12-21-housing-repairs-01
    reason: priority column now carried from the source
    from: 2026-03-01
    to: 2026-06-30            # optional; default is up to the run
    run: auto                 # auto, or manual (runs only when named)
    tables:                   # in run order, upstream first
      - contract: housing/repairs/silver_repairs_job
      - contract: housing/repairs/gold_fact_repairs
      - contract: housing/assets/gold_asset_condition
        after: [housing/repairs/silver_repairs_job]

**Status lives in the run log, never in the file.** A deploy copies Git over the environment, so
a status written to the file would be wiped, and a pipeline must not need write access to the
repository. A table's part of a request is done when this environment's run log holds a
successful ``reprocess`` run recording the request id and that table. Not done, or failed: the
next run carries it out (a retry). Done: never again.

A table waits until the tables it depends on (``after``, else every table listed before it) have
finished the same request in the run log. Where each domain keeps its own run log, a table waiting
on another domain's table looks in that domain's log.

When the run log cannot be read, an ``auto`` request is NOT carried out: without a record it
would run on every run. A request named explicitly still runs.

Never raises out of :func:`pending` for a bad file or run log: the normal run must go on.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set

from loguru import logger

#: How far back the run log is read for done requests. Reprocess entries must survive run log
#: clean-up for at least this long, or a request would look pending again.
HISTORY_DAYS = 3650

#: The folder name, beside ``contracts/``. ``LAKELOGIC_REPROCESS_DIR`` points at it directly.
FOLDER = "reprocess"


@dataclass
class ReprocessRequest:
    id: str
    from_: str
    to: Optional[str] = None
    run: str = "auto"
    reason: Optional[str] = None
    tables: List[Dict[str, Any]] = field(default_factory=list)
    source: Optional[str] = None
    #: The ``tables`` entry this contract matched; set by :func:`requests_for`.
    table: Optional[str] = None
    #: What this table waits for, as ``tables`` entries.
    after: List[str] = field(default_factory=list)
    #: A targeted request: ``{"column", "values"}`` names the records to reprocess.
    only: Optional[Dict[str, Any]] = None
    #: The column this table filters ``only.values`` on (its own ``column``, else ``only.column``).
    column: Optional[str] = None
    #: Where this table writes; set for late-member repairs so readers can follow.
    target: Optional[str] = None


def parse(data: Dict[str, Any], source: Optional[str] = None) -> ReprocessRequest:
    """One request file. Raises ValueError naming what is wrong."""
    if not isinstance(data, dict):
        raise ValueError("a reprocess request must be a mapping")
    rid = str(data.get("id") or "").strip()
    frm = data.get("from") or data.get("from_")
    if not rid:
        raise ValueError("a reprocess request needs an id")
    if not frm:
        raise ValueError(f"reprocess request '{rid}' needs a from date")
    from datetime import date

    for label, value in (("from", frm), ("to", data.get("to"))):
        if value:
            try:
                date.fromisoformat(str(value)[:10])
            except ValueError:
                raise ValueError(f"reprocess request '{rid}': {label} must be a date (YYYY-MM-DD), not '{value}'")
    run = str(data.get("run") or "auto").strip().lower()
    if run == "ask":
        run = "manual"
    if run not in ("auto", "manual"):
        raise ValueError(f"reprocess request '{rid}': run must be auto or manual, not '{run}'")
    tables: List[Dict[str, Any]] = []
    for t in data.get("tables") or []:
        entry = {"contract": t} if isinstance(t, str) else dict(t or {})
        name = str(entry.get("contract") or "").strip().strip("/")
        if name.endswith((".yaml", ".yml")):
            name = name.rsplit(".", 1)[0]
        if not name:
            raise ValueError(f"reprocess request '{rid}': every table needs a contract")
        after = entry.get("after") or []
        col = entry.get("column")
        entry = {
            "contract": name,
            "after": [str(a).strip().strip("/") for a in ([after] if isinstance(after, str) else after)],
        }
        if col:
            entry["column"] = str(col).strip()
        tables.append(entry)
    if not tables:
        raise ValueError(f"reprocess request '{rid}' lists no tables")
    only = data.get("only")
    if only is not None:
        if not isinstance(only, dict) or not only.get("values"):
            raise ValueError(f"reprocess request '{rid}': only needs values (and a column)")
        vals = only["values"]
        only = {
            "column": str(only.get("column") or "").strip() or None,
            "values": [str(v) for v in (vals if isinstance(vals, list) else [vals])],
        }
    to = data.get("to")
    return ReprocessRequest(
        id=rid,
        from_=str(frm)[:10],
        to=str(to)[:10] if to else None,
        run=run,
        reason=data.get("reason"),
        tables=tables,
        source=source,
        only=only,
    )


def _contract_names(contract: Any, contract_path: Optional[Any]) -> List[str]:
    """What a ``tables`` entry may name this contract by: its path without the extension (matched
    on whole trailing segments), and its dataset."""
    names: List[str] = []
    for raw in (contract_path, getattr(contract, "_contract_path", None)):
        if raw:
            p = Path(str(raw))
            names.append(p.with_suffix("").as_posix())
    ds = getattr(contract, "dataset", None)
    if ds:
        names.append(str(ds))
    return names


def _matches(entry: str, names: Sequence[str]) -> bool:
    for n in names:
        if n == entry or n.endswith("/" + entry):
            return True
    return False


def find_folder(contract: Any, contract_path: Optional[Any] = None) -> Optional[Path]:
    """The deployed ``reprocess/`` folder: ``LAKELOGIC_REPROCESS_DIR``, else the nearest one
    beside a folder above the contract file."""
    env = os.environ.get("LAKELOGIC_REPROCESS_DIR")
    if env:
        p = Path(env)
        return p if p.is_dir() else None
    starts = [contract_path, getattr(contract, "_contract_path", None), getattr(contract, "_base_path", None)]
    for raw in starts:
        if not raw:
            continue
        try:
            here = Path(str(raw)).resolve()
        except (OSError, ValueError):
            continue
        for d in [here] + list(here.parents):
            cand = d / FOLDER
            if cand.is_dir():
                return cand
    return None


def load_folder(folder: Path) -> List[ReprocessRequest]:
    """Every request file in the folder (not ``done/``), sorted by id. A bad file is skipped and
    named in the log; it never stops a run."""
    import yaml

    out: List[ReprocessRequest] = []
    for f in sorted(list(folder.glob("*.yaml")) + list(folder.glob("*.yml"))):
        try:
            out.append(parse(yaml.safe_load(f.read_text(encoding="utf-8")), source=str(f)))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"Reprocess request file skipped: {f.name}: {exc}")
    return sorted(out, key=lambda r: r.id)


def requests_for(
    contract: Any, contract_path: Optional[Any] = None, requests: Optional[List[ReprocessRequest]] = None
) -> List[ReprocessRequest]:
    """The requests that list this contract, each with ``table`` and ``after`` set for it."""
    if requests is None:
        folder = find_folder(contract, contract_path)
        requests = load_folder(folder) if folder else []
    names = _contract_names(contract, contract_path)
    out: List[ReprocessRequest] = []
    for req in requests:
        for i, t in enumerate(req.tables):
            if _matches(t["contract"], names):
                after = t["after"] or [x["contract"] for x in req.tables[:i]]
                column = (t.get("column") or (req.only or {}).get("column")) if req.only else None
                out.append(
                    ReprocessRequest(**{**req.__dict__, "table": t["contract"], "after": after, "column": column})
                )
                break
    return out


def _report(row: Dict[str, Any]) -> Dict[str, Any]:
    raw = row.get("report_json")
    if not raw:
        return {}
    try:
        report = json.loads(raw) if isinstance(raw, str) else dict(raw)
    except Exception:  # noqa: BLE001 - an unreadable report records nothing
        return {}
    meta = report.get("incremental_metadata") or {}
    return meta if isinstance(meta, dict) else {}


def done_tables(rows: Iterable[Dict[str, Any]], request_id: str) -> Set[str]:
    """The ``tables`` entries this environment's run log records as done for the request."""
    out: Set[str] = set()
    for row in rows:
        if row.get("stage") != "reprocess" or str(row.get("status") or "").lower() not in ("success", "succeeded"):
            continue
        meta = _report(row)
        if meta.get("reprocess_request_id") == request_id and meta.get("reprocess_table"):
            out.add(str(meta["reprocess_table"]))
    return out


def _run_log_rows(
    contract: Any, engine_name: Optional[str], environment: Optional[str]
) -> Optional[List[Dict[str, Any]]]:
    from lakelogic.core.telemetry_replay import read_rows, run_log_source

    source = run_log_source(contract, engine_name)
    if source is None:
        return None
    backend, table, database = source
    return read_rows(backend, table, environment or "", since_days=HISTORY_DAYS, database=database)


def _domain_of(entry: Optional[str]) -> Optional[str]:
    """The domain of a ``tables`` entry written ``domain/system/contract``; None for a shorter one."""
    parts = str(entry or "").strip("/").split("/")
    return parts[0] if len(parts) >= 3 else None


def _name_for_domain(name: Optional[str], own: str, other: str) -> Optional[str]:
    """A run log named after its domain, as the other domain names its own:
    ``lakehouse_claims.lakelogic.log`` for finance is ``lakehouse_finance.lakelogic.log``. None when
    the name does not carry the domain (one log for every domain). The last mention is the domain;
    an earlier one is a prefix."""
    hits = list(re.finditer(rf"(?<![A-Za-z0-9]){re.escape(own)}(?![A-Za-z0-9])", str(name or "")))
    if not hits:
        return None
    return str(name)[: hits[-1].start()] + other + str(name)[hits[-1].end() :]


def _other_domain_rows(
    contract: Any,
    engine_name: Optional[str],
    environment: Optional[str],
    own: str,
    other: str,
    read_log: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """The other domain's run log, where each domain keeps its own. Empty when there is one log for
    every domain, or it cannot be read: the table then keeps waiting, which is safe. ``read_log``
    reads a log table by name on a platform ``read_rows`` has no reader for."""
    from lakelogic.core.telemetry_replay import read_rows, run_log_source

    source = run_log_source(contract, engine_name)
    if source is None:
        return []
    backend, table, database = source
    table2, database2 = _name_for_domain(table, own, other), _name_for_domain(database, own, other)
    if not table2 and not database2:
        return []
    try:
        if read_log is not None:
            return read_log(table2 or table) or []
        return (
            read_rows(
                backend, table2 or table, environment or "", since_days=HISTORY_DAYS, database=database2 or database
            )
            or []
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"The run log of domain '{other}' could not be read ({table2 or database2}): {exc}")
        return []


#: An ``auto`` request with a longer window waits to be run by name: a person decides when a
#: large re-read runs (owner decision 2026-12-21). ``LAKELOGIC_REPROCESS_AUTO_MAX_DAYS`` overrides.
AUTO_MAX_DAYS = 92


def _too_large(req: Any) -> bool:
    from datetime import date

    try:
        limit = int(os.environ.get("LAKELOGIC_REPROCESS_AUTO_MAX_DAYS") or AUTO_MAX_DAYS)
        start = date.fromisoformat(str(req.from_)[:10])
        end = date.fromisoformat(str(req.to)[:10]) if getattr(req, "to", None) else date.today()
    except (TypeError, ValueError):
        return False
    return (end - start).days + 1 > limit


def unsafe_write(contract: Any) -> Optional[str]:
    """Why a window reprocess of this table would damage it, or None when it is safe. Merge and
    history tables rewrite by key; partitioned tables replace only the window's partitions. An
    unpartitioned overwrite would replace the whole table with the window, and an unpartitioned
    append would add the window again as duplicates."""
    mat = getattr(contract, "materialization", None)
    if mat is None:
        return None
    strategy = str(getattr(mat, "strategy", None) or "append").lower()
    if strategy not in ("overwrite", "append"):
        return None
    if list(getattr(mat, "partition_by", None) or []):
        return None
    what = (
        "replace the whole table with the window"
        if strategy == "overwrite"
        else "add the window again as duplicate rows"
    )
    return (
        f"an unpartitioned {strategy} table: reprocessing a window would {what}. "
        "Partition it by the reprocess date column, or use merge"
    )


def matching(
    contract: Any,
    reprocess_from: Optional[str],
    reprocess_to: Optional[str],
    *,
    contract_path: Optional[Any] = None,
    requests: Optional[List[ReprocessRequest]] = None,
) -> Optional[ReprocessRequest]:
    """A request this manual run by dates carries out: one listing this contract with the same
    window (from, and to when the request sets one). So a person who runs the dates by hand is
    recorded against the request, and the table is not reprocessed again."""
    if not reprocess_from:
        return None
    try:
        mine = requests_for(contract, contract_path, requests)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"Reprocess requests not read: {exc}")
        return None
    want_from = str(reprocess_from)[:10]
    want_to = str(reprocess_to)[:10] if reprocess_to else None
    for req in mine:
        req_to = str(req.to)[:10] if req.to else None
        if str(req.from_)[:10] == want_from and (req_to is None or req_to == want_to):
            return req
    return None


def describe(requests: List[ReprocessRequest]) -> str:
    """What each request would do, for ``lakelogic-driver --reprocess-plan``: its window, whether
    the next scheduled run carries it out, and its tables in run order with what each waits for.
    Reads nothing and runs nothing; which tables are done is in each environment's run log."""
    if not requests:
        return "No reprocess requests found."
    lines: List[str] = []
    for req in requests:
        when = (
            "started by a person"
            if req.run == "manual"
            else "waits for a person: window over the size limit"
            if _too_large(req)
            else "next scheduled run"
        )
        lines.append(
            f"{req.id}: from {str(req.from_)[:10]} to {str(req.to)[:10] if req.to else 'today'} "
            f"({when})" + (f". {req.reason}" if req.reason else "")
        )
        names = [t["contract"] for t in req.tables]
        for i, t in enumerate(req.tables):
            needs = list(t.get("after") or names[:i])
            lines.append(f"  {i + 1}. {t['contract']}" + (f"  after {', '.join(needs)}" if needs else ""))
    return "\n".join(lines)


def _writes_somewhere(contract: Any) -> bool:
    try:
        from lakelogic.core.materialization import _resolve_target

        path, _ = _resolve_target(contract)
        return path is not None
    except Exception:  # noqa: BLE001 - not resolvable: judge by the target it declares
        mat = getattr(contract, "materialization", None)
        return bool(getattr(mat, "target_path", None) or getattr(mat, "location", None))


def unsafe_targeted(contract: Any, column: Optional[str]) -> Optional[str]:
    """Why a reprocess of named records would damage this table, or None. Only a merge table can
    replace some rows: an overwrite or append table would lose or duplicate every other record."""
    mat = getattr(contract, "materialization", None)
    strategy = str(getattr(mat, "strategy", "") or "").lower()
    if strategy != "merge" and not _writes_somewhere(contract):
        strategy = "merge"  # nothing is written, so no record can be lost or duplicated
    if strategy != "merge":
        return (
            f"a targeted reprocess needs a merge table; this one is '{strategy or 'append'}', so it "
            f"would lose or duplicate every other record. Reprocess its window instead"
        )
    if not column:
        return "no column to target: name one in the request (only.column, or column on this table)"
    fields = {getattr(f, "name", None) for f in (getattr(getattr(contract, "model", None), "fields", None) or [])}
    if fields and column not in fields:
        return f"column '{column}' is not in this table; name its own column on the table entry"
    return None


def delete_targeted(
    contract: Any,
    column: Optional[str],
    values: Optional[Sequence[str]],
    *,
    date_col: Optional[str] = None,
    reprocess_from: Optional[str] = None,
    reprocess_to: Optional[str] = None,
    spark: Any = None,
) -> Optional[int]:
    """Delete the named records' rows in the window from the target, so the rewrite that follows
    leaves none the fix removed. Delta (delta-rs or Spark) and Parquet/CSV files on a path. Returns
    rows deleted when known. Raises ValueError for a target it cannot delete from. With no column
    or values it deletes the whole window (a table that adds up by period)."""
    from lakelogic.core.materialization import _resolve_target

    path, fmt = _resolve_target(contract)
    whole = not column or not values
    if whole and not (date_col and reprocess_from):
        raise ValueError("deleting a whole window needs its date column and start")
    preds = []
    if not whole:
        vals = [str(v).replace("'", "''") for v in values]
        in_list = ", ".join(f"'{v}'" for v in vals)
        preds.append(f"CAST({column} AS STRING) IN ({in_list})")
    if date_col and reprocess_from:
        preds.append(f"CAST({date_col} AS DATE) >= DATE '{str(reprocess_from)[:10]}'")
    if date_col and reprocess_to:
        preds.append(f"CAST({date_col} AS DATE) <= DATE '{str(reprocess_to)[:10]}'")
    pred = " AND ".join(preds)
    if path is None:
        raise ValueError("a targeted reprocess needs a target to delete from")
    target = str(path)
    if spark is not None:
        name = target[len("table:") :] if target.startswith("table:") else f"delta.`{target}`"
        spark.sql(f"DELETE FROM {name} WHERE {pred}")
        return None
    if target.startswith("table:") and fmt == "iceberg":
        return _delete_iceberg(
            contract,
            target[len("table:") :],
            column,
            values,
            date_col=date_col,
            reprocess_from=reprocess_from,
            reprocess_to=reprocess_to,
        )
    if target.startswith("table:"):
        raise ValueError("a catalogue table is deleted from by Spark; run this on Spark")
    if fmt == "iceberg":
        raise ValueError(
            "a path Iceberg table has no catalogue to delete through; register it in a "
            "catalogue (table:catalog.namespace.table) or use Delta"
        )
    import os

    pred_args = {
        "column": column,
        "values": values,
        "whole": whole,
        "date_col": date_col,
        "reprocess_from": reprocess_from,
        "reprocess_to": reprocess_to,
    }
    if not os.path.exists(target) and "://" not in target:
        return 0  # nothing written yet
    if fmt == "delta":
        from deltalake import DeltaTable

        res = DeltaTable(target).delete(pred.replace("AS STRING", "AS VARCHAR"))
        return int((res or {}).get("num_deleted_rows", 0) or 0)
    if fmt in ("parquet", "csv") and os.path.isdir(target):
        import glob

        files = glob.glob(os.path.join(target, "**", f"*.{fmt}"), recursive=True)
        return sum(_delete_from_file(f, fmt, pred_args) for f in files) if files else 0
    if fmt in ("parquet", "csv") and os.path.isfile(target):
        return _delete_from_file(target, fmt, pred_args)
    raise ValueError(f"cannot delete named records from a '{fmt}' target here; use Delta")


def _delete_from_file(target: str, fmt: str, args: Dict[str, Any]) -> int:
    import polars as pl

    column, values, whole = args["column"], args["values"], args["whole"]
    date_col, reprocess_from, reprocess_to = args["date_col"], args["reprocess_from"], args["reprocess_to"]
    if True:
        frame = pl.read_parquet(target) if fmt == "parquet" else pl.read_csv(target)
        hit = pl.lit(True) if whole else pl.col(column).cast(pl.Utf8).is_in(list(values))
        if date_col and reprocess_from:
            day = pl.col(date_col).cast(pl.Utf8).str.slice(0, 10)
            hit = hit & (day >= str(reprocess_from)[:10])
            if reprocess_to:
                hit = hit & (day <= str(reprocess_to)[:10])
        kept = frame.filter(~hit)
        (kept.write_parquet if fmt == "parquet" else kept.write_csv)(target)
        return frame.height - kept.height


def _delete_iceberg(
    contract: Any,
    table_identifier: str,
    column: Optional[str],
    values: Optional[Sequence[str]],
    *,
    date_col: Optional[str],
    reprocess_from: Optional[str],
    reprocess_to: Optional[str],
) -> int:
    """Delete the named records' rows in the window from a catalogue Iceberg table (pyiceberg),
    as one new snapshot. Values are cast to the column's type."""
    from pyiceberg.expressions import And, GreaterThanOrEqual, In, LessThanOrEqual

    from lakelogic.core.materialization import _iceberg_catalog

    catalog, identifier, _ = _iceberg_catalog(table_identifier, contract)
    try:
        tbl = catalog.load_table(identifier)
    except Exception:  # noqa: BLE001 - nothing written yet
        return 0
    from pyiceberg.expressions import AlwaysTrue

    expr = AlwaysTrue()
    if column and values:
        ftype = str(tbl.schema().find_field(column).field_type).lower()
        if ftype in ("int", "long", "integer"):
            typed = [int(v) for v in values]
        elif ftype in ("float", "double") or ftype.startswith("decimal"):
            typed = [float(v) for v in values]
        else:
            typed = [str(v) for v in values]
        expr = In(column, typed)
    if date_col and reprocess_from:
        dtype = str(tbl.schema().find_field(date_col).field_type).lower()

        def lit(day: str, end: bool) -> str:
            if dtype == "date":
                return day
            return f"{day}T23:59:59.999999" if end else f"{day}T00:00:00"

        expr = And(expr, GreaterThanOrEqual(date_col, lit(str(reprocess_from)[:10], False)))
        if reprocess_to:
            expr = And(expr, LessThanOrEqual(date_col, lit(str(reprocess_to)[:10], True)))
    before = tbl.scan(row_filter=expr).to_arrow().num_rows
    if before:
        tbl.delete(delete_filter=expr)
    return before


def pending(
    contract: Any,
    *,
    engine_name: Optional[str],
    environment: Optional[str],
    dataset: Optional[str] = None,
    data_layer: Optional[str] = None,
    named: Optional[str] = None,
    contract_path: Optional[Any] = None,
    requests: Optional[List[ReprocessRequest]] = None,
    rows: Optional[List[Dict[str, Any]]] = None,
    read_log: Optional[Any] = None,
) -> Optional[ReprocessRequest]:
    """The request this run carries out for this contract, or None.

    ``named`` is a request id a person asked for: it runs even when ``run: manual``, and even when
    the run log cannot be read. Otherwise the first ``auto`` request this table has not done,
    whose upstream tables have. ``rows``/``read_log``: the run log, read by the caller."""
    try:
        mine = requests_for(contract, contract_path, requests)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"Reprocess requests not read: {exc}")
        return None

    def _unsafe(req: ReprocessRequest) -> Optional[str]:
        return unsafe_targeted(contract, req.column) if req.only else unsafe_write(contract)

    if named:
        for req in mine:
            if req.id == named:
                why = _unsafe(req)
                if why:
                    raise ValueError(f"Reprocess request '{named}' not carried out on {req.table}: {why}.")
                return req
        return None
    safe = []
    for req in mine:
        why = _unsafe(req)
        if why:
            logger.warning(f"Reprocess request '{req.id}' not carried out on {req.table}: {why}.")
        else:
            safe.append(req)
    mine = safe
    if not mine:
        return None
    mat = getattr(contract, "materialization", None)
    if str(getattr(mat, "strategy", "") or "").lower() == "scd2":
        # A window re-read of a history table can create false new versions: a person decides
        # (owner 2026-12-21). Tables below it wait, because this one is never recorded as done.
        logger.warning(
            f"Reprocess request for {mine[0].table} waits for a person: it keeps history "
            f"(SCD2). Run it by name (--reprocess-request {mine[0].id}) once decided."
        )
        return None
    auto = []
    for r in mine:
        if r.run != "auto":
            continue
        if _too_large(r):
            logger.warning(
                f"Reprocess request '{r.id}' covers more than the automatic limit; run it by name "
                f"(--reprocess-request {r.id}) when ready."
            )
            continue
        auto.append(r)
    if not auto:
        return None
    if rows is None:
        try:
            rows = _run_log_rows(contract, engine_name, environment)
        except Exception as exc:  # noqa: BLE001 - a run log that cannot be read holds the request
            logger.warning(f"Reprocess request not carried out: the run log could not be read ({exc}).")
            return None
    if rows is None:
        logger.warning(
            "Reprocess request not carried out: this contract has no readable run log, so a request "
            "could not be recorded as done. Set metadata.run_log_table, or run it by name."
        )
        return None
    elsewhere: Dict[str, List[Dict[str, Any]]] = {}
    for req in auto:
        done = done_tables(rows, req.id)
        if req.table in done:
            continue
        waiting = [a for a in req.after if a not in done]
        own = _domain_of(req.table)
        for other in sorted({d for d in map(_domain_of, waiting) if d and own and d != own}):
            if other not in elsewhere:
                elsewhere[other] = _other_domain_rows(contract, engine_name, environment, own, other, read_log)
            done |= done_tables(elsewhere[other], req.id)
        waiting = [a for a in waiting if a not in done]
        if waiting:
            logger.info(f"Reprocess request '{req.id}': {req.table} waits for {', '.join(waiting)}.")
            continue
        return req
    return None


def run_log_fields(request: Any, reprocess_from: Optional[str], reprocess_to: Optional[str]) -> Dict[str, Any]:
    """What a reprocess run adds to ``incremental_metadata``: the window, and the request and
    table it carried out."""
    out: Dict[str, Any] = {}
    if reprocess_from:
        out["reprocess_from"] = str(reprocess_from)
    if reprocess_to:
        out["reprocess_to"] = str(reprocess_to)
    if request is not None:
        out["reprocess_request_id"] = request.id
        if getattr(request, "table", None):
            out["reprocess_table"] = request.table
        if getattr(request, "target", None):
            # A late-member repair and its carrying on downstream: where it wrote, so the tables
            # that read here can follow (lakelogic/core/late_members.upstream_repair).
            out["reprocess_target"] = request.target
    return out


# ── Proof the data is right (spec step 6): counts only, never values ──────────────────────


def _as_polars(df: Any) -> Any:
    import polars as pl

    if df is None:
        return None
    if isinstance(df, pl.LazyFrame):
        return df.collect()
    if isinstance(df, pl.DataFrame):
        return df
    if hasattr(df, "pl"):  # DuckDB relation
        return df.pl()
    if hasattr(df, "toPandas"):  # Spark: counted on the cluster below, never collected
        return None
    return pl.from_pandas(df)


def _spark_profile(df: Any, date_col: str, keys: List[str]) -> Dict[str, Any]:  # pragma: no cover - Spark
    from pyspark.sql import functions as F

    per_day = {
        str(r[0])[:10]: int(r[1])
        for r in df.groupBy(F.to_date(F.col(date_col)).alias("d")).count().collect()
        if r[0] is not None
    }
    nulls_row = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).collect()[0]
    nulls = {c: int(nulls_row[c] or 0) for c in df.columns}
    dupes = None
    if keys:
        dupes = df.groupBy(*keys).count().filter(F.col("count") > 1).count()
    return {"rows": int(df.count()), "rows_per_day": per_day, "nulls": nulls, "duplicate_keys": dupes}


def window_profile(df: Any, date_col: Optional[str], keys: Sequence[str]) -> Optional[Dict[str, Any]]:
    """Rows per day, empty values per column and duplicate keys of ``df``: counts only."""
    try:
        if hasattr(df, "toPandas") and not hasattr(df, "pl"):
            return _spark_profile(df, date_col, list(keys)) if date_col else None
        import polars as pl

        frame = _as_polars(df)
        if frame is None or not date_col or date_col not in frame.columns:
            return None
        day = pl.col(date_col).cast(pl.Utf8).str.slice(0, 10)
        per_day = {str(d): int(n) for d, n in frame.group_by(day.alias("d")).len().iter_rows() if d is not None}
        nulls = {c: int(n) for c, n in zip(frame.columns, frame.null_count().row(0))}
        dupes = None
        keys = [k for k in keys if k in frame.columns]
        if keys:
            dupes = int(frame.group_by(keys).len().filter(pl.col("len") > 1).height)
        return {
            "rows": frame.height,
            "rows_per_day": dict(sorted(per_day.items())),
            "nulls": nulls,
            "duplicate_keys": dupes,
        }
    except Exception as exc:  # noqa: BLE001 - a proof we cannot count is "not measured", never a failure
        logger.warning(f"Reprocess checks not counted: {exc}")
        return None


def target_window_profile(
    contract: Any,
    date_col: Optional[str],
    keys: Sequence[str],
    reprocess_from: Optional[str],
    reprocess_to: Optional[str],
    only: Optional[Dict[str, Any]] = None,
    spark: Any = None,
) -> Optional[Dict[str, Any]]:
    """What the target held for the window before the reprocess writes. On Spark it is read and
    counted through Spark (Delta or Parquet, path or catalogue); elsewhere Delta, Parquet or CSV on
    a path Polars can read. Anything else is "not measured"."""
    if not date_col:
        return None
    if spark is not None:
        try:
            from pyspark.sql import functions as F

            from lakelogic.core.late_members import _spark_frame

            sdf = _spark_frame(contract, spark)
            if sdf is None:
                return None
            day = F.substring(F.col(date_col).cast("string"), 1, 10)
            if reprocess_from:
                sdf = sdf.filter(day >= str(reprocess_from)[:10])
            if reprocess_to:
                sdf = sdf.filter(day <= str(reprocess_to)[:10])
            if only:
                sdf = sdf.filter(F.col(only["column"]).cast("string").isin([str(v) for v in only["values"]]))
            return window_profile(sdf, date_col, keys)
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Reprocess 'before' counts not measured on Spark: {exc}")
            return None
    try:
        import polars as pl

        from lakelogic.core.materialization import _resolve_target

        path, fmt = _resolve_target(contract)
        if path is None or str(path).startswith("table:"):
            return None
        target = str(path)
        if fmt == "delta":
            from lakelogic.core.delta_compat import read_delta

            lf = read_delta(target).lazy()
        elif fmt == "parquet":
            import os

            lf = pl.scan_parquet(os.path.join(target, "**", "*.parquet") if os.path.isdir(target) else target)
        elif fmt == "csv":
            lf = pl.scan_csv(target)
        else:
            return None
        day = pl.col(date_col).cast(pl.Utf8).str.slice(0, 10)
        if reprocess_from:
            lf = lf.filter(day >= str(reprocess_from)[:10])
        if reprocess_to:
            lf = lf.filter(day <= str(reprocess_to)[:10])
        if only:
            lf = lf.filter(pl.col(only["column"]).cast(pl.Utf8).is_in([str(v) for v in only["values"]]))
        return window_profile(lf.collect(), date_col, keys)
    except Exception as exc:  # noqa: BLE001 - no target yet, or one Polars cannot read
        logger.debug(f"Reprocess 'before' counts not measured: {exc}")
        return None
