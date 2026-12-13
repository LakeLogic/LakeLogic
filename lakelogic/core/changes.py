"""What changed since the last check: ONE answer for every platform.

A scheduled quality check reads only what is new when it can prove what is new, and everything
when it cannot. The decision is the same wherever the data lives (:func:`plan`); only HOW a source
knows its own changes differs, and each way is one small class here:

``DeltaChanges``      Databricks, or any Delta table a SQL engine reads: its version and change feed.
``SnowflakeChanges``  Snowflake: the table's last commit and its CHANGES clause.
``BigQueryChanges``   BigQuery: the table's last change and its change history.
``IcebergChanges``    an Iceberg table read through Athena: which data files are new.
``ColumnChanges``     any database, Denodo included: a column that says when a row last changed.
``FileChanges``       a folder of files: which files are new or different.
``DeltaFileChanges``  a Delta table read from outside a warehouse (Fabric): which data files are new.

A class answers three things: ``state()``, where the data stands now (a small JSON dict a memory can
keep, or None when this source cannot say); ``since(last, now)``, what that means against the last
check; and ``relation(step)``, what to read. Never a wrong "nothing changed": whatever a class cannot
prove is a full check, with the reason in words.
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

#: A full check at least this often, even when only changed rows are due: a safety net for
#: rows changed by something that did not leave a trace.
FULL_EVERY_DAYS = 7
#: Rewrites a Delta change feed cannot be trusted across: the next check reads every row.
_REWRITES = ("RESTORE", "CREATE OR REPLACE", "REPLACE TABLE", "CLONE")
_CHANGED = "_change_type IN ('insert', 'update_postimage')"


def _full(reason: str) -> Dict[str, Any]:
    return {"scope": "full", "reason": reason}


def _skip(reason: str) -> Dict[str, Any]:
    return {"scope": "skip", "reason": reason}


def _quote(executor: Any, name: str) -> str:
    mark = "`" if str(getattr(executor, "dialect", "spark")) in ("spark", "databricks") else '"'
    return mark + name.replace(mark, mark * 2) + mark


class Changes:
    """How one source knows what changed."""

    kind = ""
    #: Why every row is read when ``state()`` is None.
    unknown = "this source cannot say what changed"

    def state(self) -> Optional[Dict[str, Any]]:  # pragma: no cover - interface
        raise NotImplementedError

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:  # pragma: no cover - interface
        raise NotImplementedError

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        """What to select from for ``step``, or None: the table itself."""
        return None

    def remember(self, step: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        """The state to keep once ``step`` has been read."""
        return now


class DeltaChanges(Changes):
    """A Delta table's version. METADATA ONLY (the Delta log, never the data files), so it costs the
    same on 100 rows or 100 billion."""

    kind = "delta"
    unknown = "not a Delta table, so changes cannot be read"

    def __init__(self, executor: Any, table: str):
        self.executor, self.table, self.version = executor, table, None

    def state(self) -> Optional[Dict[str, Any]]:
        try:
            row = self.executor.aggregate_row(f"DESCRIBE HISTORY {self.table} LIMIT 1") or {}
            if row.get("version") is None:
                return None
            out = {
                "to_version": int(row["version"]),
                "table_id": None,
                "operation": str(row.get("operation") or "") or None,
            }
        except Exception:  # noqa: BLE001 - not a Delta table
            return None
        try:
            out["table_id"] = (self.executor.aggregate_row(f"DESCRIBE DETAIL {self.table}") or {}).get("id")
        except Exception:  # noqa: BLE001 - the id only guards a recreated table
            pass
        return out

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        version, prev = int(now["to_version"]), last.get("to_version")
        # THE SAME TABLE? A version number means nothing across a drop and re-create (it restarts at
        # 0), a history that went backwards, or a restore / replace the change feed cannot span.
        if now.get("table_id") and last.get("table_id") and str(last["table_id"]) != str(now["table_id"]):
            return _full("the table was recreated")
        if prev is None:
            return _full("first check")
        prev = int(prev)
        if version < prev:
            return _full("the table's history was rewritten")
        operation = str(now.get("operation") or "")
        if version > prev and any(operation.upper().startswith(op) for op in _REWRITES):
            return _full(f"the table was rewritten ({operation.lower()})")
        if version == prev:
            return _skip(f"no change since version {prev}")
        self.version = version
        return {"scope": "changed", "from_version": prev + 1, "reason": f"rows changed since version {prev}"}

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        if step["scope"] != "changed":
            return None
        return (
            f"(SELECT * FROM table_changes('{self.table}', {step['from_version']}, {self.version}) "
            f"WHERE {_CHANGED}) AS _changed"
        )


class SnowflakeChanges(Changes):
    """A Snowflake table's last commit, and the rows its CHANGES clause returns since. A table with
    change tracking off, or a last check older than its Time Travel, fails that read: the check
    then reads every row and says so."""

    kind = "snowflake"
    unknown = "Snowflake gave no last change for it"

    def __init__(self, executor: Any, table: str):
        self.executor, self.table = executor, table

    def state(self) -> Optional[Dict[str, Any]]:
        name = self.table.replace("'", "''")
        try:
            row = self.executor.aggregate_row(
                f"SELECT SYSTEM$LAST_CHANGE_COMMIT_TIME('{name}') AS last_change, "
                "TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZHTZM') AS read_at"
            )
            row = {str(k).lower(): v for k, v in (row or {}).items()}
            if row.get("last_change") is None:
                return None
            return {"last_change": str(row["last_change"]), "read_at": str(row["read_at"])}
        except Exception:  # noqa: BLE001 - a view, or not granted
            return None

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        if not last.get("last_change") or not last.get("read_at"):
            return _full("first check")
        if last["last_change"] == now["last_change"]:
            return _skip("nothing written since the last check")
        return {"scope": "changed", "since": last["read_at"], "reason": "rows changed since the last check"}

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        if step["scope"] != "changed":
            return None
        # The format is named: Snowflake takes a plain cast of this text as "not constant" and refuses it.
        since = str(step["since"]).replace("'", "").replace("T", " ")
        since = since if since[-6:-5] == " " else f"{since[:-5]} {since[-5:]}"
        return (
            f"(SELECT * FROM {self.table} CHANGES(INFORMATION => DEFAULT) "
            f"AT(TIMESTAMP => TO_TIMESTAMP_TZ('{since}', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM')) "
            "WHERE METADATA$ACTION = 'INSERT') AS _changed"
        )


def _utc(raw: Any) -> datetime:
    at = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    return at.astimezone(timezone.utc) if at.tzinfo else at.replace(tzinfo=timezone.utc)


class BigQueryChanges(Changes):
    """A BigQuery table's own record of its last change (no query), and the rows its change history
    gives since. The history lags by ten minutes and answers one day at a time: later changes wait
    for the next check, and several days are asked for one by one. A table without change history
    (``enable_change_history``) fails that read: the check then reads every row and says so."""

    kind = "bigquery"
    unknown = "a view or an outside table, so changes cannot be read"
    #: BigQuery needs ten minutes before a change can be read. One more for the two clocks.
    LAG = timedelta(minutes=11)
    DAY = timedelta(hours=23)

    def __init__(
        self, executor: Any, table: str, *, clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)
    ):
        self.executor, self.table, self.clock = executor, table, clock

    def state(self) -> Optional[Dict[str, Any]]:
        read_at = self.clock()
        try:
            got = self.executor.table_state(self.table)
        except Exception:  # noqa: BLE001 - not granted
            return None
        return {**got, "read_at": read_at.isoformat()} if got else None

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        if not last.get("modified") or not last.get("read_at"):
            return _full("first check")
        if last.get("table_id") != now.get("table_id"):
            return _full("the table was recreated")
        seen, modified = _utc(last["read_at"]), _utc(now["modified"])
        if modified <= seen and not now.get("streaming") and not last.get("streaming"):
            return _skip("nothing written since the last check")
        until = _utc(now["read_at"]) - self.LAG
        if until <= seen:
            return _full("rows changed in the last ten minutes, too recent for BigQuery's change history")
        return {
            "scope": "changed",
            "since": seen.isoformat(),
            "until": until.isoformat(),
            "reason": "rows changed since the last check",
        }

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        if step["scope"] != "changed":
            return None
        table = "`" + self.table.replace('"', "").replace("`", "") + "`"
        start, until, parts = _utc(step["since"]), _utc(step["until"]), []
        while start < until:
            end = min(start + self.DAY, until)
            parts.append(
                f"SELECT * FROM CHANGES(TABLE {table}, TIMESTAMP '{start.isoformat()}', TIMESTAMP '{end.isoformat()}') "
                "WHERE _CHANGE_TYPE IN ('INSERT', 'UPDATE')"
            )
            start = end
        return self.executor.verbatim("(" + " UNION ALL ".join(parts) + ") AS _changed")

    def remember(self, step: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        # Only what was read: the last minutes are left for the next check.
        return {**now, "read_at": step["until"]} if step["scope"] == "changed" else now


class IcebergChanges(Changes):
    """An Iceberg table read through a SQL engine that can list its data files (Athena).

    An Iceberg data file never changes: an inserted or updated row is always in a NEW file. So the
    files the last check did not see hold every changed row. Whether anything was written at all is
    in the catalog, so an unchanged table costs no query."""

    kind = "iceberg"
    unknown = "not an Iceberg table, so changes cannot be read"
    #: More files than this are not remembered one by one: every check reads every row.
    MAX_FILES = 20_000
    #: More new files than this are not named in one query.
    MAX_NEW = 500

    def __init__(self, executor: Any, table: str):
        self.executor, self.table = executor, table
        self.files: Optional[List[FileEntry]] = None
        self.kept: Optional[List[str]] = None

    def state(self) -> Optional[Dict[str, Any]]:
        try:
            return self.executor.table_state(self.table)
        except Exception:  # noqa: BLE001 - not granted
            return None

    def _list(self) -> List[FileEntry]:
        if self.files is None:
            self.files = self.executor.table_files(self.table, self.MAX_FILES + 1)
        return self.files

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        if not last.get("metadata"):
            return _full("first check")
        if last.get("table_id") != now.get("table_id"):
            return _full("the table was recreated")
        if last["metadata"] == now["metadata"]:
            self.kept = last.get("files")
            return _skip("nothing written since the last check")
        if last.get("files") is None:
            return _full(f"the table has more than {self.MAX_FILES:,} files, or they could not be listed")
        try:
            files = self._list()
        except Exception as exc:  # noqa: BLE001
            return _full(f"the table's list of files could not be read ({type(exc).__name__})")
        known = set(last["files"])
        new = [f[0] for f in files if _mark(f) not in known]
        if len(files) > self.MAX_FILES or len(new) > self.MAX_NEW:
            return _full(f"{len(new):,} new files, too many to read one by one")
        reason = "rows written since the last check" if new else "rows were removed, none were added"
        return {"scope": "changed", "new_files": new, "reason": reason}

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        if step["scope"] != "changed":
            try:  # BEFORE the rows are read: a file that lands meanwhile is then new next time
                self._list()
            except Exception:  # noqa: BLE001 - nothing to compare with next time: that check is full
                self.files = None
            return None
        if not step["new_files"]:
            return f"(SELECT * FROM {self.table} WHERE 1 = 0) AS _changed"
        names = ", ".join("'" + n.replace("'", "''") + "'" for n in step["new_files"])
        return f"""(SELECT * FROM {self.table} WHERE "$path" IN ({names})) AS _changed"""

    def remember(self, step: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        marks = self.kept
        if self.files is not None and len(self.files) <= self.MAX_FILES:
            marks = sorted(_mark(f) for f in self.files)
        return {**now, "files": marks}


#: How far back a check re-reads, for rows that arrived a little late or share a timestamp.
OVERLAP = timedelta(hours=1)


def _value(raw: Any) -> Any:
    """A MAX() as a datetime, date or int, whichever the column holds. None: not comparable."""
    if isinstance(raw, (datetime, date)) or raw is None:
        return raw
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    text = str(raw).strip()
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return date.fromisoformat(text) if len(text) == 10 else datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


class ColumnChanges(Changes):
    """Rows whose ``column`` is newer than the newest one the last check saw.

    The last hour before that is read again (``OVERLAP``), and so is every row with no value. Rows
    that arrived with an OLDER date than that are caught by counting: more rows than the new dates
    explain means some came in late, and every row is read. A deleted row leaves nothing to read;
    only a full check judges the table without it."""

    kind = "column"

    def __init__(self, executor: Any, table: str, column: str, *, overlap: timedelta = OVERLAP):
        self.executor, self.table, self.column, self.overlap = executor, table, column, overlap
        self.unknown = f"{column} could not be read as a date or number, so changes cannot be read"
        self.failed: Optional[str] = None

    @property
    def _col(self) -> str:
        return _quote(self.executor, self.column)

    def state(self) -> Optional[Dict[str, Any]]:
        try:
            row = self.executor.aggregate_row(
                f"SELECT MAX({self._col}) AS newest, COUNT(*) AS row_count FROM {self.table}"
            )
        except Exception as exc:  # noqa: BLE001 - the column was renamed or removed: read everything
            self.failed = f"{type(exc).__name__}: {str(exc)[:200]}"
            return None
        row = {str(k).lower(): v for k, v in (row or {}).items()}
        newest = _value(row.get("newest"))
        if newest is None:
            return None
        return {
            "column": self.column,
            "newest": newest if isinstance(newest, int) else newest.isoformat(),
            "row_count": int(row.get("row_count") or 0),
        }

    def _literal(self, value: Any) -> str:
        if isinstance(value, int):
            return str(value)
        if isinstance(value, datetime):
            if value.tzinfo and getattr(self.executor, "dialect", "") == "bigquery":
                # BigQuery never compares a moment (TIMESTAMP) with a clock reading (DATETIME).
                return f"CAST('{value.isoformat(sep=' ')}' AS TIMESTAMPTZ)"
            # The column's own clock, without the zone the driver may add: what MAX() returned.
            return f"CAST('{value.replace(tzinfo=None).isoformat(sep=' ')}' AS TIMESTAMP)"
        return f"CAST('{value.isoformat()}' AS DATE)"

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        if last.get("column") != self.column or last.get("newest") is None:
            return _full("first check")
        before, newest = _value(last["newest"]), _value(now["newest"])
        if type(before) is not type(newest):
            return _full(f"{self.column} changed type")
        if not isinstance(newest, int):
            at = newest if isinstance(newest, datetime) else datetime(newest.year, newest.month, newest.day)
            if at.replace(tzinfo=None) > datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=1):
                return _full(f"{self.column} holds a date in the future, so new rows cannot be told apart")
        if newest < before:
            return _full(f"the newest {self.column} went backwards")
        rows, rows_before = now["row_count"], int(last.get("row_count") or 0)
        if newest == before and rows == rows_before:
            return _skip(f"no newer {self.column} and the same number of rows")
        try:
            row = self.executor.aggregate_row(
                f"SELECT COUNT(*) AS newer FROM {self.table} WHERE {self._col} > {self._literal(before)}"
            )
            newer = int(next(iter((row or {}).values())))
        except Exception:  # noqa: BLE001
            return _full(f"{self.column} could not be compared with the last check")
        if rows > rows_before + newer:
            return _full(f"some new rows carry an older {self.column}")
        if isinstance(before, int):
            start: Any = before
        elif isinstance(before, datetime):
            start = before - self.overlap
        else:
            start = before - max(self.overlap, timedelta(days=1))
        return {
            "scope": "changed",
            "since": start if isinstance(start, int) else start.isoformat(),
            "reason": f"rows with a newer {self.column}",
        }

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        if step["scope"] != "changed":
            return None
        return (
            f"(SELECT * FROM {self.table} WHERE {self._col} >= {self._literal(_value(step['since']))} "
            f"OR {self._col} IS NULL) AS _changed"
        )


#: A folder with more files than this is not remembered file by file: every check reads it in full.
MAX_FILES_REMEMBERED = 50_000

#: ``(name relative to the folder, when it was last written, its size)``; either may be None.
FileEntry = Tuple[str, Any, Any]


def _mark(entry: FileEntry) -> str:
    return hashlib.sha256("|".join(str(p) for p in entry).encode("utf-8")).hexdigest()[:16]


class FileChanges(Changes):
    """Which files of a folder are new or different, by name, time written and size.

    ``load(names)`` fetches those files and returns ``(what to select from, the names it read)``. It
    may read fewer (a size limit): the rest stay unread in the memory, so the next check takes them.

    ``whole``: a rule judges the folder as one (a unique key). New files alone cannot answer it, so
    any change reads every file; an unchanged folder still costs only its listing."""

    kind = "files"
    unknown = "the storage does not say when its files were written"

    def __init__(self, files: Iterable[FileEntry], load: Callable[[List[str]], Tuple[str, List[str]]], *, whole=False):
        self.files, self.load, self.whole = list(files), load, whole
        self.read: List[str] = []

    def state(self) -> Optional[Dict[str, Any]]:
        if any(f[1] is None for f in self.files):
            return None
        if len(self.files) > MAX_FILES_REMEMBERED:
            self.unknown = f"more than {MAX_FILES_REMEMBERED:,} files, too many to remember one by one"
            return None
        return {"files": sorted(_mark(f) for f in self.files)}

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        if last.get("files") is None:
            return _full("first check")
        known = set(last["files"])
        new = [f[0] for f in self.files if _mark(f) not in known]
        if not new:
            gone = len(known - set(now["files"]))
            if gone and self.whole:
                return _full("files were removed, and a rule covers the whole folder")
            return {**_skip("no new or changed file" + (f" ({gone} removed)" if gone else "")), "removed": bool(gone)}
        if self.whole:
            return _full("files changed, and a rule covers the whole folder")
        return {
            "scope": "changed",
            "files": new,
            "reason": f"{len(new)} new or changed file{'s' if len(new) != 1 else ''}",
        }

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        names = step["files"] if step["scope"] == "changed" else [f[0] for f in self.files]
        where, self.read = self.load(names)
        return where

    def remember(self, step: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        read = set(self.read)
        keep = {_mark(f) for f in self.files if f[0] in read}
        if step["scope"] != "full":
            keep |= set(step.get("known") or ())
        return {"files": sorted(keep & set(now["files"]))}


class DeltaFileChanges(FileChanges):
    """A Delta table opened without a SQL engine (``deltalake``): which of its data files are new.

    A Delta file never changes: an inserted or updated row is always in a NEW file. So reading the
    files the last check did not see reads every changed row (and some unchanged ones beside them),
    with no change data feed to switch on. ``register(dataset)`` makes an Arrow dataset or table
    readable by the checker and returns what to select from. ``everything()`` returns the whole
    table the same way, for a full check."""

    kind = "delta_files"
    unknown = "the table's list of files could not be read"

    def __init__(self, table: Any, register: Callable[[Any], str], everything: Callable[[], str], *, whole=False):
        self.delta, self.register, self.everything = table, register, everything
        super().__init__([], self._read, whole=whole)

    def state(self) -> Optional[Dict[str, Any]]:
        try:
            actions = self.delta.get_add_actions(flatten=True)
            paths, times, sizes = (actions.column(c).to_pylist() for c in ("path", "modification_time", "size_bytes"))
            self.files = [(p, str(t), z) for p, t, z in zip(paths, times, sizes)]
            out = {"to_version": int(self.delta.version()), "table_id": str(self.delta.metadata().id)}
        except Exception:  # noqa: BLE001 - a table this reader does not understand: read all of it
            return None
        got = super().state()
        return {**out, **got} if got else None

    def since(self, last: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        if last.get("table_id") and last["table_id"] != now["table_id"]:
            return _full("the table was recreated")
        prev = last.get("to_version")
        if prev is not None and int(now["to_version"]) < int(prev):
            return _full("the table's history was rewritten")
        same = prev is not None and int(now["to_version"]) == int(prev)
        if same and set(last.get("files") or ()) >= set(now["files"]):
            return _skip(f"no change since version {prev}")
        step = super().since(last, now)
        if step["scope"] == "skip":  # only metadata was written, or rows were removed
            if int(now["to_version"]) != int(prev or 0) and self.whole:
                return _full("the table changed, and a rule covers the whole table")
            return {**_skip(f"no new rows since version {prev}"), "removed": True}
        if self.whole:
            return _full("the table changed, and a rule covers the whole table")
        if step["scope"] == "changed":
            step.update(from_version=int(prev) + 1 if prev is not None else None)
            step["reason"] = f"rows written since version {prev}"
        return step

    def _read(self, names: List[str]) -> Tuple[str, List[str]]:
        every = [f[0] for f in self.files]
        if set(names) == set(every):
            return self.everything(), every
        import pyarrow.dataset as pads

        want = set(names)
        whole = self.delta.to_pyarrow_dataset()
        parts = [f for f in whole.get_fragments() if any(str(f.path).endswith(n) for n in want)]
        if len(parts) != len(want):
            raise ValueError("the changed files could not be matched to the table's files")
        some = pads.FileSystemDataset(parts, whole.schema, whole.format, whole.filesystem)
        return self.register(some), names

    def relation(self, step: Dict[str, Any]) -> Optional[str]:
        try:
            return super().relation(step)
        except Exception as exc:  # noqa: BLE001 - e.g. deletion vectors: the files alone are not the rows
            if step["scope"] != "changed":
                raise
            step.update(_full(f"its changed rows could not be read on their own ({type(exc).__name__})"))
            return super().relation(step)

    def remember(self, step: Dict[str, Any], now: Dict[str, Any]) -> Dict[str, Any]:
        return {**super().remember(step, now), "to_version": now["to_version"], "table_id": now["table_id"]}


def for_table(executor: Any, table: str, changed_column: Optional[str] = None) -> List[Changes]:
    """The ways a table in a database can say what changed, first choice first: the column a person
    named, else the platform's own record of it."""
    dialect = str(getattr(executor, "dialect", "") or "")
    ways: List[Changes] = []
    if changed_column:
        ways.append(ColumnChanges(executor, table, changed_column))
    if dialect == "snowflake":
        ways.append(SnowflakeChanges(executor, table))
    elif dialect == "bigquery":
        ways.append(BigQueryChanges(executor, table))
    elif dialect == "athena":
        ways.append(IcebergChanges(executor, table))
    elif dialect in ("", "spark", "databricks"):
        ways.append(DeltaChanges(executor, table))
    return ways


def current(ways: Iterable[Changes]) -> Tuple[Optional[Changes], Optional[Dict[str, Any]], str]:
    """``(the first way that can say, its state, why none can)``."""
    reason = "nothing here says when its rows changed"
    for way in ways:
        state = way.state()
        if state is not None:
            return way, {"kind": way.kind, **state}, ""
        reason = way.unknown
    return None, None, reason


def plan(
    *,
    last: Optional[Dict[str, Any]],
    way: Optional[Changes],
    now: Optional[Dict[str, Any]],
    fingerprint: Optional[str],
    now_iso: str,
    full_every_days: int = FULL_EVERY_DAYS,
    cannot: str = "",
) -> Dict[str, Any]:
    """Full, changed or skip, and why: the one decision for every source.

    ``last`` is the last check's memory, with the state it ended at in ``change_state``.

    full: the source cannot say what changed; no earlier check; the data itself was replaced; the
    rules changed (old rows were never judged by the new rules); or the last full check is
    ``full_every_days`` old. A rule that was failing forces a full check once anything changed, so a
    recovery is reported only when the whole table passes. skip: nothing changed."""
    if way is None or now is None:
        return _full(cannot or "this source cannot say what changed")
    before = (last or {}).get("change_state")
    if last and not before and last.get("to_version") is not None:  # a memory from before 2.12
        before = {"kind": "delta", "to_version": last["to_version"], "table_id": last.get("table_id")}
    if not last or not before:
        return _full("first check")
    if before.get("kind") != way.kind or (way.kind == "column" and before.get("column") != now.get("column")):
        return _full("changes are now read in another way than last time")
    step = way.since(before, now)
    # What the data says wins: after a rebuild nothing remembered means anything.
    if step["scope"] == "full":
        return step
    if fingerprint and last.get("rules_fingerprint") and last["rules_fingerprint"] != fingerprint:
        return _full("the rules changed")
    try:
        age = (datetime.fromisoformat(str(now_iso)) - datetime.fromisoformat(str(last.get("last_full_at")))).days
    except (TypeError, ValueError):
        age = full_every_days
    if age >= full_every_days:
        return _full(f"last full check {age} days ago")
    if step["scope"] == "changed" or step.get("removed"):
        if any(v.get("status") == "failed" for v in last.get("verdicts") or []):
            # A failing rule's bad rows are older than the change: new rows passing says nothing
            # about them. Only a full check can say the table passes again.
            return _full("a rule was failing, so every row is checked to see if it was fixed")
    if before.get("files") is not None:
        step["known"] = before["files"]
    return step
