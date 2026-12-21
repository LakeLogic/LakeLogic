"""Reading DuckDB results in a way that works on DuckDB 1 and DuckDB 2.

DuckDB 2 removed ``fetchone`` from query results (``con.sql``), and a result of ``con.execute`` that is
not read to its end keeps the connection busy: the next query on it is refused. ``fetchone`` leaves
one unread even when there was only one row. Read DuckDB rows through these instead.
"""

from __future__ import annotations

import re
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, List, Optional, Tuple


def _installed() -> Tuple[int, ...]:
    """DuckDB's version without importing it: a Spark job that never uses DuckDB should not load it."""
    try:
        return tuple(int(n) for n in version("duckdb").split(".")[:2])
    except (PackageNotFoundError, ValueError):
        return (1, 5)


_VERSION = _installed()
_NEW_LAMBDA = _VERSION >= (1, 3)
IS_DUCKDB_2 = _VERSION >= (2, 0)
#: ``:memory:`` and ``md:...``; a drive letter (``C:\\...``) is a file.
_NOT_A_FILE = re.compile(r":|[A-Za-z_]{2,}:")


def each(var: str, body: str) -> str:
    """A SQL lambda: ``lambda x: body``, or ``x -> body`` before DuckDB 1.3. DuckDB 2 refuses the arrow."""
    return f"lambda {var}: {body}" if _NEW_LAMBDA else f"{var} -> {body}"


def first_row(result: Any) -> Optional[tuple]:
    """The first row, or None. For queries that return one row or a few: the rest are read too."""
    rows = result.fetchall()
    return rows[0] if rows else None


def up_to(result: Any, limit: int) -> List[tuple]:
    """At most ``limit`` rows; the rest of the result is cancelled, not read."""
    rows = result.fetchmany(limit)
    if hasattr(result, "abort"):
        result.abort()
    return rows


def open_file(path: Any) -> Any:
    """Connect to a DuckDB file to write, creating it if needed in the format every DuckDB reads.

    A file DuckDB 2 creates by itself cannot be opened by DuckDB 1, so a run log written by one
    machine would be unreadable on another. The format is set on an empty file that is then closed:
    two connections to one file must be opened with the same settings. A file keeps its format."""
    import duckdb

    name = str(path)
    is_file = bool(name) and not _NOT_A_FILE.match(name)
    if IS_DUCKDB_2 and is_file and not Path(name).exists():
        duckdb.connect(name, config={"storage_compatibility_version": "v1.0.0"}).close()
    return duckdb.connect(database=name)
