"""Database ingestion, found against real Azure SQL and Azure PostgreSQL (2026-10-07).

1. `load_mode: incremental` never advanced: the database reader never recorded the highest
   watermark value, and the run-log lookup skipped every run logged without a status
   (`status != 'failed'` is NULL). Every "incremental" run re-read the whole table.
2. A watermark from a timestamp WITHOUT a time zone was read as local time.
3. DuckDB could not read any database (`postgres_scan(uri, table)` no longer exists) and ignored
   source.query / projection / the incremental filter.
4. A bare `mssql://` URI gave SQLAlchemy no ODBC driver, so chunked (`fetch_size`) reads failed.
"""

import datetime as dt
import sqlite3

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core.processor import _sqlalchemy_db_uri
from lakelogic.core.run_log import get_last_run_watermark, write_run_log

pytest.importorskip("duckdb")


def _contract(db_path, run_log_db, **source):
    return {
        "version": "1.0.0",
        "dataset": "rides",
        "info": {"title": "rides"},
        "source": {"type": "database", "path": f"sqlite:///{db_path.as_posix()}", **source},
        "model": {
            "fields": [
                {"name": "ride_id", "type": "long", "required": True},
                {"name": "status", "type": "string"},
                {"name": "updated_at", "type": "timestamp"},
            ]
        },
        "metadata": {"run_log_table": "run_log", "run_log_backend": "duckdb", "run_log_database": str(run_log_db)},
    }


def _run(contract):
    proc = DataProcessor(engine="duckdb", contract=contract)
    good, bad = proc.run_source()[:2]
    write_run_log(proc.last_report, proc.contract, engine_name="duckdb")  # what the pipeline runner does
    return (good if isinstance(good, pl.DataFrame) else good.pl()).height


def test_incremental_database_load_reads_only_new_and_changed_rows(tmp_path):
    db = tmp_path / "src.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE rides (ride_id INTEGER PRIMARY KEY, status TEXT, updated_at TEXT)")
    con.executemany("INSERT INTO rides VALUES (?, ?, ?)", [(i, "completed", "2026-10-01 09:00:00") for i in range(20)])
    con.commit()
    c = _contract(db, tmp_path / "log.duckdb", load_mode="incremental", watermark_field="updated_at")
    assert _run(c) == 20
    con.executemany(
        "INSERT INTO rides VALUES (?, ?, ?)", [(100 + i, "completed", "2026-10-01 10:00:00") for i in range(5)]
    )
    con.execute("UPDATE rides SET status = 'refunded', updated_at = '2026-10-01 10:01:00' WHERE ride_id < 3")
    con.commit()
    assert _run(c) == 8  # 5 new + 3 changed, not the whole table
    assert _run(c) == 0
    con.close()


def test_run_log_lookup_counts_a_run_logged_without_a_status(tmp_path):
    import duckdb

    db = tmp_path / "log.duckdb"
    con = duckdb.connect(str(db))
    con.execute(
        "CREATE TABLE run_log (dataset VARCHAR, contract VARCHAR, stage VARCHAR, status VARCHAR, "
        "data_layer VARCHAR, max_source_mtime DOUBLE)"
    )
    con.execute("INSERT INTO run_log VALUES ('rides', 'rides', 'default', NULL, NULL, 42.0)")
    con.close()
    contract = type(
        "C",
        (),
        {
            "metadata": {"run_log_table": "run_log", "run_log_backend": "duckdb", "run_log_database": str(db)},
            "_base_path": None,
        },
    )()
    assert get_last_run_watermark(contract, "rides", "default", dataset="rides") == 42.0


def test_a_timestamp_without_a_time_zone_is_a_utc_watermark():
    proc = object.__new__(DataProcessor)
    proc._source_max_mtime = None
    proc.contract = type("C", (), {"source": type("S", (), {"watermark_field": "t"})()})()
    proc._capture_db_watermark(pl.DataFrame({"t": [dt.datetime(2026, 10, 1, 9, 0), dt.datetime(2026, 10, 1, 8, 0)]}))
    assert proc._source_max_mtime == dt.datetime(2026, 10, 1, 9, 0, tzinfo=dt.timezone.utc).timestamp()
    proc._capture_db_watermark(pl.DataFrame({"t": [dt.datetime(2026, 9, 1)]}))  # an earlier chunk
    assert proc._source_max_mtime == dt.datetime(2026, 10, 1, 9, 0, tzinfo=dt.timezone.utc).timestamp()


def test_a_bare_mssql_uri_gets_an_odbc_driver_for_sqlalchemy():
    out = _sqlalchemy_db_uri("mssql://u:p%21@h.database.windows.net:1433/db?encrypt=true")
    assert out.startswith("mssql+pyodbc://u:p%21@h.database.windows.net:1433/db?")
    assert "driver=ODBC+Driver" in out and "Encrypt=yes" in out and "encrypt=true" not in out
    # Our extras install psycopg2 and PyMySQL; SQLAlchemy's own defaults are other drivers.
    assert _sqlalchemy_db_uri("postgresql://u:p@h/db") == "postgresql+psycopg2://u:p@h/db"
    assert _sqlalchemy_db_uri("postgres://u:p@h/db") == "postgresql+psycopg2://u:p@h/db"
    assert _sqlalchemy_db_uri("postgresql+psycopg://u:p@h/db") == "postgresql+psycopg://u:p@h/db"
    assert _sqlalchemy_db_uri("mysql://u:p@h/db") == "mysql+pymysql://u:p@h/db"


# ── Native SQL Server CDC (found against Azure SQL S3, 2026-10-07) ─────────────


def _cdc_proc(monkeypatch, row):
    """A processor whose LSN-range query returns ``row`` (no SQL Server needed)."""
    monkeypatch.setattr(pl, "read_database_uri", lambda q, uri: pl.DataFrame([row]))
    return object.__new__(DataProcessor)


def test_cdc_range_starts_at_the_capture_minimum_when_the_watermark_is_older(monkeypatch):
    p = _cdc_proc(monkeypatch, {"min_lsn": "0x00000050", "max_lsn": "0x00000090", "from_lsn": "0x00000010"})
    # The watermark maps to an LSN BEFORE this capture instance existed: SQL Server would refuse
    # that range, so it is clamped to the capture's own minimum.
    assert p._sqlserver_cdc_lsn_range("mssql://x", "dbo_rides", "2026-10-01 09:00:00.000000") == (
        "0x00000050",
        "0x00000090",
    )


def test_cdc_range_is_none_when_nothing_changed_after_the_watermark(monkeypatch):
    p = _cdc_proc(monkeypatch, {"min_lsn": "0x00000050", "max_lsn": "0x00000090", "from_lsn": None})
    assert p._sqlserver_cdc_lsn_range("mssql://x", "dbo_rides", "2026-10-07 21:00:00.000000") is None


def test_the_cdc_query_carries_the_commit_time_used_as_the_watermark():
    p = object.__new__(DataProcessor)
    q = p._build_cdc_query("azuresql", "rides", '"ride_id"', "dbo_rides", lsn_range=("0x01", "0x02"))
    assert "fn_cdc_get_all_changes_dbo_rides(0x01, 0x02, 'all')" in q
    assert "fn_cdc_map_lsn_to_time(__$start_lsn) AS _lakelogic_cdc_ts" in q


def test_a_native_cdc_contract_needs_no_op_field_of_its_own():
    p = DataProcessor(
        engine="polars",
        contract={
            "version": "1.0.0",
            "dataset": "r",
            "info": {"title": "r"},
            "source": {
                "type": "database",
                "path": "mssql://u:p@h/db",
                "load_mode": "cdc",
                "options": {"cdc_provider": "azuresql"},
            },
            "model": {"fields": [{"name": "ride_id", "type": "long"}]},
        },
    )
    assert p.contract.source.cdc_op_field == "_lakelogic_cdc_op"
    assert p.contract.source.cdc_delete_values == ["delete"]


def test_polars_casts_space_separated_timestamps_instead_of_quarantining_them():
    # "2026-10-01 09:00:00" (SQL/Excel/MongoDB text) became NULL on Polars and was quarantined.
    p = DataProcessor(
        engine="polars",
        contract={
            "version": "1.0.0",
            "dataset": "r",
            "info": {"title": "r"},
            "model": {"fields": [{"name": "t", "type": "timestamp"}, {"name": "d", "type": "date"}]},
        },
    )
    src = pl.DataFrame(
        {
            "t": ["2026-10-01 09:00:00", "2026-10-01T09:00:00.5Z", "2026-10-01", "nope"],
            "d": ["2026-10-01", "2026-10-01 09:00:00", "2026-10-01", "2026-10-01"],
        }
    )
    good, bad = p.run(src)[:2]
    assert good.height == 3 and bad.height == 1
    assert good["t"][0] == dt.datetime(2026, 10, 1, 9, 0)
    assert good["d"][1] == dt.date(2026, 10, 1)


def test_a_missing_import_in_batched_reads_names_the_real_module(tmp_path, monkeypatch):
    """Batched reads used to report ANY ImportError as "requires SQLAlchemy". With SQLAlchemy
    installed but `greenlet` missing (polars' reader imports sqlalchemy.ext.asyncio), users were
    sent to install a package they already had (examples/colab/06_integrations)."""
    db = tmp_path / "rides.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE rides (ride_id INTEGER, status TEXT, updated_at TEXT)")
    con.execute("INSERT INTO rides VALUES (1, 'done', '2026-10-01 10:00:00')")
    con.commit()
    con.close()
    contract = _contract(db, tmp_path / "log.duckdb", options={"fetch_size": 10})

    def _no_greenlet(*_a, **_k):
        raise ModuleNotFoundError("No module named 'greenlet'", name="greenlet")

    monkeypatch.setattr(pl, "read_database", _no_greenlet)
    proc = DataProcessor(engine="polars", contract=contract)
    with pytest.raises(ImportError, match="could not import greenlet") as exc:
        proc.run_source()
    assert "requires SQLAlchemy" not in str(exc.value)


class _NoExtension:
    """A DuckDB connection on a machine that cannot load downloaded extensions."""

    def execute(self, statement):
        import duckdb

        raise duckdb.IOException("Extension could not be loaded: blocked by policy")

    def close(self):
        pass


def test_a_blocked_duckdb_extension_still_reads_the_database(tmp_path, monkeypatch):
    """Incremental filter and projection included: the same query runs in the database."""
    import duckdb

    db = tmp_path / "src.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE rides (ride_id INTEGER PRIMARY KEY, status TEXT, updated_at TEXT)")
    con.executemany("INSERT INTO rides VALUES (?, ?, ?)", [(i, "completed", "2026-10-01 09:00:00") for i in range(4)])
    con.commit()
    con.close()
    real = duckdb.connect
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: real(*a, **k) if a or k else _NoExtension())
    from lakelogic.core.processor import _duckdb_with_extension

    assert _duckdb_with_extension("sqlite") is None
    monkeypatch.setattr("lakelogic.core.processor._duckdb_with_extension", lambda ext: None)
    monkeypatch.setattr(duckdb, "connect", real)
    c = _contract(db, tmp_path / "log.duckdb", load_mode="incremental", watermark_field="updated_at")
    assert _run(c) == 4
    assert _run(c) == 0


def test_a_missing_table_is_still_an_error(tmp_path):
    """Only the extension falls back; a real problem with the source is reported."""
    db = tmp_path / "empty.db"
    sqlite3.connect(db).close()
    c = _contract(db, tmp_path / "log.duckdb", load_mode="incremental", watermark_field="updated_at")
    with pytest.raises(RuntimeError, match="database extraction failed"):
        _run(c)


@pytest.mark.parametrize("scheme, quote", [("mysql", "`"), ("mariadb", "`"), ("postgresql", '"')])
def test_columns_are_quoted_the_way_the_database_reads_them(tmp_path, monkeypatch, scheme, quote):
    """MySQL reads "id" as text, so every MySQL read failed (found on a real server, 2026-12-25)."""
    seen = []

    def read(query, uri):
        seen.append(query)
        return pl.DataFrame({"ride_id": [1], "status": ["a"], "updated_at": ["2026-10-01 09:00:00"]})

    monkeypatch.setattr("lakelogic.core.processor._read_database", read)
    c = _contract(tmp_path / "x.db", tmp_path / "log.duckdb")
    c["source"]["path"] = f"{scheme}://u:p@h/db"
    DataProcessor(engine="polars", contract=c).run_source()
    q = quote
    assert seen[0].startswith(f"SELECT {q}ride_id{q}, {q}status{q}, {q}updated_at{q} FROM {q}rides{q}")


def test_a_database_read_needs_no_connectorx(tmp_path, monkeypatch):
    """ConnectorX is in none of our extras; without it the installed Python driver reads."""

    def missing(*a, **k):
        raise ModuleNotFoundError("required package 'connectorx' not found")

    monkeypatch.setattr(pl, "read_database_uri", missing)
    from lakelogic.core.processor import _read_database

    with pytest.raises(ImportError, match=r"lakelogic\[sql\]"):
        monkeypatch.setitem(__import__("sys").modules, "sqlalchemy", None)
        _read_database("SELECT 1", "oracle://u:p@h/db")


def test_an_extension_that_cannot_load_says_which_and_what_to_do():
    from lakelogic.engines.duckdb_version import ExtensionUnavailable, load_extension

    class Blocked:
        def execute(self, statement):
            import duckdb

            raise duckdb.IOException("blocked by policy")

    with pytest.raises(ExtensionUnavailable, match="'ducklake' extension.*INSTALL ducklake"):
        load_extension(Blocked(), "ducklake")


def test_extensions_load_from_the_folder_and_mirror_the_company_set(monkeypatch, tmp_path):
    from lakelogic.engines.duckdb_version import load_extension

    ran = []
    con = type("Con", (), {"execute": lambda self, statement: ran.append(statement)})()
    monkeypatch.setenv("LAKELOGIC_DUCKDB_EXTENSION_DIR", str(tmp_path / "it's approved"))
    monkeypatch.setenv("LAKELOGIC_DUCKDB_EXTENSION_REPOSITORY", "https://mirror.internal/duckdb")
    load_extension(con, "ducklake")
    assert ran[0].startswith("SET extension_directory = '") and "it''s approved" in ran[0]
    assert ran[1] == "SET custom_extension_repository = 'https://mirror.internal/duckdb'"
    assert ran[2:] == ["LOAD ducklake"]  # already there: nothing is downloaded
