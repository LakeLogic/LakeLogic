"""What changed since the last check, for every kind of source (owner, 2026-12-12): one decision,
and never a wrong "nothing changed"."""

from datetime import datetime

import duckdb
import pytest

from lakelogic.core import changes as ch

NOW = "2026-12-12T10:00:00+00:00"


class Duck:
    dialect = "duckdb"

    def __init__(self, con):
        self.con, self.asked = con, []

    def aggregate_row(self, sql):
        self.asked.append(sql)
        cur = self.con.execute(sql)
        return dict(zip([d[0] for d in cur.description], cur.fetchone()))


def _memory(state, **more):
    return {
        "change_state": state,
        "last_full_at": "2026-12-11T10:00:00+00:00",
        "rules_fingerprint": "f",
        "verdicts": [{"status": "passed"}],
        **more,
    }


def _plan(way, last_state=None, now=None, **more):
    found, state, cannot = ch.current([way]) if now is None else (way, now, "")
    return ch.plan(
        last=_memory(last_state, **more) if last_state else None,
        way=found,
        now=state,
        fingerprint="f",
        now_iso=NOW,
        cannot=cannot,
    ), state


# ── a "last updated" column ──────────────────────────────────────────────────


@pytest.fixture
def table():
    con = duckdb.connect()
    con.execute("CREATE TABLE t (id INT, updated_at TIMESTAMP)")
    con.execute("INSERT INTO t VALUES (1,'2026-12-01 08:00'),(2,'2026-12-10 12:00')")
    return Duck(con)


def _ids(executor, way, step):
    return sorted(r[0] for r in executor.con.execute(f"SELECT id FROM {way.relation(step)}").fetchall())


def test_only_newer_rows_and_the_hour_before_are_read(table):
    way = ch.ColumnChanges(table, "t", "updated_at")
    first, state = _plan(way)
    assert first["scope"] == "full" and first["reason"] == "first check"
    assert _plan(way, state)[0]["scope"] == "skip"
    table.con.execute("INSERT INTO t VALUES (3,'2026-12-11 09:00'),(4,'2026-12-10 12:00')")
    # 4 shares the last timestamp: counted as one row the newer dates do not explain, so all are read.
    assert "older updated_at" in _plan(way, state)[0]["reason"]
    table.con.execute("DELETE FROM t WHERE id = 4")
    step, _ = _plan(way, state)
    assert step["scope"] == "changed" and _ids(table, way, step) == [2, 3]


def test_an_updated_row_is_read_again(table):
    way = ch.ColumnChanges(table, "t", "updated_at")
    _, state = _plan(way)
    table.con.execute("UPDATE t SET updated_at = '2026-12-11 01:00' WHERE id = 1")
    step, _ = _plan(way, state)
    assert step["scope"] == "changed" and 1 in _ids(table, way, step)


def test_a_row_that_arrives_late_is_never_missed(table):
    way = ch.ColumnChanges(table, "t", "updated_at")
    _, state = _plan(way)
    table.con.execute("INSERT INTO t VALUES (5,'2026-11-01 08:00')")
    assert _plan(way, state)[0]["scope"] == "full", "older than the last check, and no newer row at all"
    table.con.execute("INSERT INTO t VALUES (6,'2026-12-11 08:00')")
    assert _plan(way, state)[0]["scope"] == "full", "hidden behind a newer row"


def test_a_row_with_no_date_is_always_read(table):
    way = ch.ColumnChanges(table, "t", "updated_at")
    table.con.execute("INSERT INTO t VALUES (7, NULL)")
    _, state = _plan(way)
    table.con.execute("INSERT INTO t VALUES (8,'2026-12-11 08:00')")
    step, _ = _plan(way, state)
    assert _ids(table, way, step) == [2, 7, 8]


@pytest.mark.parametrize(
    "sql,said",
    [
        ("UPDATE t SET updated_at = '2099-01-01'", "in the future"),
        ("UPDATE t SET updated_at = '2026-01-01'", "went backwards"),
        ("ALTER TABLE t RENAME updated_at TO changed", "could not be read"),
        ("DELETE FROM t", "could not be read"),
    ],
)
def test_a_column_that_cannot_be_trusted_means_every_row(table, sql, said):
    way = ch.ColumnChanges(table, "t", "updated_at")
    _, state = _plan(way)
    table.con.execute(sql)
    step, _ = _plan(way, state)
    assert step["scope"] == "full" and said in step["reason"]


@pytest.mark.parametrize(
    "kind,values,later", [("DATE", ("2026-12-01", "2026-12-10"), "2026-12-11"), ("BIGINT", (10, 20), 21)]
)
def test_dates_and_numbers_work_too(kind, values, later):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t (id INT, v {kind})")
    con.execute(f"INSERT INTO t VALUES (1,'{values[0]}'),(2,'{values[1]}')")
    duck = Duck(con)
    way = ch.ColumnChanges(duck, "t", "v")
    _, state = _plan(way)
    con.execute(f"INSERT INTO t VALUES (3,'{later}')")
    step, _ = _plan(way, state)
    assert step["scope"] == "changed" and _ids(duck, way, step) == [2, 3]


# ── files ────────────────────────────────────────────────────────────────────


def _folder(files, whole=False, limit=None):
    read = []

    def load(names):
        read.append(list(names))
        return "_src", list(names)[:limit]

    return ch.FileChanges(files, load, whole=whole), read


A, B = ("a.csv", 100.0, 5), ("b.csv", 200.0, 5)


def _checked(way, last=None):
    step, state = _plan(way, last)
    if step["scope"] != "skip":
        way.relation(step)
    return step, {"kind": "files", **way.remember(step, state)}


def test_only_new_and_changed_files_are_fetched():
    way, _ = _folder([A, B])
    _, state = _checked(way)
    way, read = _folder([A, ("b.csv", 300.0, 5), ("c.csv", 1.0, 5)])
    step, state = _checked(way, state)
    assert step["scope"] == "changed" and read == [["b.csv", "c.csv"]]
    way, read = _folder([A, ("b.csv", 300.0, 5)])  # c was deleted
    step, state = _checked(way, state)
    assert step["scope"] == "skip" and "1 removed" in step["reason"] and not read
    way, _ = _folder([A, ("b.csv", 300.0, 5)])
    assert _checked(way, state)[0]["scope"] == "skip", "an unchanged folder stays remembered"


def test_files_left_unread_by_a_limit_come_next_time():
    files = [(f"{i}.csv", 1.0, 1) for i in range(5)]
    way, _ = _folder(files, limit=2)
    _, state = _checked(way)
    way, read = _folder(files, limit=2)
    _, state = _checked(way, state)
    assert read == [["2.csv", "3.csv", "4.csv"]]
    way, read = _folder(files, limit=2)
    _, state = _checked(way, state)
    assert read == [["4.csv"]]
    way, read = _folder(files, limit=2)
    assert _checked(way, state)[0]["scope"] == "skip" and not read


def test_a_rule_over_the_whole_folder_reads_it_all_when_anything_changed():
    way, _ = _folder([A, B], whole=True)
    _, state = _checked(way)
    way, read = _folder([A, B], whole=True)
    assert _checked(way, state)[0]["scope"] == "skip" and not read
    way, read = _folder([A, B, ("c.csv", 1.0, 1)], whole=True)
    assert _checked(way, state)[0]["scope"] == "full" and read == [["a.csv", "b.csv", "c.csv"]]
    way, _ = _folder([A], whole=True)
    assert _checked(way, state)[0]["scope"] == "full", "a removed file changes a count or a key"


def test_storage_that_gives_no_times_is_read_in_full():
    way, _ = _folder([("a.csv", None, 5)])
    step, _ = _plan(way)
    assert step["scope"] == "full" and "does not say when" in step["reason"]


# ── the one decision ─────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "way,before,after",
    [
        (ch.DeltaChanges(None, "t"), {"to_version": 3}, {"to_version": 4}),
        (ch.SnowflakeChanges(None, "t"), {"last_change": "1", "read_at": "x"}, {"last_change": "2", "read_at": "y"}),
        (_folder([B])[0], {"files": ["x"]}, {"files": ["y"]}),
    ],
)
def test_every_source_takes_the_same_decision(way, before, after):
    before, after = {"kind": way.kind, **before}, {"kind": way.kind, **after}

    def decide(**more):
        return _plan(way, before, after, **more)[0]

    assert decide()["scope"] == "changed"
    assert decide(rules_fingerprint="other")["reason"] == "the rules changed"
    assert decide(last_full_at="2026-12-01T00:00:00+00:00")["reason"] == "last full check 11 days ago"
    assert "was failing" in decide(verdicts=[{"status": "failed"}])["reason"]
    other = {"kind": "column" if way.kind != "column" else "delta"}
    assert _plan(way, other, after)[0]["scope"] == "full", "another way's memory means nothing"


def test_a_memory_saved_before_this_module_still_works():
    last = {"to_version": 3, "table_id": "a", "rules_fingerprint": "f", "last_full_at": "2026-12-11T10:00:00+00:00"}
    step = ch.plan(
        last=last,
        way=ch.DeltaChanges(None, "t"),
        fingerprint="f",
        now_iso=NOW,
        now={"kind": "delta", "to_version": 5, "table_id": "a"},
    )
    assert (step["scope"], step["from_version"]) == ("changed", 4)


def test_the_column_a_person_named_comes_before_the_platforms_own_record():
    class Dialect:
        def __init__(self, d):
            self.dialect = d

    kinds = {
        d: [w.kind for w in ch.for_table(Dialect(d), "t", "updated_at")] for d in ("databricks", "snowflake", "denodo")
    }
    assert kinds == {"databricks": ["column", "delta"], "snowflake": ["column", "snowflake"], "denodo": ["column"]}
    assert ch.for_table(Dialect("denodo"), "t") == []


def test_snowflake_reads_inserted_rows_since_the_last_read():
    way = ch.SnowflakeChanges(None, "D.S.T")
    sql = way.relation({"scope": "changed", "since": datetime(2026, 12, 12).isoformat()})
    assert "CHANGES(INFORMATION => DEFAULT)" in sql and "METADATA$ACTION = 'INSERT'" in sql


# ── the whole check ──────────────────────────────────────────────────────────


class Memory:
    def __init__(self):
        self.kept = None

    def last(self, dataset):
        return self.kept

    def record(self, payload, *, table):
        from lakelogic.core.rule_check import memory_from_payload

        self.kept = memory_from_payload(payload, self.kept)


CONTRACT = {"dataset": "t", "quality": {"row_rules": [{"name": "has_id", "sql": "id IS NOT NULL"}]}}


def test_a_check_by_column_reads_the_new_rows_and_finds_the_bad_one(table):
    from lakelogic.core.rule_check import check_contract

    memory = Memory()

    def check(**more):
        out = check_contract(CONTRACT, table="t", executor=table, memory=memory, changed_column="updated_at", **more)
        return out["scope"]["scope"], out["result"]["rows_checked"], out["result"]["rule_results"][0]["status"], out

    assert check()[:3] == ("full", 2, "passed")
    assert check()[:3] == ("unchanged", 0, "passed")
    table.con.execute("INSERT INTO t VALUES (NULL,'2026-12-11 09:00')")
    scope, rows, status, out = check()
    assert (scope, rows, status) == ("changed", 2, "failed")
    meta = out["payload"]["metadata"]
    assert meta["changes_from"] == "column" and "newer updated_at" in meta["scope_reason"]
    assert "change_state" not in meta, "where the data stood is for the memory, not the wire"
    table.con.execute("UPDATE t SET id = 3, updated_at = '2026-12-11 10:00' WHERE id IS NULL")
    assert check()[:3] == ("full", 3, "passed"), "a fixed rule is only reported after every row was read"


def test_a_check_of_a_folder_reads_only_the_new_file():
    from lakelogic.core.rule_check import check_contract

    con, memory, read = duckdb.connect(), Memory(), []
    rows = {"a.csv": "(1)", "b.csv": "(2)", "c.csv": "(NULL)"}

    def load(names):
        read.append(names)
        con.execute(f"CREATE OR REPLACE TABLE _src AS SELECT * FROM (VALUES {','.join(rows[n] for n in names)}) v(id)")
        return "_src", names

    def check(*names):
        way = ch.FileChanges([(n, 1.0, 1) for n in names], load)
        return check_contract(CONTRACT, table="_src", duckdb_con=con, memory=memory, ways=[way])

    assert check("a.csv", "b.csv")["scope"]["scope"] == "full"
    assert check("a.csv", "b.csv")["scope"]["scope"] == "unchanged"
    out = check("a.csv", "b.csv", "c.csv")
    assert out["scope"]["scope"] == "changed" and out["result"]["rule_results"][0]["status"] == "failed"
    assert read == [["a.csv", "b.csv"], ["c.csv"]]


def test_changed_rows_that_cannot_be_read_mean_every_row_and_why():
    from lakelogic.core.rule_check import check_contract

    class Snow(Duck):
        dialect, n = "snowflake", 0

        def aggregate_row(self, sql):
            if "LAST_CHANGE" in sql:
                self.n += 1
                return {"LAST_CHANGE": self.n, "READ_AT": "2026-12-12T00:00:00+00:00"}
            return super().aggregate_row(sql)

    con, memory = duckdb.connect(), Memory()
    con.execute("CREATE TABLE t AS SELECT 1 AS id")
    snow = Snow(con)
    for _ in range(2):
        out = check_contract(CONTRACT, table="t", executor=snow, memory=memory)
    assert out["scope"] == {
        "scope": "full",
        "reason": "change tracking is off for the table, or does not reach back to the last check",
    }


# ── a Delta table opened without a SQL engine (Fabric) ───────────────────────

pa = pytest.importorskip("pyarrow")
deltalake = pytest.importorskip("deltalake")


def _delta_check(path, memory, contract=None, whole=False):
    from lakelogic.core.rule_check import check_contract

    con, read = duckdb.connect(), []
    table = deltalake.DeltaTable(path)

    def register(dataset):
        read.append(dataset.count_rows())
        con.register("_part", dataset)
        return "_part"

    way = ch.DeltaFileChanges(table, register, lambda: register(table.to_pyarrow_dataset()), whole=whole)
    out = check_contract(contract or CONTRACT, table="t", duckdb_con=con, memory=memory, ways=[way])
    return out, read


def test_a_delta_table_reads_only_the_files_written_since(tmp_path):
    path, memory = str(tmp_path / "t"), Memory()
    rows = lambda *ids: pa.table({"id": pa.array(ids, pa.int64()), "area": ["n"] * len(ids)})  # noqa: E731
    deltalake.write_deltalake(path, rows(1, 2, 3), partition_by=["area"])
    out, read = _delta_check(path, memory)
    assert out["scope"]["scope"] == "full" and read == [3]

    out, read = _delta_check(path, memory)
    assert out["scope"]["scope"] == "unchanged" and read == []

    deltalake.write_deltalake(path, rows(4, None), mode="append")
    out, read = _delta_check(path, memory)
    assert (out["scope"]["scope"], read, out["scope"]["from_version"]) == ("changed", [2], 1)
    assert [r["failed_rows"] for r in out["result"]["rule_results"]] == [1], "the planted bad row is found"

    out, read = _delta_check(path, memory)
    assert out["scope"]["scope"] == "unchanged", "nothing written: the failure still stands"
    assert out["result"]["rule_results"][0]["status"] == "failed"

    deltalake.DeltaTable(path).delete("id is null")
    out, read = _delta_check(path, memory)
    assert out["scope"]["scope"] == "full" and out["result"]["rule_results"][0]["status"] == "passed"

    import shutil

    shutil.rmtree(path)
    deltalake.write_deltalake(path, rows(9))
    out, _ = _delta_check(path, memory)
    assert out["scope"]["reason"] == "the table was recreated"


def test_a_rule_over_the_whole_delta_table_reads_it_all_once_it_changes(tmp_path):
    path, memory = str(tmp_path / "t"), Memory()
    doc = {**CONTRACT, "quality": {**CONTRACT["quality"], "dataset_rules": [{"unique": "id"}]}}
    deltalake.write_deltalake(path, pa.table({"id": [1, 2]}))
    _delta_check(path, memory, doc, whole=True)
    deltalake.write_deltalake(path, pa.table({"id": [2]}), mode="append")
    out, read = _delta_check(path, memory, doc, whole=True)
    assert read == [3] and "covers the whole table" in out["scope"]["reason"]
    assert out["result"]["rule_results"][-1]["status"] == "failed", "2 is in an old file and a new one"


# ── rules in Snowflake's words ───────────────────────────────────────────────


def test_rules_mean_the_same_in_snowflake():
    from lakelogic.core.rule_check import SnowflakeExecutor

    sql = SnowflakeExecutor.translate("SELECT SUM(CASE WHEN (REF RLIKE '[0-9]') THEN 0 ELSE 1 END) AS r0 FROM t")
    assert "REGEXP_INSTR(REF, '[0-9]') > 0" in sql, "Snowflake's RLIKE would want the whole value to match"
    assert "TRY_CAST(CAST(a AS VARCHAR) AS DATE)" in SnowflakeExecutor.translate("SELECT TRY_CAST(a AS DATE) FROM t")
    changed = ch.SnowflakeChanges(None, '"D"."S"."T"').relation(
        {"scope": "changed", "since": "2026-12-01T00:00:00.000000000-0800"}
    )
    sql = SnowflakeExecutor.translate(f"SELECT COUNT(*) AS n FROM {changed}")
    assert "CHANGES" in sql and "METADATA$ACTION = 'INSERT'" in sql and '"D"."S"."T"' in sql


def test_removing_the_bad_file_clears_the_failure():
    """Nothing new to read, but a failing rule must not stay red for a week once its rows are gone."""
    files = [("a.csv", 1, 1), ("bad.csv", 2, 1)]
    before = {"kind": "files", **ch.FileChanges(files, None).state()}
    way = ch.FileChanges(files[:1], None)
    after = {"kind": "files", **way.state()}
    assert _plan(way, before, after)[0]["scope"] == "skip", "every rule passed: nothing to read again"
    step = _plan(way, before, after, verdicts=[{"status": "failed"}])[0]
    assert step["scope"] == "full" and "was failing" in step["reason"]


def test_snowflake_is_given_the_last_check_in_a_form_it_accepts():
    # Seen on a real account: '…'::TIMESTAMP_TZ is refused ("needs to be constant"), so every check
    # with change tracking on quietly read the whole table.
    from lakelogic.core.rule_check import SnowflakeExecutor

    way = ch.SnowflakeChanges(None, "D.S.T")
    sql = SnowflakeExecutor.translate(
        f"SELECT COUNT(*) FROM {way.relation({'scope': 'changed', 'since': '2026-12-12T16:53:33.604000000-0800'})}"
    )
    assert "TO_TIMESTAMP_TZ('2026-12-12 16:53:33.604000000 -0800', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM')" in sql


class _Cursor:
    def __init__(self, conn):
        self.conn, self.description = conn, []

    def execute(self, sql):
        self.conn.asked.append(sql)
        if sql.endswith("LIMIT 0"):
            self.description = [(name,) for name in self.conn.columns]
        elif self.conn.refuse in sql:
            raise RuntimeError("000904 (42000): SQL compilation error: invalid identifier 'ID'")
        else:
            self.description = [("N",)]

    def fetchone(self):
        return (3,)

    def close(self):
        pass


class _Snowflake:
    def __init__(self, columns, refuse):
        self.columns, self.refuse, self.asked = columns, refuse, []

    def cursor(self):
        return _Cursor(self)


@pytest.mark.parametrize(
    "columns, said, meant",
    [
        (["id", "Ref"], "COUNT(DISTINCT ID)", 'COUNT(DISTINCT "id")'),
        (["ID"], 'COUNT(DISTINCT "id")', 'COUNT(DISTINCT "ID")'),
    ],
)
def test_a_snowflake_column_is_found_however_the_table_spells_it(columns, said, meant):
    from lakelogic.core.rule_check import SnowflakeExecutor

    conn = _Snowflake(columns, said)
    assert SnowflakeExecutor(conn).aggregate_row(f"SELECT {said} AS n FROM D.S.T") == {"n": 3}
    assert meant in conn.asked[-1] and conn.asked[-1].endswith("FROM D.S.T")


def test_a_snowflake_column_the_table_does_not_have_is_still_an_error():
    from lakelogic.core.rule_check import SnowflakeExecutor

    with pytest.raises(RuntimeError, match="invalid identifier"):
        SnowflakeExecutor(_Snowflake(["other"], "ID")).aggregate_row("SELECT COUNT(ID) AS n FROM D.S.T")
