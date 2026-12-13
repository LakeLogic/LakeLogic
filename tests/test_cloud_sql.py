"""BigQuery and Athena: the words each query is put into, and which rows a repeated check reads."""

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace as NS

import duckdb
import pytest

from lakelogic.core import changes as ch
from lakelogic.core import profile as core
from lakelogic.core.cloud_sql import AthenaExecutor, BigQueryExecutor
from lakelogic.core.rule_check import check_contract

NOW = datetime(2026, 12, 13, 12, tzinfo=timezone.utc)
CONTRACT = {
    "version": "1",
    "info": {"table_name": "t"},
    "quality": {"row_rules": [{"name": "r", "sql": "id IS NOT NULL"}]},
}


class Memory:
    def __init__(self):
        self.value = None

    def last(self, _dataset):
        return self.value

    def record(self, payload, *, table):
        from lakelogic.core.rule_check import memory_from_payload

        self.value = memory_from_payload(payload, self.value)


# ── words ────────────────────────────────────────────────────────────────────


def test_bigquery_words():
    ex = BigQueryExecutor(None)
    sql = ex.translate("""SELECT SUM(CASE WHEN (ref RLIKE '^A\\d') THEN 0 ELSE 1 END) AS r0 FROM "my-proj"."d"."t" """)
    assert "REGEXP_CONTAINS(ref, '^A\\\\d')" in sql and "`my-proj`.`d`.`t`" in sql
    assert "SAFE_CAST(a AS DATE)" in ex.translate("SELECT TRY_CAST(a AS DATE) FROM t")


def test_athena_groups_by_the_expression_not_the_alias():
    sql = AthenaExecutor(None, None).translate("SELECT UPPER(a) AS v, COUNT(*) AS n FROM t GROUP BY v ORDER BY n DESC")
    assert "GROUP BY UPPER(a)" in sql


def test_a_verbatim_piece_is_put_back_untouched():
    ex = BigQueryExecutor(None)
    raw = "(SELECT * FROM CHANGES(TABLE `p.d.t`, TIMESTAMP '1', TIMESTAMP '2')) AS _changed"
    first = ex.verbatim(raw)
    second = ex.verbatim("(SELECT 1) AS b")
    assert ex.verbatim(raw) == first != second
    assert ex.translate(f"SELECT COUNT(*) AS n FROM {first}") == f"SELECT COUNT(*) AS n FROM {raw}"


@pytest.mark.parametrize("make", [lambda: BigQueryExecutor(None), lambda: AthenaExecutor(None, None)])
def test_profile_and_sample_queries_are_written_for_both(make):
    from lakelogic.core import profile_scope as ps

    ex = make()
    schema = [("id", "bigint"), ("at", "timestamp"), ("name", "string")]
    for s in (
        {"sample_unit": "rows", "sample_rows": 50, "sample_order": "random"},
        {"sample_unit": "rows", "sample_rows": 50, "sample_order": "newest"},
        {"sample_unit": "percent", "sample_percent": 10, "sample_order": "random"},
        {"sample_unit": "percent", "sample_percent": 10, "sample_order": "newest"},
    ):
        sql, words = ps.sample_sql('"d"."t"', schema, s, core._dq, dialect=ex.dialect)
        plan = core.build_profile_sql(f"({sql}) AS _s", schema, ex.dialect)
        assert "TABLESAMPLE" not in ex.translate(plan.sql) and words


# ── BigQuery ─────────────────────────────────────────────────────────────────


def _bq_table(**k):
    base = dict(
        table_type="TABLE", modified=NOW - timedelta(days=2), created=NOW - timedelta(days=9), streaming_buffer=None
    )
    return NS(**{**base, **k})


def test_bigquery_columns_and_the_names_it_takes():
    fields = [
        NS(name="id", field_type="INTEGER", mode="NULLABLE"),
        NS(name="tags", field_type="STRING", mode="REPEATED"),
        NS(name="addr", field_type="RECORD", mode="NULLABLE"),
        NS(name="raw", field_type="BYTES", mode="NULLABLE"),
    ]
    asked = []
    client = NS(get_table=lambda n: (asked.append(n), NS(schema=fields))[1])
    cols = BigQueryExecutor(client).columns('"my-proj"."d"."t"')
    assert asked == ["my-proj.d.t"]
    assert cols == [("id", "INT64"), ("tags", "ARRAY<STRING>"), ("addr", "STRUCT"), ("raw", "BINARY")]
    assert [core._type_class(t) for _, t in cols] == ["orderable", "complex", "complex", "complex"]
    with pytest.raises(ValueError, match="project.dataset.table"):
        BigQueryExecutor(client).columns("d.t")


def _bq_way(table, at=NOW):
    ex = BigQueryExecutor(NS(get_table=lambda _n: table))
    return ex, ch.BigQueryChanges(ex, '"p"."d"."t"', clock=lambda: at)


def test_bigquery_skips_reads_changes_and_says_when_it_cannot():
    last = {
        "modified": (NOW - timedelta(days=2)).isoformat(),
        "read_at": (NOW - timedelta(days=1)).isoformat(),
        "table_id": (NOW - timedelta(days=9)).isoformat(),
        "streaming": False,
    }
    _, way = _bq_way(_bq_table())
    assert way.since(last, way.state())["scope"] == "skip"
    _, way = _bq_way(_bq_table(streaming_buffer=NS()))
    assert way.since(last, way.state())["scope"] == "changed", "streamed rows may not show in the last change yet"
    _, way = _bq_way(_bq_table(created=NOW))
    assert way.since(last, way.state())["reason"] == "the table was recreated"
    _, way = _bq_way(_bq_table(table_type="VIEW"))
    assert way.state() is None
    _, way = _bq_way(_bq_table(modified=NOW))
    assert (
        "ten minutes" in way.since({**last, "read_at": (NOW - timedelta(minutes=5)).isoformat()}, way.state())["reason"]
    )


def test_bigquery_asks_for_several_days_one_by_one_and_keeps_the_last_minutes_for_later():
    last = {
        "modified": "2026-12-01T00:00:00+00:00",
        "read_at": (NOW - timedelta(days=3)).isoformat(),
        "table_id": (NOW - timedelta(days=9)).isoformat(),
    }
    ex, way = _bq_way(_bq_table(modified=NOW - timedelta(minutes=2)))
    now = way.state()
    step = way.since(last, now)
    sql = ex.translate(f"SELECT COUNT(*) AS n FROM {way.relation(step)}")
    assert sql.count("CHANGES(TABLE `p.d.t`") == 4 and "'DELETE'" not in sql
    kept = way.remember(step, now)
    assert kept["read_at"] == (NOW - timedelta(minutes=11)).isoformat()
    later = _bq_way(_bq_table(modified=NOW - timedelta(minutes=2)), NOW + timedelta(days=1))[1]
    assert later.since(kept, later.state())["scope"] == "changed", "the change two minutes ago is not lost"


def test_a_bigquery_moment_is_compared_with_a_moment():
    ex = BigQueryExecutor(None)
    way = ch.ColumnChanges(ex, '"p"."d"."t"', "at")
    for since, want in (("2026-12-01T00:00:00+00:00", "AS TIMESTAMP)"), ("2026-12-01T00:00:00", "AS DATETIME)")):
        sql = ex.translate(f"SELECT COUNT(*) AS n FROM {way.relation({'scope': 'changed', 'since': since})}")
        assert want in sql


def test_a_query_over_the_limit_is_refused_in_words():
    pytest.importorskip("google.cloud.bigquery")

    class Client:
        def query(self, *_a, **_k):
            raise RuntimeError("Query exceeded limit for bytes billed: 10")

    with pytest.raises(ValueError, match="more than 10 GB"):
        BigQueryExecutor(Client()).query("SELECT 1 AS a")


# ── Athena ───────────────────────────────────────────────────────────────────


class Athena:
    """Answers in Athena's own shape: text values, the first row the names."""

    def __init__(self, names, kinds, rows, states=("RUNNING", "SUCCEEDED")):
        self.names, self.kinds, self.data, self.states = names, kinds, rows, list(states)
        self.asked, self.stopped = [], []

    def start_query_execution(self, **k):
        self.asked.append(k)
        return {"QueryExecutionId": "q"}

    def get_query_execution(self, QueryExecutionId):
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {"QueryExecution": {"Status": {"State": state, "StateChangeReason": "no such column"}}}

    def stop_query_execution(self, QueryExecutionId):
        self.stopped.append(QueryExecutionId)

    def get_query_results(self, QueryExecutionId, MaxResults, NextToken=None):
        rows = [self.names, *self.data]
        at = int(NextToken or 0)
        page = rows[at : at + MaxResults]
        out = {
            "ResultSet": {
                "Rows": [{"Data": [{} if v is None else {"VarCharValue": v} for v in r]} for r in page],
                "ResultSetMetadata": {"ColumnInfo": [{"Name": n, "Type": t} for n, t in zip(self.names, self.kinds)]},
            }
        }
        if at + MaxResults < len(rows):
            out["NextToken"] = str(at + MaxResults)
        return out


def _athena(api, glue=None, **k):
    return AthenaExecutor(api, glue, wait=lambda _s: None, **k)


def test_athena_values_get_their_types_back():
    api = Athena(
        ["N", "x", "d", "t", "z", "e"],
        ["bigint", "double", "date", "timestamp", "timestamp with time zone", "varchar"],
        [["3", "1.5", "2026-12-01", "2026-12-01 10:00:00.123456789", "2026-12-01 10:00:00.000 UTC", None]],
    )
    row = _athena(api, workgroup="checks", results="s3://b/r/").aggregate_row("SELECT 1 AS n")
    assert row == {
        "n": 3,
        "x": 1.5,
        "d": date(2026, 12, 1),
        "t": datetime(2026, 12, 1, 10, 0, 0, 123456),
        "z": datetime(2026, 12, 1, 10, tzinfo=timezone.utc),
        "e": None,
    }
    assert api.asked[0]["WorkGroup"] == "checks"
    assert api.asked[0]["ResultConfiguration"] == {"OutputLocation": "s3://b/r/"}


def test_athena_reads_every_page_and_never_more_than_asked():
    api = Athena(["a"], ["bigint"], [[str(i)] for i in range(2500)])
    assert [r[0] for r in _athena(api).rows("SELECT a FROM t", 2400)] == list(range(2400))
    assert len(_athena(api).rows("SELECT a FROM t", 9999)) == 2500


def test_athena_failure_is_its_own_reason_and_a_slow_query_is_stopped():
    with pytest.raises(RuntimeError, match="no such column"):
        _athena(Athena(["a"], ["bigint"], [], states=["FAILED"])).query("SELECT 1 AS a")
    api = Athena(["a"], ["bigint"], [], states=["RUNNING"])
    with pytest.raises(TimeoutError):
        _athena(api, timeout_s=-1).query("SELECT 1 AS a")
    assert api.stopped == ["q"]


def _glue(**params):
    table = {
        "CreateTime": "c",
        "Parameters": params,
        "PartitionKeys": [{"Name": "day", "Type": "date"}],
        "StorageDescriptor": {
            "Location": "s3://b/t",
            "Columns": [
                {"Name": "id", "Type": "bigint"},
                {"Name": "old", "Type": "string", "Parameters": {"iceberg.field.current": "false"}},
            ],
        },
    }
    return NS(get_table=lambda **_k: {"Table": table})


def test_glue_columns_leave_out_the_ones_iceberg_no_longer_has():
    assert _athena(None, _glue()).columns('"d"."t"') == [("id", "bigint"), ("day", "date")]


def test_only_an_iceberg_table_says_what_changed():
    assert _athena(None, _glue(classification="parquet")).table_state("d.t") is None
    assert _athena(None, _glue(table_type="ICEBERG", metadata_location="m1")).table_state("d.t")["metadata"] == "m1"


class Iceberg:
    """An Iceberg table in DuckDB: "$path" says which file a row is in."""

    dialect = "athena"

    def __init__(self):
        self.con, self.commit, self.listed, self.read = duckdb.connect(), 0, 0, []
        self.con.execute('CREATE TABLE t (id INT, "$path" VARCHAR)')

    def write(self, name, *ids):
        self.commit += 1
        for i in ids:
            self.con.execute("INSERT INTO t VALUES (?, ?)", [i, name])

    def table_state(self, _t):
        return {"metadata": f"m{self.commit}", "table_id": "x"}

    def table_files(self, _t, _limit):
        self.listed += 1
        return [(r[0], "", 1) for r in self.con.execute('SELECT DISTINCT "$path" FROM t').fetchall()]

    def aggregate_row(self, sql):
        cur = self.con.execute(sql)
        row = dict(zip([d[0] for d in cur.description], cur.fetchone()))
        self.read.append(row.get("rows_checked"))
        return row


def test_an_iceberg_table_is_read_by_its_new_files():
    ice, memory = Iceberg(), Memory()

    def check():
        out = check_contract(CONTRACT, table="t", executor=ice, memory=memory)
        return out["scope"]["scope"], out["payload"]["metadata"].get("scope_reason"), out["result"]["rows_checked"]

    ice.write("a", 1, 2, 3)
    assert check()[0::2] == ("full", 3)
    listed = ice.listed
    assert check()[0::2] == ("unchanged", 0) and ice.listed == listed, "no query when nothing was written"
    ice.write("b", 4)
    assert check()[0::2] == ("changed", 1)
    ice.con.execute("DELETE FROM t WHERE id = 1")
    ice.commit += 1
    assert check() == ("changed", "rows were removed, none were added", 0)
    ice.write("c", None)
    out = check_contract(CONTRACT, table="t", executor=ice, memory=memory)
    assert out["scope"]["scope"] == "changed" and out["result"]["rule_results"][0]["status"] == "failed"
    ice.write("d", 5)
    assert check()[0] == "full", "a rule was failing"


def test_too_many_iceberg_files_means_every_row(monkeypatch):
    monkeypatch.setattr(ch.IcebergChanges, "MAX_FILES", 1)
    ice, memory = Iceberg(), Memory()
    ice.write("a", 1)
    ice.write("b", 2)
    check_contract(CONTRACT, table="t", executor=ice, memory=memory)
    ice.write("c", 3)
    assert check_contract(CONTRACT, table="t", executor=ice, memory=memory)["scope"]["scope"] == "full"
