"""SLOValidator on BigQuery: the Snowflake SQL branches through a cursor-shaped client wrapper.

Before (live 2026-12-09) the BigQuery project's SLO and retention jobs could only fail with
"not available on BigQuery yet": the validator had no BigQuery engine.
"""

from lakelogic.core.slo import SLOValidator, _BigQueryConnection


class _Row(dict):
    pass


class _Client:
    def __init__(self, rows):
        self.rows, self.queries = rows, []

    def query(self, sql):
        self.queries.append(sql)
        client = self

        class _Job:
            def result(self_inner):
                return [_Row(r) for r in client.rows]

        return _Job()


class _Registry:
    retention = {}
    domain, system = "sales", "pos"


def test_a_bigquery_client_counts_as_an_engine():
    assert SLOValidator(_Registry(), bigquery_client=_Client([]))._has_engine() is True


def test_hyphenated_project_tables_are_backticked():
    client = _Client([{"n": 3}])
    cur = _BigQueryConnection(client).cursor()
    cur.execute("SELECT COUNT(*) FROM lakelogic-gcp-dev.sales.silver_pos WHERE t.x = 1")
    assert client.queries[0] == "SELECT COUNT(*) FROM `lakelogic-gcp-dev.sales.silver_pos` WHERE t.x = 1"
    assert cur.fetchone() == (3,)


def test_already_quoted_and_plain_names_are_left_alone():
    client = _Client([])
    cur = _BigQueryConnection(client).cursor()
    cur.execute("SELECT 1 FROM `p-q.d.t` JOIN proj.ds.tbl ON TRUE")
    assert client.queries[0] == "SELECT 1 FROM `p-q.d.t` JOIN proj.ds.tbl ON TRUE"
    assert cur.fetchone() is None and cur.fetchall() == []


def test_the_sql_branches_use_bigquery_with_its_own_cast():
    v = SLOValidator(_Registry(), bigquery_client=_Client([]))
    assert v._sql_dialect == "bigquery" and v._sql_con is not None


def test_freshness_never_retries_a_missing_column_double_quoted_on_bigquery():
    """BigQuery reads "col" as a string: MAX("snapshot_date") returned the name, then failed
    "Invalid isoformat string" (LakeWell, 2026-12-11). The quoted retry is Snowflake's only."""
    import inspect

    from lakelogic.core import slo

    src = inspect.getsource(slo.SLOValidator.check_freshness)
    retry = src.index("quoted = '\"'")
    assert 'if self._sql_dialect == "bigquery":' in src[retry - 400 : retry]
