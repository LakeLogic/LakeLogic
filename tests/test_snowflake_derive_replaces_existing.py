"""A derive of a column that already exists replaces it, as Spark's withColumn does.
LakeFreight on Snowflake failed with "duplicate column name 'ISSUE_DATE'" from
``derive: {field: issue_date, sql: CAST(issue_date AS DATE)}``."""

from types import SimpleNamespace

from lakelogic.engines import snowflake as sf


def _adapter():
    return sf.SnowflakeAdapter.__new__(sf.SnowflakeAdapter)


class _Step(SimpleNamespace):
    def __getattr__(self, name):  # every other transformation kind is absent
        return None


def _derive(field, sql):
    return _Step(sql=None, derive=SimpleNamespace(field=field, sql=sql))


def test_derive_of_an_existing_column_replaces_it():
    sql = _adapter()._structured_to_sql(_derive("issue_date", "CAST(issue_date AS DATE)"), ["ISSUE_DATE", "DOC_ID"])
    assert sql.startswith("SELECT * REPLACE (")
    assert 'AS "ISSUE_DATE")' in sql


def test_derive_of_a_new_column_appends_it():
    sql = _adapter()._structured_to_sql(_derive("issue_year", "YEAR(issue_date)"), ["ISSUE_DATE"])
    assert sql.startswith("SELECT *, (") and sql.endswith('AS "ISSUE_YEAR" FROM source')
