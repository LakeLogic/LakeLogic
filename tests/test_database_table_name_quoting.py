"""A schema-qualified source table is quoted part by part, so the database finds it."""

from lakelogic.core.processor import _quote_table_name


def test_each_part_is_quoted_on_its_own():
    assert _quote_table_name("housing.tenancies") == '"housing"."tenancies"'
    assert _quote_table_name("db.housing.tenancies") == '"db"."housing"."tenancies"'


def test_a_bare_table_is_quoted_as_before():
    assert _quote_table_name("tenancies") == '"tenancies"'


def test_a_name_already_quoted_is_kept():
    assert _quote_table_name('"housing"."odd.name"') == '"housing"."odd.name"'
