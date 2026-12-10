import duckdb

from lakelogic.core.sql_source import replace_source_table


def test_table_references_are_replaced():
    assert replace_source_table("SELECT * FROM source", "v") == "SELECT * FROM v"
    assert replace_source_table("select a from Source s join source t on s.k = t.k", "v") == (
        "select a from v s join v t on s.k = t.k"
    )
    assert replace_source_table("SELECT source.a FROM source", "v") == "SELECT v.a FROM v"
    assert replace_source_table("SELECT 1 FROM\n  source j", "v") == "SELECT 1 FROM\n  v j"


def test_columns_named_source_are_kept():
    sql = "SELECT x.source, y.source AS duplicate_source, source_id FROM source x JOIN t y ON x.k = y.k"
    assert replace_source_table(sql, "v") == (
        "SELECT x.source, y.source AS duplicate_source, source_id FROM v x JOIN t y ON x.k = y.k"
    )
    assert replace_source_table("SELECT source, `source` FROM source", "v") == "SELECT source, `source` FROM v"


def test_runs_against_duckdb():
    con = duckdb.connect()
    con.sql("CREATE TABLE v AS SELECT 'web' AS source, 1 AS k")
    sql = replace_source_table(
        "SELECT s.source, source.k FROM source s JOIN source ON s.k = source.k WHERE s.source = 'web'", "v"
    )
    assert con.sql(sql).fetchall() == [("web", 1)]


def test_literals_comments_and_quoted_names_are_kept():
    from lakelogic.core.sql_source import replace_table_name

    sql = "SELECT 'from source' AS note, \"source\" FROM source -- read source\n/* source */"
    assert replace_source_table(sql, "v") == (
        "SELECT 'from source' AS note, \"source\" FROM v -- read source\n/* source */"
    )
    # A link (reference table) named like a column: only the table reference moves.
    sql = "SELECT o.owners, x.k FROM t x JOIN owners o ON o.k = x.k WHERE o.kind <> 'owners'"
    assert replace_table_name(sql, "owners", "owners_1") == (
        "SELECT o.owners, x.k FROM t x JOIN owners_1 o ON o.k = x.k WHERE o.kind <> 'owners'"
    )
    assert replace_table_name("x IN (SELECT k FROM owners) AND owners.k > 0", "owners", "w") == (
        "x IN (SELECT k FROM w) AND w.k > 0"
    )


def test_a_function_named_like_the_table_is_kept():
    assert replace_source_table("SELECT * FROM source(1)", "v") == "SELECT * FROM source(1)"
