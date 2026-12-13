"""Denodo as a source: profile a view and check its rules INSIDE Denodo; only figures come back.

Denodo Virtual DataPort answers the PostgreSQL wire protocol on its ODBC port (9996), so the
driver is ``psycopg2`` (the one Denodo's own ``denodo-sqlalchemy`` uses). Its metadata comes from
Denodo's stored procedures ``GET_VIEWS()`` and ``GET_VIEW_COLUMNS()``, not ``information_schema``.

    from lakelogic.core.denodo import DenodoExecutor, connect
    from lakelogic.core.rule_check import check_contract

    check_contract("tenancies.yaml", table="housing.tenancies", executor=DenodoExecutor(connect(...)))

A view is named ``database.view``. Every statement is one SELECT, rewritten from the SQL the rules
are written in (DuckDB's) to Denodo's VQL. Anything else is refused before it is sent.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from lakelogic.core.profile import SqlExecutor

DEFAULT_PORT = 9996


def _interval(self: Any, node: Any) -> str:
    """``INTERVAL '90' DAY``: VQL keeps the unit outside the quotes."""
    if node.unit is None:
        return f"INTERVAL {self.sql(node, 'this')}"
    value = node.this
    amount = f"'{value.name}'" if value is not None and (value.is_string or value.is_number) else self.sql(value)
    return f"INTERVAL {amount} {self.sql(node, 'unit').upper().rstrip('S')}"


def _vql_dialect() -> Any:
    """VQL as sqlglot writes it: PostgreSQL's spelling, with the names Denodo uses instead."""
    from sqlglot import exp
    from sqlglot.dialects.dialect import Dialect, rename_func
    from sqlglot.dialects.postgres import Postgres

    found = Dialect.classes.get("denodo")
    if found:
        return found

    class Denodo(Postgres):
        class Generator(Postgres.Generator):
            # Proven on Denodo 9.6: it has no LENGTH and no ~, and refuses CAST(x AS DOUBLE).
            TRANSFORMS = {
                **Postgres.Generator.TRANSFORMS,
                exp.Length: rename_func("LEN"),
                exp.RegexpLike: lambda self, e: self.binary(e, "REGEXP_LIKE"),
                exp.Interval: _interval,
            }
            TYPE_MAPPING = {
                **Postgres.Generator.TYPE_MAPPING,
                exp.DataType.Type.DOUBLE: "DOUBLE PRECISION",
                exp.DataType.Type.TEXT: "VARCHAR",
            }

    return Denodo


def _translate(value: Any, source: str, target: str) -> Any:
    """``TRANSLATE``, which VQL lacks: one ``REGEXP`` replace for each character written."""
    from sqlglot import exp

    groups: Dict[str, str] = {}
    for a, b in zip(source, target):
        groups[b] = groups.get(b, "") + a
    written = set(groups)
    if (
        len(source) != len(target)
        or any(set(chars) & (written - {b}) for b, chars in groups.items())
        or not all(ch.isalnum() for ch in source + target)
    ):
        raise ValueError("This TRANSLATE cannot be sent to Denodo.")
    for b, chars in groups.items():
        value = exp.Anonymous(
            this="REGEXP", expressions=[value, exp.Literal.string(f"[{chars}]"), exp.Literal.string(b)]
        )
    return value


def _to_denodo(node: Any) -> Any:
    """What VQL has no word for, said with what it has. Each was refused by Denodo 9.6."""
    from sqlglot import exp

    if isinstance(node, exp.ConcatWs):  # a several-column duplicate check
        separator, *parts = node.expressions
        joined = None
        for part in parts:
            text = exp.func("COALESCE", part.copy(), exp.Literal.string(""))
            joined = (
                text
                if joined is None
                else exp.DPipe(this=exp.DPipe(this=joined, expression=separator.copy()), expression=text)
            )
        return joined if joined is not None else node
    if isinstance(node, getattr(exp, "Translate", ())) or (
        isinstance(node, exp.Anonymous) and str(node.this).upper() == "TRANSLATE"
    ):
        args = node.expressions if isinstance(node, exp.Anonymous) else [node.this, *list(node.args.values())[1:]]
        if len(args) == 3 and args[1].is_string and args[2].is_string:
            return _translate(args[0].copy(), args[1].name, args[2].name)
    if isinstance(node, exp.DateDiff) and str(node.args.get("unit") or "DAY").upper().strip("'") == "DAY":
        # Calendar days, as the rule was written: two times on either side of midnight are 1 apart.
        return exp.func("GETDAYSBETWEEN", *(exp.cast(d.copy(), "date") for d in (node.expression, node.this)))
    if not isinstance(node, exp.Filter):
        return node
    # COUNT(*) FILTER (WHERE c)  ->  COUNT(CASE WHEN c THEN 1 END)
    call = node.this.copy()
    value = exp.Literal.number(1) if isinstance(call.this, exp.Star) else call.this
    if isinstance(value, exp.Distinct):
        raise ValueError("A filtered COUNT(DISTINCT ...) cannot be sent to Denodo.")
    call.set("this", exp.Case(ifs=[exp.If(this=node.expression.this.copy(), true=value.copy())]))
    return call


def to_vql(sql: str) -> str:
    """One SELECT, in VQL. Raises ``ValueError`` for anything that is not a single SELECT."""
    import sqlglot
    from sqlglot import exp

    from lakelogic.core.pattern_sql import full_match, whole_value_matches

    sql = whole_value_matches(sql)
    try:
        parsed = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except sqlglot.errors.ParseError as exc:
        raise ValueError("This rule is not SQL that can be read.") from exc
    if len(parsed) != 1 or not isinstance(parsed[0], exp.Query):
        raise ValueError("Only a single SELECT can be sent to Denodo.")
    return parsed[0].transform(full_match).transform(_to_denodo).sql(dialect=_vql_dialect())


def connect(
    host: str,
    database: str,
    user: str,
    password: str,
    *,
    port: int = DEFAULT_PORT,
    sslmode: str = "require",
    connect_timeout: int = 15,
) -> Any:
    """A connection to Denodo's ODBC port. Encrypted unless ``sslmode`` says otherwise."""
    import psycopg2

    conn = psycopg2.connect(
        host=host,
        port=int(port),
        dbname=database,
        user=user,
        password=password,
        sslmode=sslmode,
        connect_timeout=int(connect_timeout),
        application_name="lakelogic",
    )
    conn.autocommit = True  # reads only: no transaction to hold open on the customer's server
    return conn


class DenodoExecutor(SqlExecutor):
    """Runs LakeLogic's profile and rule queries in Denodo."""

    dialect = "denodo"

    def __init__(self, conn: Any):
        self.conn = conn

    def _fetch(self, sql: str, params: Optional[tuple], limit: Optional[int]) -> Tuple[List[str], List[tuple]]:
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params)
            names = [d[0] for d in cur.description]
            rows = cur.fetchall() if limit is None else cur.fetchmany(limit)
            return names, [tuple(r) for r in rows]
        finally:
            cur.close()

    def query(self, sql: str):
        return self._fetch(to_vql(sql), None, 2)  # one aggregate row; a 2nd row is an error

    def rows(self, sql: str, limit: int):
        return self._fetch(to_vql(sql), None, int(limit))[1]

    def databases_views(self, database: str) -> List[str]:
        """Every view of one Denodo database, as ``database.view``."""
        _, rows = self._fetch("SELECT name FROM GET_VIEWS() WHERE input_database_name = %s", (database,), None)
        return sorted(f"{database}.{r[0]}" for r in rows)

    def columns(self, table: str):
        parts = table.replace('"', "").split(".")
        if len(parts) != 2:
            raise ValueError("Name a Denodo view as database.view")
        _, rows = self._fetch(
            "SELECT column_name, column_sql_type FROM GET_VIEW_COLUMNS() "
            "WHERE input_database_name = %s AND input_view_name = %s ORDER BY ordinal_position",
            (parts[0], parts[1]),
            None,
        )
        if not rows:
            raise ValueError(f"Denodo lists no columns for {table}: the view is missing or not granted.")
        return [(r[0], str(r[1])) for r in rows]

    def describe(self, table: str) -> Dict[str, Any]:
        """What people wrote about a view in Denodo: its description, its columns' descriptions and
        its tags. Metadata only, no row of data.

        ``{"description": str | None, "columns": {column: description}, "tags": [{"name",
        "description", "column"}] | None}``. A tag on the whole view has ``column: None``.
        ``tags`` is None when Denodo did not answer (an older version, or no permission), which is
        not the same as a view with no tags."""
        parts = table.replace('"', "").split(".")
        if len(parts) != 2:
            raise ValueError("Name a Denodo view as database.view")
        key = (parts[0], parts[1])

        def text(value: Any) -> Optional[str]:
            return str(value).strip() or None if value is not None else None

        _, about = self._fetch(
            "SELECT description FROM GET_VIEWS() WHERE input_database_name = %s AND input_name = %s", key, 1
        )
        _, cols = self._fetch(
            "SELECT column_name, column_remarks FROM GET_VIEW_COLUMNS() "
            "WHERE input_database_name = %s AND input_view_name = %s",
            key,
            None,
        )
        tags: Optional[List[Dict[str, Any]]]
        try:
            _, found = self._fetch(
                "SELECT column_name, tag_name, tag_description FROM GET_VIEW_TAGS() "
                "WHERE input_database_name = %s AND input_view_name = %s",
                key,
                None,
            )
            tags = [{"name": str(t), "description": text(d), "column": text(c)} for c, t, d in found if text(t)]
        except Exception:  # noqa: BLE001 - tags are extra: a refusal must not lose the descriptions
            tags = None
            rollback = getattr(self.conn, "rollback", None)
            if rollback:
                rollback()
        return {
            "description": text(about[0][0]) if about else None,
            "columns": {str(n): d for n, r in cols if (d := text(r))},
            "tags": tags,
        }


def explain_connection_error(exc: Exception, secrets: Tuple[str, ...] = ()) -> str:
    """What went wrong, in words, with no secret in it."""
    text = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
    for s in secrets:
        if s and len(s) >= 4:
            text = text.replace(s, "***")
    low = text.lower()
    hints: Dict[str, str] = {
        "timeout": "Denodo did not answer. Check the host, the port and the firewall.",
        "timed out": "Denodo did not answer. Check the host, the port and the firewall.",
        "refused": "Nothing is listening there. Denodo's ODBC port is usually 9996.",
        "does not support ssl": "This Denodo server does not offer encryption on its ODBC port.",
        "authentication": "Denodo refused the user name or password.",
        "could not translate": "That host name was not found.",
    }
    hint = next((h for k, h in hints.items() if k in low), None)
    return hint or text[:300]
