"""PostgreSQL as a source: profile a table and check its rules INSIDE the database.

Amazon RDS, Amazon Aurora, Google Cloud SQL and Azure Database for PostgreSQL are the same server
to this module: only the host differs.

    from lakelogic.core.database_sql import PostgresExecutor, connect_postgres
    from lakelogic.core.rule_check import check_contract

    check_contract("orders.yaml", table="sales.orders", executor=PostgresExecutor(connect_postgres(...)))

A table is named ``schema.table``. Every statement is one SELECT, translated from the SQL the rules
are written in (DuckDB's); anything else is refused before it is sent. The session itself is read
only and has a time limit, so the database refuses a write even if one got this far.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from lakelogic.core.cloud_sql import _parts, _Translated

POSTGRES_PORT = 5432
#: A query that runs longer is stopped by the database itself.
TIMEOUT_S = 300

_NUMBER = r"^\s*[-+]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][-+]?[0-9]+)?\s*$"
#: A date or a date and time, with a month and a day that can exist; ``_LAST_DAY`` settles 30 February.
_DATE = (
    r"^\s*(?!0000)[0-9]{4}-(0?[1-9]|1[0-2])-(0?[1-9]|[12][0-9]|3[01])"
    r"([ T]([01]?[0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]+)?)?\s*(Z|[-+][0-9]{2}(:?[0-9]{2})?)?)?\s*$"
)
_LAST_DAY = (
    "CAST(SUBSTRING({t} FROM '^\\s*[0-9]+-[0-9]+-([0-9]+)') AS INT) <= EXTRACT(DAY FROM "
    "MAKE_DATE(CAST(SUBSTRING({t} FROM '([0-9]+)-') AS INT), CAST(SUBSTRING({t} FROM '-([0-9]+)-') AS INT), 1) "
    "+ INTERVAL '1 MONTH' - INTERVAL '1 DAY')"
)


#: PostgreSQL's long names, as a contract and every other source say them.
_TYPE_NAMES = (
    ("character varying", "varchar"),
    ("character", "char"),
    ("numeric", "decimal"),
    ("double precision", "double"),
    ("real", "float"),
)


def _type_name(said: str) -> str:
    if said.endswith("[]"):
        return said
    if said.startswith(("timestamp", "time ", "time(")):
        return "timestamp" if said.startswith("timestamp") else "time"
    return next((short + said[len(long) :] for long, short in _TYPE_NAMES if said.startswith(long)), said)


def one_select(sql: str) -> None:
    """Raises ``ValueError`` unless ``sql`` is a single SELECT."""
    import sqlglot
    from sqlglot import exp

    from lakelogic.core.pattern_sql import whole_value_matches

    sql = whole_value_matches(sql)
    try:
        parsed = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except sqlglot.errors.ParseError as exc:
        raise ValueError("This rule is not SQL that can be read.") from exc
    writes = (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Create, exp.Drop, exp.Command, exp.Into, exp.Lock)
    if len(parsed) != 1 or not isinstance(parsed[0], exp.Query) or parsed[0].find(*writes):
        raise ValueError("Only a single SELECT can be sent to a database.")


def rewrite(tree: Any, words: Callable[[Any], Any]) -> Any:
    """``words`` on every part of ``tree``, the innermost first, so a part inside a part that is
    said differently is not missed (``tree.transform`` stops at the outer one)."""
    for node in reversed(list(tree.walk(bfs=False))):
        new = words(node)
        if new is not node:
            node.replace(new)
    return tree


def _no_values(text: str) -> str:
    """A database's message with the value it could not read taken out, and the driver's name."""
    text = re.sub(r"^(\[[^\]]*\]\s*)+", "", text.strip().split("; [", 1)[0])  # the first of several is the cause
    text = re.sub(r" \(\d+\) \(SQL\w+\)$", "", text)
    text = re.sub(r"(\bvalue\b) '.*?'(?= to data type)", r"\1", text, flags=re.DOTALL)
    return re.sub(r"(invalid input syntax for [^:]+|out of range[^:]*): \".*?\"", r"\1", text, flags=re.DOTALL)


class DatabaseError(RuntimeError):
    """What the database answered, with no value from the table in it."""


class _DatabaseExecutor(_Translated):
    """A DB-API connection to a database. ``conn`` belongs to the caller, who closes it."""

    def __init__(self, conn: Any):
        super().__init__()
        self.conn = conn
        self._columns: Dict[str, List[Tuple[str, str]]] = {}

    def _fetch(self, sql: str, params: Optional[tuple], limit: Optional[int]) -> Tuple[List[str], List[tuple]]:
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params) if params is not None else cur.execute(sql)
            names = [d[0] for d in cur.description]
            rows = cur.fetchall() if limit is None else cur.fetchmany(limit)
            return names, [tuple(r) for r in rows]
        except Exception as exc:
            said = max((str(a) for a in exc.args), key=len, default="")  # pyodbc adds a code beside it
            raise DatabaseError(_no_values(said) or type(exc).__name__) from None
        finally:
            cur.close()

    def query(self, sql: str):
        return self._fetch(self.translate(sql), None, 2)  # one aggregate row; a 2nd row is an error

    def rows(self, sql: str, limit: int):
        return self._fetch(self.translate(sql), None, int(limit))[1]

    def tables(self, limit: int = 10_000) -> List[str]:  # pragma: no cover - interface
        """Every table and view this login can read, as ``schema.table``."""
        raise NotImplementedError

    def writable(self) -> Optional[str]:  # pragma: no cover - interface
        """One table this login could change, or None. Reading needs no such right."""
        raise NotImplementedError

    def table_state(self, table: str) -> Optional[Dict[str, Any]]:
        return None  # a database keeps no record of when a table last changed


def connect_postgres(
    host: str,
    database: str,
    user: str,
    password: str,
    *,
    port: int = POSTGRES_PORT,
    sslmode: str = "require",
    sslrootcert: Optional[str] = None,
    connect_timeout: int = 15,
    timeout_s: int = TIMEOUT_S,
) -> Any:
    """A read only connection. Encrypted unless ``sslmode`` says otherwise. With ``sslrootcert`` (a
    file of the certificate authorities to trust) the server's certificate is checked too."""
    import psycopg2

    extra = {"sslrootcert": sslrootcert} if sslrootcert else {}
    conn = psycopg2.connect(
        host=host,
        port=int(port),
        dbname=database,
        user=user,
        password=password,
        sslmode=sslmode,
        **extra,
        connect_timeout=int(connect_timeout),
        application_name="lakelogic",
    )
    try:
        conn.set_session(readonly=True, autocommit=True)  # no transaction held open on their server
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = {int(timeout_s) * 1000}")
    except Exception:
        conn.close()
        raise
    return conn


class PostgresExecutor(_DatabaseExecutor):
    """Runs LakeLogic's profile and rule queries in PostgreSQL."""

    dialect = "postgres"

    def translate(self, sql: str, columns: Iterable[str] = ()) -> str:
        """``columns``: the table's own column names, for a query written without a connection."""
        from lakelogic.core.pattern_sql import read_rule

        one_select(sql)
        tree = rewrite(self._real_names(read_rule(sql), columns), self._words)
        return tree.sql(dialect="postgres")

    def _real_names(self, tree: Any, columns: Iterable[str] = ()) -> Any:
        """A rule says ``CustomerId`` or ``customerid`` for a column named "CustomerId"; PostgreSQL
        wants its exact name, in quotes, whenever it holds a capital letter."""
        from sqlglot import exp

        real: Dict[str, str] = {}
        for table in tree.find_all(exp.Table):
            if not table.db:
                continue
            try:
                found = self.columns(f"{table.db}.{table.name}")
            except Exception:  # noqa: BLE001 - the query itself will say what is wrong
                continue
            for name, _ in found:
                real.setdefault(name.lower(), name)
        for name in columns:
            real.setdefault(str(name).lower(), str(name))
        for column in tree.find_all(exp.Column):
            name = column.this
            if isinstance(name, exp.Identifier) and not name.args.get("quoted"):
                exact = real.get(name.name.lower())
                if exact and exact != exact.lower():
                    name.replace(exp.to_identifier(exact, quoted=True))
        return tree

    def _words(self, node: Any) -> Any:
        """What PostgreSQL says differently, where a plain translation would change the answer."""
        from sqlglot import exp

        if isinstance(node, exp.TryCast):
            return self._try_cast(node)
        if isinstance(node, exp.DateDiff) and str(node.args.get("unit") or "DAY").upper().strip("'") == "DAY":
            # Calendar days, as the rule was written: two times either side of midnight are 1 apart.
            return exp.paren(exp.Sub(this=exp.cast(node.this, "date"), expression=exp.cast(node.expression, "date")))
        text_only = (exp.RegexpLike, exp.Translate) if hasattr(exp, "Translate") else (exp.RegexpLike,)
        named = isinstance(node, exp.Anonymous) and str(node.this).upper() == "TRANSLATE" and node.expressions
        if isinstance(node, text_only) and isinstance(node.this, exp.Column):
            node.set("this", exp.cast(node.this.copy(), "text"))  # an id or a document is text to a format
        elif named and isinstance(node.expressions[0], exp.Column):
            node.set("expressions", [exp.cast(node.expressions[0].copy(), "text"), *node.expressions[1:]])
        return node

    def _try_cast(self, node: Any) -> Any:
        """``TRY_CAST``, which PostgreSQL lacks: a plain CAST would stop the whole check at the first
        bad value, so a value that cannot be read as the type is NULL, as the rule expects."""
        import sqlglot
        from sqlglot import exp

        target, value = node.to, node.this
        text = exp.cast(value.copy(), "text")
        if target.is_type(*exp.DataType.NUMERIC_TYPES):
            # '12.0' is a whole number to the rule, and not to PostgreSQL unless read as a number first.
            pattern, out = _NUMBER, exp.cast(exp.cast(text.copy(), "decimal"), target.copy())
        elif target.is_type(*exp.DataType.TEMPORAL_TYPES) and not target.is_type("time", "timetz"):
            day_exists = sqlglot.parse_one(_LAST_DAY.format(t=text.sql(dialect="postgres")), read="postgres")
            # One inside the other: only a CASE makes PostgreSQL look at the shape first.
            pattern = _DATE
            out = exp.Case(ifs=[exp.If(this=day_exists, true=exp.cast(text.copy(), target.copy()))])
        else:
            return exp.cast(value.copy(), target.copy())
        return exp.Case(ifs=[exp.If(this=exp.RegexpLike(this=text, expression=exp.Literal.string(pattern)), true=out)])

    def columns(self, table: str):
        schema, name = _parts(table, 2, "schema.table")
        if table in self._columns:
            return self._columns[table]
        _, rows = self._fetch(
            # A domain is read as the type beneath it, and a list of allowed words (an enum) as text.
            "SELECT a.attname, CASE t.typtype WHEN 'd' THEN format_type(t.typbasetype, t.typtypmod) "
            "WHEN 'e' THEN 'text' ELSE format_type(a.atttypid, a.atttypmod) END FROM pg_attribute a "
            "JOIN pg_type t ON t.oid = a.atttypid "
            "JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped "
            "AND has_column_privilege(c.oid, a.attnum, 'SELECT') ORDER BY a.attnum",
            (schema, name),
            None,
        )
        if not rows:
            raise ValueError(f"PostgreSQL lists no columns for {table}: the table is missing or not granted.")
        self._columns[table] = [(str(r[0]), _type_name(str(r[1]))) for r in rows]
        return self._columns[table]

    def tables(self, limit: int = 10_000) -> List[str]:
        # relispartition: the parts of a partitioned table are read through the table itself.
        _, rows = self._fetch(
            "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition "
            "AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname !~ '^pg_' "
            "AND has_schema_privilege(n.oid, 'USAGE') AND has_any_column_privilege(c.oid, 'SELECT') "
            # A dot or a quote in a name cannot be told apart from schema.table: not offered.
            "AND position('.' IN n.nspname || c.relname) = 0 AND position('\"' IN n.nspname || c.relname) = 0 "
            "ORDER BY 1, 2 LIMIT %s",
            (int(limit),),
            None,
        )
        return [f"{s}.{t}" for s, t in rows]

    def writable(self) -> Optional[str]:
        _, rows = self._fetch(
            "SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema') "
            "AND n.nspname !~ '^pg_' AND has_schema_privilege(n.oid, 'USAGE') "
            "AND has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE') ORDER BY 1 LIMIT 1",
            None,
            1,
        )
        return str(rows[0][0]) if rows else None

    def describe(self, table: str) -> Dict[str, Any]:
        """The comments people wrote on a table and its columns. No row of data is read."""
        schema, name = _parts(table, 2, "schema.table")
        _, rows = self._fetch(
            "SELECT a.attname, d.description FROM pg_description d "
            "JOIN pg_class c ON c.oid = d.objoid AND d.classoid = 'pg_class'::regclass "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.objsubid AND d.objsubid > 0 "
            "WHERE n.nspname = %s AND c.relname = %s",
            (schema, name),
            None,
        )
        said = {r[0]: str(r[1]).strip() for r in rows if str(r[1] or "").strip()}
        return {"description": said.pop(None, None), "columns": said, "tags": None}


def explain_connection_error(exc: Exception, secrets: Tuple[str, ...] = ()) -> str:
    """What went wrong, in words, with no secret in it."""
    text = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
    for s in secrets:
        if s and len(s) >= 4:
            text = text.replace(s, "***")
    low = text.lower()
    hints = {
        "login failed": "The database refused the user name or password.",
        "cannot open database": "There is no database with that name on this server, or this login may not open it.",
        "certificate verify failed": "The server's certificate could not be checked.",
        "timeout": "The database did not answer. Check the host, the port and the firewall.",
        "timed out": "The database did not answer. Check the host, the port and the firewall.",
        "refused": "Nothing is listening there. Check the host and the port.",
        "does not support ssl": "This server does not offer encryption.",
        "no pg_hba.conf entry": "The server does not accept this user, database or address. Check its access rules.",
        "password authentication": "The database refused the user name or password.",
        "authentication": "The database refused the sign in.",
        "could not translate": "That host name was not found.",
    }
    if "database" in low and "does not exist" in low:
        return "There is no database with that name on this server."
    return next((h for k, h in hints.items() if k in low), None) or text[:300]
