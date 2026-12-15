"""SQL Server and Azure SQL as a source: profile a table and check its rules INSIDE the database.

    from lakelogic.core.sqlserver import SqlServerExecutor, connect_sqlserver
    from lakelogic.core.rule_check import check_contract

    check_contract("orders.yaml", table="sales.orders", executor=SqlServerExecutor(connect_sqlserver(...)))

Every statement is one SELECT on this database's own tables, translated from the SQL the rules are
written in (DuckDB's). SQL Server has no read only session, so anything else is refused before it is
sent, and the login should be able to read and nothing more.

**What is said differently, so a rule keeps its meaning.** Text is compared by code point: most
servers call ``Active`` and ``active`` the same word, and the rule does not. Empty text is not the
number 0 or the year 1900. An average of whole numbers is not rounded down. A pattern becomes
``LIKE`` tests (``like_pattern``), and one that cannot leaves its rule not evaluated.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from lakelogic.core.cloud_sql import _parts, group_by_expression
from lakelogic.core.database_sql import TIMEOUT_S, _DatabaseExecutor, one_select, rewrite

SQLSERVER_PORT = 1433
DRIVER = "ODBC Driver 18 for SQL Server"
#: A query waits this long for someone else's lock, then gives up.
LOCK_WAIT_S = 60
_EXACT = "Latin1_General_100_BIN2"

#: SQL Server's names, as a contract and every other source say them.
_TYPE_NAMES = {
    "uniqueidentifier": "uuid",
    "bit": "boolean",
    "float": "double",
    "real": "float",
    "datetime": "timestamp",
    "datetime2": "timestamp",
    "smalldatetime": "timestamp",
    "datetimeoffset": "timestamp",
    "timestamp": "binary(8)",  # a row's version, and never a time
    "money": "decimal(19,4)",
    "smallmoney": "decimal(10,4)",
    "sql_variant": "variant",
    "sysname": "varchar(128)",
    "ntext": "text",
}


def _type_name(said: str, length: int, precision: int, scale: int) -> str:
    if said in ("char", "varchar", "nchar", "nvarchar"):
        short = said.lstrip("n")
        return short if length < 0 else f"{short}({length // 2 if said[0] == 'n' else length})"
    if said in ("decimal", "numeric"):
        return f"decimal({precision},{scale})"
    return _TYPE_NAMES.get(said, said)


def _braced(value: str) -> str:
    return "{" + str(value).replace("}", "}}") + "}"


def _moment(raw: bytes) -> datetime:
    """A ``datetimeoffset`` as the driver hands it over, said in UTC."""
    import struct

    year, month, day, hour, minute, second, nanos, off_h, off_m = struct.unpack("<6hI2h", raw)
    zone = timezone(timedelta(hours=off_h, minutes=off_m))
    return datetime(year, month, day, hour, minute, second, nanos // 1000, zone).astimezone(timezone.utc)


def connect_sqlserver(
    host: str,
    database: str,
    user: str,
    password: str,
    *,
    port: int = SQLSERVER_PORT,
    encrypt: bool = True,
    trust_certificate: bool = True,
    connect_timeout: int = 15,
    timeout_s: int = TIMEOUT_S,
) -> Any:
    """A connection that says it only reads. Encrypted unless ``encrypt`` is False; with
    ``trust_certificate`` a certificate the server made itself is accepted, as most have."""
    import pyodbc

    if not re.fullmatch(r"[A-Za-z0-9_.:-]+", host):
        raise ValueError("That is not a server name.")
    conn = pyodbc.connect(
        f"DRIVER={{{DRIVER}}};SERVER=tcp:{host},{int(port)};DATABASE={_braced(database)};UID={_braced(user)};"
        f"PWD={_braced(password)};Encrypt={'yes' if encrypt else 'no'};"
        f"TrustServerCertificate={'yes' if trust_certificate else 'no'};ApplicationIntent=ReadOnly;APP=lakelogic",
        timeout=int(connect_timeout),
        autocommit=True,  # no transaction held open on their server
    )
    try:
        conn.timeout = int(timeout_s)
        conn.add_output_converter(-155, _moment)
        cur = conn.cursor()
        # A date in a rule is year, month, day whatever this login's language; and when two queries
        # block each other, ours is the one that stops.
        cur.execute(
            "SET LANGUAGE us_english; SET DATEFORMAT ymd; SET DEADLOCK_PRIORITY LOW; "
            f"SET LOCK_TIMEOUT {LOCK_WAIT_S * 1000}"
        )
        cur.close()
    except Exception:
        conn.close()
        raise
    return conn


class SqlServerExecutor(_DatabaseExecutor):
    """Runs LakeLogic's profile and rule queries in SQL Server."""

    dialect = "sqlserver_sql"

    def __init__(self, conn: Any):
        super().__init__(conn)
        self._estimates: Optional[bool] = None
        self._masked: Dict[str, List[str]] = {}
        #: table -> column -> how its text is held: 'n' (any character), '1' (one code page),
        #: 'page' (another code page), 'old' (text, ntext), 'image'
        self._kinds: Dict[str, Dict[str, str]] = {}

    # ── the words ─────────────────────────────────────────────────────────

    def translate(self, sql: str, columns: Iterable[Any] = ()) -> str:
        """``columns``: the table's ``(name, type)`` pairs, for a query written without a connection."""
        from lakelogic.core.pattern_sql import read_rule

        one_select(sql)
        tree = read_rule(sql)
        self._only_own_tables(tree)
        group_by_expression(tree)
        self._columns_as_written(tree, columns)
        return rewrite(tree, self._words).sql(dialect="tsql")

    @staticmethod
    def _only_own_tables(tree: Any) -> None:
        """OPENQUERY and a name of three or four parts reach other servers, where a SELECT can write."""
        from sqlglot import exp

        for table in tree.find_all(exp.Table):
            if table.args.get("catalog") or not isinstance(table.this, exp.Identifier):
                raise ValueError("Only a table of this database can be read, named as schema.table.")

    def _columns_as_written(self, tree: Any, columns: Iterable[Any]) -> None:
        """Each column by its exact name, and text compared by code point."""
        from sqlglot import exp

        from lakelogic.core.profile_findings import is_text_type

        real: Dict[str, Tuple[str, str]] = {}
        masked: Dict[str, str] = {}

        def know(name: str, kind: str) -> None:
            had = real.setdefault(name.lower(), (name, kind))
            if had[1] != kind:  # two tables with one name for two things: left as the rule says it
                real[name.lower()] = (name, "")

        for table in tree.find_all(exp.Table):
            if not table.db:
                continue
            full = f"{table.db}.{table.name}"
            try:
                found = self.columns(full)
            except Exception:  # noqa: BLE001 - the query itself will say what is wrong
                continue
            for name, _ in found:
                know(name, self._kinds[full].get(name, ""))
            masked.update({n.lower(): n for n in self._masked[full]})
        for pair in columns:
            name, kind = (pair, "") if isinstance(pair, str) else pair
            know(str(name), "1" if is_text_type(kind) and "uuid" not in str(kind).lower() else "")

        for column in list(tree.find_all(exp.Column)):
            if not isinstance(column.this, exp.Identifier):
                continue
            low = column.name.lower()
            if low in masked and low not in real:
                raise ValueError(f"{masked[low]} is masked for this login, so what it holds cannot be checked.")
            name, kind = real.get(low, ("", ""))
            if not name:
                continue
            column.this.replace(exp.to_identifier(name, quoted=True))
            parent = column.parent
            grouped = isinstance(parent, exp.Select) and parent.args.get("group")
            plain = isinstance(parent, (exp.Select, exp.Is, exp.Alias, exp.Count)) and not grouped
            if isinstance(parent, exp.Alias):
                plain = not (isinstance(parent.parent, exp.Select) and parent.parent.args.get("group"))
            if not kind or (plain and (kind not in ("old", "image") or not isinstance(parent, exp.Count))):
                continue
            exact = self._exact(column.copy(), kind)
            column.replace(
                exp.alias_(exact, name, quoted=True) if grouped and column.arg_key == "expressions" else exact
            )

    @staticmethod
    def _exact(value: Any, kind: str) -> Any:
        from sqlglot import exp

        if kind == "image":  # can be counted only as bytes
            return exp.Cast(this=value, to=exp.DataType.build("VARBINARY(MAX)", dialect="tsql"))
        if kind == "old":  # text and ntext can be read and nothing else
            value = exp.Cast(this=value, to=exp.DataType.build("NVARCHAR(MAX)", dialect="tsql"))
        elif kind == "page":  # letters this collation has no place for would become question marks
            value = exp.Cast(this=value, to=exp.DataType.build("NVARCHAR(4000)", dialect="tsql"))
        return exp.Collate(this=value, expression=exp.var(_EXACT))

    def _text(self, value: Any) -> Any:
        """Any value as text. 121 writes a date and time as 2026-12-31 23:59:59."""
        from sqlglot import exp

        if isinstance(value, exp.Collate) or (isinstance(value, exp.Literal) and value.is_string):
            return value
        said = exp.Anonymous(this="CONVERT", expressions=[exp.var("NVARCHAR(4000)"), value, exp.Literal.number(121)])
        return exp.Collate(this=said, expression=exp.var(_EXACT))

    def _words(self, node: Any) -> Any:
        """What SQL Server says differently, where a plain translation would change the answer."""
        import sqlglot
        from sqlglot import exp

        if isinstance(node, exp.Literal) and node.is_string and not node.name.isascii():
            return exp.National(this=node.name)
        if isinstance(node, (exp.If, exp.Where, exp.Having, exp.Not, exp.And, exp.Or)):
            case = node.parent if isinstance(node, exp.If) else None
            if not (isinstance(case, exp.Case) and case.this):  # CASE x WHEN 1: a value, not a condition
                for part in (node.this, node.expression if isinstance(node, exp.Connector) else None):
                    self._condition(part)
        elif isinstance(node, (exp.EQ, exp.NEQ)):
            for part in (node.this, node.expression):
                if isinstance(part.unnest(), (exp.Predicate, exp.Connector, exp.Not)):
                    said = part.unnest()
                    ifs = [exp.If(this=said.copy(), true=exp.Literal.number(1))]
                    ifs.append(exp.If(this=exp.not_(said.copy()), true=exp.Literal.number(0)))
                    part.replace(exp.Case(ifs=ifs))
        elif isinstance(node, exp.Is) and isinstance(node.expression, exp.Boolean):
            return exp.EQ(this=node.this.copy(), expression=node.expression.copy())
        elif isinstance(node, exp.Boolean) and (
            isinstance(node.parent, (exp.Coalesce, exp.Case))
            or (isinstance(node.parent, exp.If) and node.arg_key == "true")
        ):
            return exp.Literal.number(int(node.this))
        elif isinstance(node, exp.CurrentDate):
            return exp.cast(exp.Anonymous(this="GETDATE"), "date")
        elif isinstance(node, (exp.Add, exp.Sub)) and isinstance(node.expression, exp.Interval):
            return self._moved(node)
        elif isinstance(node, (exp.Add, exp.Sub)) and isinstance(node.this, exp.Cast) and node.this.to.is_type("date"):
            if isinstance(node.expression, exp.Literal) and node.expression.is_int:  # CURRENT_DATE - 1
                sign = "-" if isinstance(node, exp.Sub) else ""
                said = f"DATEADD(DAY, {sign}{node.expression.name}, {node.this.sql(dialect='tsql')})"
                return sqlglot.parse_one(said, read="tsql")
        elif isinstance(node, (exp.Like, exp.ILike)) and isinstance(node.expression, (exp.Literal, exp.National)):
            if isinstance(node, exp.ILike):
                lower = [exp.Lower(this=part.copy()) for part in (node.this, node.expression)]
                return exp.Like(this=lower[0], expression=lower[1])
            if "[" in node.expression.name:  # the start of a set here, an ordinary character in the rule
                node.expression.set("this", node.expression.name.replace("[", "[[]"))
        elif isinstance(node, exp.Filter):
            made, kept = node.this, node.expression.this
            inner = exp.Literal.number(1) if isinstance(made.this, exp.Star) else made.this
            made.set("this", exp.Case(ifs=[exp.If(this=kept.copy(), true=inner.copy())]))
            return made
        elif isinstance(node, exp.Count):
            node.set("big_int", True)
        elif isinstance(node, exp.ApproxDistinct):
            if self._can_estimate():
                return exp.Anonymous(this="APPROX_COUNT_DISTINCT", expressions=[node.this.copy()])
            return exp.Count(this=exp.Distinct(expressions=[node.this.copy()]), big_int=True)
        elif isinstance(node, exp.Sum) and isinstance(node.this, exp.Case):
            node.set("this", exp.cast(node.this.copy(), "bigint"))  # more than two billion rows can fail
        elif isinstance(node, exp.Avg):
            node.set("this", exp.cast(node.this.copy(), "double"))
        elif isinstance(node, exp.Length):
            dotted = f"LEN({self._text(node.this).sql(dialect='tsql')} + N'.') - 1"  # LEN drops spaces at the end
            return exp.paren(sqlglot.parse_one(dotted, read="tsql"))
        elif isinstance(node, exp.RegexpLike):
            from lakelogic.core.like_pattern import CANNOT, like_tests

            if not isinstance(node.expression, (exp.Literal, exp.National)) or node.args.get("flag"):
                raise ValueError(CANNOT)
            # Joined to N'' it is nvarchar, where LIKE counts the spaces at the end.
            value = f"({self._text(node.this).sql(dialect='tsql')} + N'')"
            return sqlglot.parse_one(like_tests(value, node.expression.name), read="tsql")
        elif isinstance(node, exp.TryCast):
            return self._try_cast(node)
        elif isinstance(node, exp.Cast) and node.to.is_type(*exp.DataType.TEXT_TYPES) and not node.to.expressions:
            return self._text(node.this.copy()) if not isinstance(node.parent, exp.Collate) else node
        elif hasattr(exp, "Translate") and isinstance(node, exp.Translate):
            node.set("this", self._text(node.this.copy()))
        elif isinstance(node, exp.Anonymous) and str(node.this).upper() == "NOW":
            return exp.Anonymous(this="GETDATE")
        elif isinstance(node, exp.Anonymous) and str(node.this).upper() == "TRANSLATE" and node.expressions:
            node.set("expressions", [self._text(node.expressions[0].copy()), *node.expressions[1:]])
        return node

    @staticmethod
    def _condition(part: Any) -> None:
        """``WHEN (is_open)``: a bit is a number here, so the condition has to say "is not 0"."""
        from sqlglot import exp

        said = part.unnest() if part is not None else None
        if isinstance(said, (exp.Column, exp.Coalesce, exp.Case)):
            part.replace(exp.paren(exp.NEQ(this=said.copy(), expression=exp.Literal.number(0))))

    @staticmethod
    def _moved(node: Any) -> Any:
        """``CURRENT_DATE - INTERVAL 30 DAY``."""
        import sqlglot
        from sqlglot import exp

        amount, unit = node.expression.this, node.expression.args.get("unit")
        unit = str(unit.name if unit is not None else "").upper().rstrip("S")
        if unit not in ("YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND"):
            raise ValueError("SQL Server cannot add this length of time.")
        number = amount.name if isinstance(amount, exp.Literal) else amount.sql(dialect="tsql")
        sign = "-" if isinstance(node, exp.Sub) else ""
        when = node.this.sql(dialect="tsql")
        return sqlglot.parse_one(f"DATEADD({unit}, {sign}({number}), CAST({when} AS DATETIME2))", read="tsql")

    def _try_cast(self, node: Any) -> Any:
        """SQL Server's TRY_CAST reads empty text as 0 and as 1900, '2026' as a day, and refuses to
        read '12.0' as a whole number. The rule expects none of that."""
        import sqlglot
        from sqlglot import exp

        target = node.to.sql(dialect="tsql")
        value = node.this.sql(dialect="tsql")
        text = self._text(node.this.copy()).sql(dialect="tsql")
        if node.to.is_type(*exp.DataType.INTEGER_TYPES):
            whole = f"TRY_CAST(ROUND(TRY_CAST({value} AS FLOAT), 0) AS {target})"
            said = f"CASE WHEN {text} LIKE '%[0-9]%' THEN COALESCE(TRY_CAST({value} AS {target}), {whole}) END"
        elif node.to.is_type(*exp.DataType.NUMERIC_TYPES):
            said = f"CASE WHEN {text} LIKE '%[0-9]%' THEN TRY_CAST({value} AS {target}) END"
        elif node.to.is_type(*exp.DataType.TEMPORAL_TYPES) and not node.to.is_type("time", "timetz"):
            day = "[0-9][0-9][0-9][0-9]-[0-9]%-[0-9]%"
            said = f"CASE WHEN LTRIM({text}) LIKE '{day}' THEN TRY_CAST({text} AS {target}) END"
        elif node.to.is_type(*exp.DataType.TEXT_TYPES) and not node.to.expressions:
            return self._text(node.this.copy())
        else:
            return node
        return sqlglot.parse_one(said, read="tsql")

    def _can_estimate(self) -> bool:
        """APPROX_COUNT_DISTINCT came with SQL Server 2019; Azure's editions (5 and 8) have it."""
        if self._estimates is None:
            _, rows = self._fetch(
                "SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT), "
                "CAST(PARSENAME(CAST(SERVERPROPERTY('ProductVersion') AS NVARCHAR(128)), 4) AS INT)",
                None,
                1,
            )
            self._estimates = rows[0][0] in (5, 8) or rows[0][1] >= 15
        return self._estimates

    # ── the catalogue ─────────────────────────────────────────────────────

    def columns(self, table: str):
        schema, name = _parts(table, 2, "schema.table")
        if table in self._columns:
            return self._columns[table]
        _, rows = self._fetch(
            # A type somebody named is read as the type beneath it, and a reader may not see it.
            # A column encrypted by the client (Always Encrypted) arrives as bytes.
            "SELECT c.name, CASE WHEN t.name IS NULL OR (t.is_user_defined = 1 AND t.is_assembly_type = 0) "
            "THEN TYPE_NAME(c.system_type_id) ELSE t.name END, c.max_length, c.precision, c.scale, "
            "CAST(COLLATIONPROPERTY(c.collation_name, 'CodePage') AS INT), c.encryption_type, "
            "CASE WHEN c.is_masked = 1 AND COALESCE(HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'UNMASK'), 0) = 0 "
            "AND COALESCE(HAS_PERMS_BY_NAME(f.full_name, 'OBJECT', 'UNMASK', c.name, 'COLUMN'), 0) = 0 "
            "THEN 1 ELSE 0 END "
            "FROM (SELECT QUOTENAME(?) + '.' + QUOTENAME(?) AS full_name) f "
            "JOIN sys.columns c ON c.object_id = OBJECT_ID(f.full_name) "
            "LEFT JOIN sys.types t ON t.user_type_id = c.user_type_id "
            "WHERE HAS_PERMS_BY_NAME(f.full_name, 'OBJECT', 'SELECT', c.name, 'COLUMN') = 1 ORDER BY c.column_id",
            (schema, name),
            None,
        )
        if not rows:
            raise ValueError(f"SQL Server lists no columns for {table}: the table is missing or not granted.")
        kinds: Dict[str, str] = {}
        out: List[Tuple[str, str]] = []
        self._masked[table] = [str(r[0]) for r in rows if r[7]]
        for column, kind, length, precision, scale, page, encrypted, masked in rows:
            if masked:
                continue  # every value would read as the mask
            column, kind = str(column), str(kind).lower()
            if encrypted is not None:
                kind, page = "varbinary", None
            if kind in ("text", "ntext"):
                kinds[column] = "old"
            elif kind == "image":
                kinds[column] = "image"
            elif kind in ("nchar", "nvarchar", "sysname"):
                kinds[column] = "n"
            elif kind in ("char", "varchar"):
                kinds[column] = "1" if page in (None, 1252) else "page"
            out.append((column, _type_name(kind, int(length), int(precision), int(scale))))
        self._kinds[table], self._columns[table] = kinds, out
        return out

    def tables(self, limit: int = 10_000) -> List[str]:
        _, rows = self._fetch(
            # temporal_type 1: the old versions of a table's rows, which the table itself stands for.
            f"SELECT TOP {int(limit)} s.name, o.name FROM sys.objects o "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "LEFT JOIN sys.tables t ON t.object_id = o.object_id "
            "WHERE o.type IN ('U', 'V') AND o.is_ms_shipped = 0 AND COALESCE(t.temporal_type, 0) <> 1 "
            "AND (HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(o.name), 'OBJECT', 'SELECT') = 1 "
            "OR EXISTS (SELECT 1 FROM sys.columns c WHERE c.object_id = o.object_id AND HAS_PERMS_BY_NAME("
            "QUOTENAME(s.name) + '.' + QUOTENAME(o.name), 'OBJECT', 'SELECT', c.name, 'COLUMN') = 1)) "
            # A dot or a quote in a name cannot be told apart from schema.table: not offered.
            "AND CHARINDEX('.', s.name + o.name) = 0 AND CHARINDEX('\"', s.name + o.name) = 0 ORDER BY 1, 2",
            None,
            None,
        )
        return [f"{s}.{t}" for s, t in rows]

    def writable(self) -> Optional[str]:
        may = " OR ".join(
            f"HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(o.name), 'OBJECT', '{right}') = 1"
            for right in ("INSERT", "UPDATE", "DELETE", "ALTER")
        )
        _, rows = self._fetch(
            "SELECT TOP 1 s.name + '.' + o.name FROM sys.tables o JOIN sys.schemas s ON s.schema_id = o.schema_id "
            f"WHERE o.is_ms_shipped = 0 AND ({may}) ORDER BY 1",
            None,
            1,
        )
        return str(rows[0][0]) if rows else None

    def describe(self, table: str) -> Dict[str, Any]:
        """The descriptions people wrote on a table and its columns. No row of data is read."""
        schema, name = _parts(table, 2, "schema.table")
        _, rows = self._fetch(
            "SELECT c.name, CAST(p.value AS NVARCHAR(4000)) FROM sys.extended_properties p "
            "LEFT JOIN sys.columns c ON c.object_id = p.major_id AND c.column_id = p.minor_id AND p.minor_id > 0 "
            "WHERE p.class = 1 AND p.name = 'MS_Description' "
            "AND p.major_id = OBJECT_ID(QUOTENAME(?) + '.' + QUOTENAME(?))",
            (schema, name),
            None,
        )
        said = {r[0]: str(r[1]).strip() for r in rows if str(r[1] or "").strip()}
        return {"description": said.pop(None, None), "columns": said, "tags": None}
