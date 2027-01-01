import re
import time

from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import polars as pl
from loguru import logger

from lakelogic.core.markers import CARRIED_MARKERS
from lakelogic.core.pattern_sql import for_duckdb
from lakelogic.engines.duckdb_sql import duckdb_candidates, reads_a_list_by_position, unescape_spark_literals
from lakelogic.engines.polars_rounding import as_decimal
from lakelogic.engines.polars_sql import SQLContext
from lakelogic.engines.polars_version import KEEP_EMPTY
from lakelogic.engines.base import (
    EngineAdapter,
    TransformationFailed,
    struct_drift_errors,
    dataset_rule_verdict,
    null_means_no_rows,
)
from lakelogic.core.models import runtime_category
from lakelogic.core.plain_values import plain_text
from ..core import types as _types


def _json_array_items(value):
    """A JSON-text array as a list of text items (objects re-serialised); a non-array is one item."""
    import json as _json

    if value is None:
        return None
    try:
        parsed = _json.loads(value)
    except (TypeError, ValueError):
        return [value]
    if not isinstance(parsed, list):
        parsed = [parsed]
    return [
        None if v is None else (_json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else str(v))
        for v in parsed
    ]


def _unix_timestamp_to_epoch(sql: str) -> str:
    """``UNIX_TIMESTAMP(x)`` -> ``EXTRACT(EPOCH FROM x)`` for each one-argument call (nested
    brackets and quoted strings inside ``x`` are respected)."""
    import re as _re

    out, i = [], 0
    pattern = _re.compile(r"\bUNIX_TIMESTAMP\s*\(", _re.IGNORECASE)
    while True:
        m = pattern.search(sql, i)
        if not m:
            out.append(sql[i:])
            return "".join(out)
        depth, j, quote, top_comma = 1, m.end(), None, False
        while j < len(sql) and depth:
            ch = sql[j]
            if quote:
                if ch == quote:
                    quote = None
            elif ch in "'\"":
                quote = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == "," and depth == 1:
                top_comma = True
            j += 1
        arg = sql[m.end() : j - 1]
        if depth or top_comma or not arg.strip():
            out.append(sql[i:j])  # unbalanced, or a form EPOCH cannot express: leave it
        else:
            out.append(sql[i : m.start()] + f"EXTRACT(EPOCH FROM {_unix_timestamp_to_epoch(arg)})")
        i = j


class PolarsAdapter(EngineAdapter):
    """
    Polars execution engine for LakeLogic.
    Supports row-level validation, aggregate metrics, and SQL-first transformations.
    """

    RULES_READ_AS_SPARK = False

    _link_cache: Dict[str, pl.LazyFrame] = {}
    engine_name: str = "polars"

    def _get_context(self, source_lf: pl.LazyFrame) -> SQLContext:
        """
        Creates a SQLContext with the source and all linked dependencies registered.

        Args:
            source_lf: Source LazyFrame.

        Returns:
            SQLContext with registered tables.
        """
        ctx = SQLContext()
        ctx.register(self.contract.dataset or "source", source_lf)
        self._register_links(ctx)

        return ctx

    @staticmethod
    def _numeric_compared_cols(row_rules, schema) -> set:
        """
        Return the Utf8 columns that a row rule compares against a numeric literal
        (e.g. ``age >= 30`` or ``30 < age``).

        The loader reads every column as Utf8 (``infer_schema_length=0``), so a
        numeric comparison on a column without a declared numeric type hits Polars'
        strict ``cannot compare string with numeric type`` error. Such columns are
        coerced to Float64 *for rule evaluation only*, so the comparison works while
        the emitted good/bad frames keep their original (string) dtypes.
        """
        import re as _re

        utf8_cols = [name for name, dtype in schema.items() if dtype == pl.Utf8]
        if not utf8_cols:
            return set()

        ops = r"(?:<=|>=|<>|!=|<|>|=)"
        found: set = set()
        for rule in row_rules:
            sql = getattr(rule, "sql", "") or ""
            for col in utf8_cols:
                cb = _re.escape(col)
                # `col <op> number`  OR  `number <op> col`
                pattern = rf"\b{cb}\b\s*{ops}\s*-?\d|-?\d[\d._]*\s*{ops}\s*\b{cb}\b"
                if _re.search(pattern, sql, _re.IGNORECASE):
                    found.add(col)
        return found

    def _register_links(self, ctx: SQLContext) -> None:
        """
        Register linked reference datasets into a SQLContext.

        Args:
            ctx: Polars SQLContext.
        """
        from lakelogic.engines.catalog_resolver import local_table_path

        for link in self.contract.links:
            try:
                # A local run (LAKELOGIC_TABLE_ROOT): a table link is the Delta folder under it.
                _local = local_table_path(link.path) if not link.table else None
                if _local:
                    link = link.model_copy(update={"path": _local, "type": "delta"})
                table_path = link.path[6:] if link.path and link.path.startswith("table:") else None
                if link.table or (link.type and link.type.lower() == "table") or table_path:
                    table_name = link.table or table_path or link.path
                    logger.warning(
                        f"Link '{link.name}' references table '{table_name}'."
                        " Table links are supported in Spark only for OSS."
                    )
                    continue

                if not link.path:
                    continue

                if link.path.startswith(("s3://", "gs://", "abfss://", "adl://", "https://")):
                    cache_enabled = False
                    try:
                        cache_enabled = bool(self.contract.metadata.get("cache_reference_links"))
                    except Exception:
                        pass

                    cache_key = f"{link.name}:{link.path}"
                    if cache_enabled and cache_key in self._link_cache:
                        ctx.register(link.name, self._link_cache[cache_key])
                        continue

                    try:
                        from deltalake import DeltaTable as _DT
                        from lakelogic.core.processor import DataProcessor as _DP

                        _dummy_proc = _DP.__new__(_DP)
                        _sopts = _dummy_proc._get_cloud_storage_options(link.path)
                        _dt = _DT(link.path, storage_options=_sopts)
                        link_lf = pl.from_arrow(_dt.to_pyarrow_table()).lazy()

                        # Column projection
                        if link.columns:
                            available = set(link_lf.collect_schema().names())
                            select_cols = [c for c in link.columns if c in available]
                            if select_cols:
                                link_lf = link_lf.select(select_cols)
                                logger.debug(f"Link '{link.name}' projected to {len(select_cols)} columns")

                        if cache_enabled:
                            self._link_cache[cache_key] = link_lf
                        ctx.register(link.name, link_lf)
                        logger.debug(f"Registered remote cloud link '{link.name}' from {link.path}")
                    except Exception as e:
                        logger.warning(f"Failed to load remote link {link.name} from {link.path}: {e}")
                    continue

                # Link paths are STORAGE references — resolved by the
                # registry from {silver_path}/{bronze_path}/etc placeholders.
                # Not anchored on the contract YAML's directory; see
                # materialization.py / quarantine.py / run_log.py for the
                # same _base_path-is-only-for-contract-local-files rule.
                path = Path(link.path)
                if not path.exists():
                    logger.warning(f"Link file not found: {path}")
                    continue

                cache_enabled = False
                try:
                    cache_enabled = bool(self.contract.metadata.get("cache_reference_links"))
                except Exception:
                    cache_enabled = False
                cache_key = f"{link.name}:{path}"
                if cache_enabled and cache_key in self._link_cache:
                    ctx.register(link.name, self._link_cache[cache_key])
                    continue

                if path.is_dir() and (path / "_delta_log").exists():
                    try:
                        from deltalake import DeltaTable as _DT

                        _dt = _DT(str(path))
                        # Use to_pyarrow_table() — the stable API across deltalake versions
                        arrow_tbl = _dt.to_pyarrow_table()
                        link_lf = pl.from_arrow(arrow_tbl).lazy()
                    except Exception as e:
                        logger.warning(f"Failed to load local Delta table {link.name} from {path}: {e}")
                        continue
                elif path.suffix.lower() == ".parquet":
                    link_lf = pl.scan_parquet(path)
                elif path.suffix.lower() == ".csv":
                    link_lf = pl.scan_csv(path)
                else:
                    logger.warning(f"Unsupported link format for {link.name}: {path}")
                    continue

                # Column projection — only keep specified columns. Skipped here
                # when filter/query is present so the predicate can reference
                # not-yet-projected columns; the post-pass projects afterwards.
                if link.columns and not (getattr(link, "filter", None) or getattr(link, "query", None)):
                    available = set(link_lf.collect_schema().names())
                    select_cols = [c for c in link.columns if c in available]
                    if select_cols:
                        link_lf = link_lf.select(select_cols)
                        logger.debug(f"Link '{link.name}' projected to {len(select_cols)} columns")

                if cache_enabled:
                    self._link_cache[cache_key] = link_lf
                ctx.register(link.name, link_lf)
            except Exception as e:
                logger.warning(f"Could not register link {link.name}: {e}")

        # Post-pass: load-time row subsetting for links that declare a portable
        # `filter` (WHERE) or an engine-specific `query` escape hatch. Runs after
        # every registration branch (local + remote) so it applies uniformly.
        # ``{link}`` in a query refers to the just-registered dataset.
        for link in self.contract.links:
            _flt = getattr(link, "filter", None)
            _qry = getattr(link, "query", None)
            if not (_flt or _qry):
                continue
            try:
                _sql = _qry.replace("{link}", link.name) if _qry else f"SELECT * FROM {link.name} WHERE {_flt}"
                _sub = ctx.execute(_sql, eager=False)
                # Apply the deferred column projection now (after the predicate).
                if link.columns:
                    _avail = set(_sub.collect_schema().names())
                    _keep = [c for c in link.columns if c in _avail]
                    if _keep:
                        _sub = _sub.select(_keep)
                ctx.register(link.name, _sub)
                logger.debug(f"Link '{link.name}' subset via {'query' if _qry else 'filter'}")
            except Exception as e:
                logger.warning(f"Could not apply link subset for '{link.name}': {e}")

    def _apply_sql_transformation(self, lf: pl.LazyFrame, sql: str) -> pl.LazyFrame:
        """
        Execute a SQL transformation against the current LazyFrame.

        Args:
            lf: Current LazyFrame.
            sql: SQL query to execute.

        Returns:
            The transformed LazyFrame.
        """
        # ── Idempotency guard ─────────────────────────────────────────────────
        # If the SQL adds new columns (e.g. `creation_date AS creation_date_raw`)
        # and those columns ALREADY exist in the frame (e.g. from generated test
        # data), Polars/DuckDB raise "duplicate output name".
        #
        # IMPORTANT: skip this guard when the query already uses SELECT * EXCLUDE
        # (col) — that syntax already handles overwrite.  Pre-dropping the column
        # first causes the subsequent engine to fail with "column not found to EXCLUDE".
        import re as _re

        _SQL_TYPE_KEYWORDS = {
            "DATE",
            "TIME",
            "TIMESTAMP",
            "DATETIME",
            "INTEGER",
            "INT",
            "BIGINT",
            "SMALLINT",
            "TINYINT",
            "FLOAT",
            "DOUBLE",
            "DECIMAL",
            "NUMERIC",
            "VARCHAR",
            "STRING",
            "TEXT",
            "BOOLEAN",
            "BOOL",
            "BLOB",
            "BINARY",
        }
        shadowed_warned: set = set()
        uses_exclude = bool(_re.search(r"\bEXCLUDE\b", sql, _re.IGNORECASE))
        if not uses_exclude:
            existing_cols = set(lf.collect_schema().names())
            # Remove REPLACE(...) blocks then find remaining AS aliases
            sql_no_replace = _re.sub(r"\bREPLACE\s*\([^)]*\)", "", sql, flags=_re.IGNORECASE | _re.DOTALL)
            new_aliases = {m.group(1) for m in _re.finditer(r'\bAS\s+(["`\w]+)', sql_no_replace, _re.IGNORECASE)}
            # Strip optional quotes, exclude SQL type keywords (e.g. CAST(x AS DATE))
            new_aliases = {
                a.strip('"').strip("'")
                for a in new_aliases
                if a.strip('"').strip("'").upper() not in _SQL_TYPE_KEYWORDS
            }
            cols_to_drop = new_aliases & existing_cols

            def _read_elsewhere(col: str) -> bool:
                # `amount * 2 AS amount` reads the input `amount`: dropping it first would fail
                # "column not found". Those go to the DuckDB path, which keeps the computed one.
                # A qualified read counts too: `COALESCE(f.store_code, 'Online') AS store_code`
                # reads the input through its alias, and dropping it failed the gold step
                # "no column named 'store_code' found in table 'f'" (2026-12-09).
                every = len(_re.findall(rf"(?<!\w){_re.escape(col)}(?!\w)", sql, _re.IGNORECASE))
                named = len(_re.findall(rf"\bAS\s+[\"`]?{_re.escape(col)}\b", sql, _re.IGNORECASE))
                return every > named

            # The computed value wins, as on every engine (core.sql_source), and says so: once,
            # whether the input column is dropped here or replaced by the SQL itself.
            from lakelogic.core.sql_source import warn_shadowed

            # Only `*` carries the input column through beside the computed one; an explicit
            # column list names each column once, so there is nothing to warn about.
            if _re.search(r"(?:\bSELECT|,)\s*(?:\w+\.)?\*", sql, _re.IGNORECASE):
                warn_shadowed(cols_to_drop)
                shadowed_warned = set(cols_to_drop)
            cols_to_drop = {c for c in cols_to_drop if not _read_elsewhere(c)}
            if cols_to_drop:
                lf = lf.drop(list(cols_to_drop))

        # Normalize Spark SQL dialect quirks (e.g. CAST(x AS STRING) → VARCHAR)
        sql = self._normalize_sql(sql)

        # ── Pre-load cloud Delta tables referenced in SQL ─────────────────
        # Scan for cloud URI paths (abfss://, s3://, gs://) in the SQL.
        # Pre-read them as Delta tables using authenticated storage options
        # and register them as named relations so JOINs work transparently.
        _cloud_tables: Dict[str, pl.LazyFrame] = {}
        _cloud_pattern = _re.compile(r'["\']?((?:abfss|s3|gs|az)://[^"\'\s,)]+)["\']?')
        for _m in _cloud_pattern.finditer(sql):
            _uri = _m.group(1).rstrip("/")
            if _uri in _cloud_tables:
                continue
            try:
                from deltalake import DeltaTable as _DT
                from lakelogic.core.processor import DataProcessor as _DP

                _dummy_proc = _DP.__new__(_DP)
                _sopts = _dummy_proc._get_cloud_storage_options(_uri)
                _dt = _DT(_uri, storage_options=_sopts)
                _cloud_lf = pl.from_arrow(_dt.to_pyarrow_table()).lazy()
                # Create a safe alias from the URI path segments
                _alias = _uri.rstrip("/").split("/")[-1]
                _cloud_tables[_uri] = _cloud_lf
                # Replace the full URI in the SQL with the short alias
                sql = sql.replace(f'"{_uri}"', _alias).replace(f"'{_uri}'", _alias).replace(_uri, _alias)
                logger.debug(f"Pre-loaded cloud Delta table '{_uri}' as '{_alias}' ({_cloud_lf.collect().height} rows)")
            except Exception as _e:
                logger.debug(f"Could not pre-load cloud path '{_uri}': {_e}")

        ctx = SQLContext()
        ctx.register("source", lf)
        if self.contract.dataset:
            ctx.register(self.contract.dataset, lf)
        self._register_links(ctx)
        for _alias_name, _cloud_lf in _cloud_tables.items():
            _safe_alias = _alias_name.rstrip("/").split("/")[-1]
            ctx.register(_safe_alias, _cloud_lf)
        try:
            # Spark unescapes string literals ('\\d' is the regex \d); polars SQL takes them as
            # written, so a rule or transform spelled for Spark never matched. `sql` itself stays
            # Spark-escaped: the DuckDB fallback translates it from Spark.
            if reads_a_list_by_position(sql):
                # Polars SQL counts list positions from 1 and Spark from 0: the answer would be
                # the next item, with no error. The DuckDB path below translates the position.
                raise ValueError("a list read by position runs through the Spark translation")
            res = ctx.execute(unescape_spark_literals(sql))
            return res.collect().lazy()
        except Exception as exc:
            import os

            if os.environ.get("LAKELOGIC_STRICT_POLARS", "0").lower() in ("1", "true", "yes"):
                raise exc

            try:
                import duckdb
            except Exception:
                raise exc
            logger.warning(f"Polars SQL failed; falling back to DuckDB for SQL transform: {exc}")
            con = duckdb.connect(database=":memory:")
            df = lf.collect()
            con.register("source", df.to_arrow())
            if self.contract.dataset:
                con.register(self.contract.dataset, df.to_arrow())
            # Register pre-loaded cloud tables in DuckDB context
            for _uri_key, _cloud_lf in _cloud_tables.items():
                _safe_alias = _uri_key.rstrip("/").split("/")[-1]
                con.register(_safe_alias, _cloud_lf.collect().to_arrow())
            for link in self.contract.links:  # pragma: no cover
                try:
                    if link.table or (link.type and link.type.lower() == "table"):
                        continue
                    if not link.path:
                        continue
                    if link.path.startswith(("s3://", "gs://", "abfss://", "adl://", "https://")):
                        continue
                    # Link paths are STORAGE references — see note above.
                    path = Path(link.path)
                    if not path.exists():
                        continue
                    if path.is_dir() and (path / "_delta_log").exists():
                        # Its folder also holds the files a later write replaced, so reading every
                        # parquet file brought old rows back. The Polars context already holds the
                        # table's current rows and is registered below.
                        continue
                    elif path.suffix.lower() == ".parquet":
                        col_clause = ", ".join(link.columns) if link.columns else "*"
                        link_sql = (
                            f"CREATE OR REPLACE VIEW {link.name} AS"
                            f" SELECT {col_clause} FROM read_parquet('{path.as_posix()}')"
                        )
                        con.execute(link_sql)
                    elif path.suffix.lower() == ".csv":
                        col_clause = ", ".join(link.columns) if link.columns else "*"
                        link_sql = (
                            f"CREATE OR REPLACE VIEW {link.name} AS"
                            f" SELECT {col_clause} FROM read_csv_auto('{path.as_posix()}')"
                        )
                        con.execute(link_sql)
                except Exception:
                    continue
            # Table links (and any other relation the polars context holds) are read into the
            # polars context by _register_links; the loop above only reads file links, so a gold
            # joining another table failed "Table ... does not exist" here (LakeConform
            # gold_fact_trip, LakeFreight gold_fact_customs_clearance).
            try:
                _have = {
                    r[0]
                    for r in con.execute(
                        "SELECT table_name FROM duckdb_tables() UNION ALL SELECT view_name FROM duckdb_views()"
                    ).fetchall()
                }
                _ctx_tables = ctx.tables()
            except Exception:  # noqa: BLE001 - nothing more to register
                _have, _ctx_tables = set(), []
            _have |= {"source", self.contract.dataset or "source"}
            for _name in _ctx_tables:
                if _name in _have:
                    continue
                try:
                    con.register(_name, ctx.execute(f'SELECT * FROM "{_name}"').collect().to_arrow())
                except Exception as _e:  # noqa: BLE001 - the query reports a missing table itself
                    logger.debug(f"DuckDB fallback could not register '{_name}': {_e}")
            # Contracts are authored in Spark SQL. Spark-only functions (`to_date`, `date_format`,
            # ...) fail on both Polars and DuckDB, so the translation is the retry; SQL that DuckDB
            # runs differently from Spark (REGEXP_REPLACE replaces the first match only, '\\d' in a
            # literal) is translated first (duckdb_sql.duckdb_candidates).
            _attempts = duckdb_candidates(sql)
            for _n, _q in enumerate(_attempts):
                try:
                    rel = con.query(_q)
                    if _q != sql:
                        logger.info("SQL transform: ran as DuckDB SQL translated from Spark SQL")
                    break
                except Exception:
                    if _n == len(_attempts) - 1:
                        raise
            out = rel.pl()
            con.close()
            # DuckDB renamed a repeated column `x_1` and kept the INPUT value under `x`: the
            # computed value wins, as on every engine (core.sql_source).
            from lakelogic.core.sql_source import suffixed_duplicates, warn_shadowed

            copies = suffixed_duplicates(df.columns, out.columns)
            if copies:
                if not set(copies) <= shadowed_warned:
                    warn_shadowed(set(copies) - shadowed_warned)
                out = out.with_columns([pl.col(c).alias(b) for b, c in copies.items()]).drop(list(copies.values()))
            return out.lazy()

    @staticmethod
    def _spark_string_to_boolean(col: pl.Expr) -> pl.Expr:
        """A string column cast to BOOLEAN as Spark casts it: trimmed, case-insensitive 't', 'true',
        'y', 'yes', '1' -> true; 'f', 'false', 'n', 'no', '0' -> false; anything else -> null.
        Polars refuses a direct String->Boolean cast ("Utf8View to Boolean not supported")."""
        _bnorm = col.cast(pl.Utf8, strict=False).str.strip_chars().str.to_lowercase()
        return (
            pl.when(_bnorm.is_in(["true", "t", "1", "yes", "y"]))
            .then(pl.lit(True))
            .when(_bnorm.is_in(["false", "f", "0", "no", "n"]))
            .then(pl.lit(False))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )

    @staticmethod
    def _spark_string_to_datetime(col: pl.Expr, dtype) -> pl.Expr:
        """A string column cast to a Datetime/Date. A plain String->Datetime cast accepts only the 'T'
        separator: the "2026-10-01 09:00:00" form that Spark, SQL databases, Excel and most CSV
        exports write became NULL (found reading MongoDB, 2026-10-07). The common forms are parsed
        explicitly (Polars 2 cannot cast text to a datetime).
        With an offset ("...+02:00", "...Z") first: parsed as an instant and converted to
        the target's zone, so a timestamp_tz keeps the moment it names (2026-11-19). Naive forms
        after, read as UTC wall time."""
        _t = col.str.strip_chars()
        _target = pl.Datetime("us") if dtype == pl.Date else dtype
        _cands = (
            [
                _t.str.to_datetime(fmt, strict=False, time_zone="UTC").cast(_target, strict=False)
                for fmt in (
                    "%Y-%m-%dT%H:%M:%S%.f%:z",
                    "%Y-%m-%d %H:%M:%S%.f%:z",
                    "%Y-%m-%dT%H:%M:%S%.f%z",
                )
            ]
            + [
                # An offset of hours only ("+02"), as PostgreSQL writes it.
                _t.str.to_datetime("%Y-%m-%dT%H:%M:%S%.f%#z", strict=False, time_zone="UTC").cast(_target, strict=False)
            ]
            + [
                _t.str.to_datetime(fmt, strict=False).cast(_target, strict=False)
                for fmt in (
                    "%Y-%m-%d %H:%M:%S%.f",
                    "%Y-%m-%dT%H:%M:%S%.f",
                    "%Y-%m-%dT%H:%M:%S%.fZ",
                    "%Y-%m-%d",
                    "%Y-%m-%dT%H:%M",
                    "%Y-%m-%dT%H:%M:%S%.f UTC",
                )
            ]
            # A comma before the fraction, as ISO 8601 also allows.
            + [
                _t.str.replace(",", ".", literal=True)
                .str.to_datetime("%Y-%m-%dT%H:%M:%S%.f", strict=False)
                .cast(_target, strict=False)
            ]
        )
        out = pl.coalesce(_cands)
        return out.dt.date() if dtype == pl.Date else out

    @classmethod
    def _cast_as(cls, col: pl.Expr, source, target) -> pl.Expr:
        """``col`` (of type ``source``) as ``target``, empty where it does not fit. Text becomes a date
        or timestamp by parsing: Polars 2 removed that cast."""
        if source == pl.String and (isinstance(target, pl.Datetime) or target in (pl.Datetime, pl.Date)):
            return cls._spark_string_to_datetime(col, pl.Datetime("us") if target is pl.Datetime else target)
        if isinstance(target, pl.Decimal):
            return as_decimal(col, source, target)
        return col.cast(target, strict=False)

    def _regex_sql(self, field: str, pattern: str) -> str:
        """Polars SQL regex predicate.

        The base emitter uses DuckDB's ``REGEXP_MATCHES``, which the Polars SQL
        engine does not implement (``unsupported function 'regexp_matches'``).
        Polars supports ``regexp_like(col, pattern)`` — emit that directly.
        """
        qfield = self._quote_ident(field)
        esc = str(pattern).replace("'", "''")
        return f"regexp_like({qfield}, '{esc}')"

    @staticmethod
    def _normalize_sql(sql: str) -> str:
        """
        Normalize Spark SQL dialect quirks into ANSI / DuckDB-compatible SQL.

        Substitutions (case-insensitive):

        **Temporal constants:**
          CURRENT_TIMESTAMP / NOW()  →  TIMESTAMP 'YYYY-MM-DD HH:MM:SS'
          CURRENT_DATE / CURRENT_DATE()  →  DATE 'YYYY-MM-DD' (Spark allows the brackets)
          CURRENT_TIME               →  TIME 'HH:MM:SS'
          UNIX_TIMESTAMP(ts)         →  EXTRACT(EPOCH FROM ts)

        **Spark type aliases in CAST:**
          CAST(x AS STRING)  →  CAST(x AS VARCHAR)
          CAST(x AS LONG)    →  CAST(x AS BIGINT)
          CAST(x AS SHORT)   →  CAST(x AS SMALLINT)
          CAST(x AS BYTE)    →  CAST(x AS TINYINT)
        """
        import datetime as _dt
        import re as _re

        now = _dt.datetime.now(_dt.timezone.utc)
        today_str = now.strftime("%Y-%m-%d")
        now_str = now.strftime("%Y-%m-%d %H:%M:%S")
        time_str = now.strftime("%H:%M:%S")

        sql = _re.sub(r"\bNOW\s*\(\s*\)", f"TIMESTAMP '{now_str}'", sql, flags=_re.IGNORECASE)
        sql = _re.sub(
            r"\bCURRENT_TIMESTAMP\b(?:\s*\(\s*\))?",
            f"TIMESTAMP '{now_str}'",
            sql,
            flags=_re.IGNORECASE,
        )
        sql = _re.sub(r"\bCURRENT_DATE\b(?:\s*\(\s*\))?", f"DATE '{today_str}'", sql, flags=_re.IGNORECASE)
        sql = _re.sub(r"\bCURRENT_TIME\b(?:\s*\(\s*\))?", f"TIME '{time_str}'", sql, flags=_re.IGNORECASE)

        # Spark's one-argument UNIX_TIMESTAMP(ts): seconds since the epoch. Polars SQL has no
        # such function; EXTRACT(EPOCH FROM ts) is the same number. The no-argument and
        # two-argument (string + format) forms are left for the DuckDB fallback.
        sql = _unix_timestamp_to_epoch(sql)

        # ── Spark type aliases → ANSI equivalents in CAST() ──────────────
        # Only replace inside "AS <type>" patterns to avoid clobbering
        # column names or aliases that happen to match.
        _SPARK_TYPE_MAP = {
            "STRING": "VARCHAR",
            "TEXT": "VARCHAR",  # sqlglot Spark→DuckDB emits TEXT
            "LONG": "BIGINT",
            "SHORT": "SMALLINT",
            "BYTE": "TINYINT",
        }
        for spark_type, ansi_type in _SPARK_TYPE_MAP.items():
            sql = _re.sub(
                rf"\bAS\s+{spark_type}\b",
                f"AS {ansi_type}",
                sql,
                flags=_re.IGNORECASE,
            )

        return sql

    def _try_native_polars_derive(self, raw_sql: str, field_name: str, lf: pl.LazyFrame) -> Optional[pl.LazyFrame]:
        """
        Attempt to resolve a derive SQL expression using native Polars expressions.

        Matches common Spark SQL functions that have clean Polars equivalents,
        bypassing SQL contexts and DuckDB entirely.

        Supported patterns:
          - try_to_date(CAST(col AS STRING), 'yyyyMMdd')
            → pl.col(col).cast(Utf8).str.to_date(format="%Y%m%d", strict=False)
          - timestamp_micros(col)
            → pl.col(col).cast(Datetime(time_unit="us", time_zone="UTC"))

        Args:
            raw_sql: The original (un-transpiled) derive SQL from the contract.
            field_name: Output column name.
            lf: Current LazyFrame.

        Returns:
            LazyFrame with the derived column added, or None if no pattern matched.
        """
        import re as _re

        sql = raw_sql.strip()

        # ── Pattern 1: try_to_date(CAST(col AS STRING), 'fmt') ───────────────
        m = _re.match(
            r"try_to_date\s*\(\s*CAST\s*\(\s*(\w+)\s+AS\s+STRING\s*\)\s*,\s*'([^']+)'\s*\)",
            sql,
            _re.IGNORECASE,
        )
        if m:
            col_name, spark_fmt = m.group(1), m.group(2)
            # Convert Spark format tokens → Python strftime tokens
            py_fmt = spark_fmt.replace("yyyy", "%Y").replace("MM", "%m").replace("dd", "%d")
            logger.debug(f"Native Polars derive: try_to_date({col_name}, '{spark_fmt}') → str.to_date('{py_fmt}')")
            return lf.with_columns(
                pl.col(col_name).cast(pl.Utf8, strict=False).str.to_date(format=py_fmt, strict=False).alias(field_name)
            )

        # ── Pattern 1b: CAST / TRY_CAST(col AS DATE) ─────────────────────────
        # The transpiler turns CAST into TRY_CAST, and Polars SQL's TRY_CAST of a timestamp
        # STRING to DATE returns null without raising — so the DuckDB fallback never ran and
        # `event_date = CAST(event_ts AS DATE)` was null on every row where Spark and DuckDB
        # give the date (LakeWell silver_pos_transaction, 2026-12-02). Read it the way they do.
        m = _re.match(r"^(?:TRY_)?CAST\s*\(\s*(\w+)\s+AS\s+DATE\s*\)$", sql, _re.IGNORECASE)
        if m:
            col_name = m.group(1)
            schema = lf.collect_schema()
            if col_name not in schema.names():
                return None
            dtype = schema[col_name]
            col = pl.col(col_name)
            if dtype == pl.Date:
                expr = col
            elif isinstance(dtype, pl.Datetime):
                expr = col.dt.date()
            elif dtype in (pl.Utf8, pl.String):
                # An explicit ISO format: inferring one raises ("could not find an appropriate
                # format") on a column whose first values do not settle it, even non-strict.
                # The date part of `2026-11-11`, `2026-11-11T14:52:56` and `2026-11-11 14:52`.
                expr = col.str.strip_chars().str.slice(0, 10).str.to_date(format="%Y-%m-%d", strict=False)
            else:
                return None
            logger.debug(f"Native Polars derive: CAST({col_name} AS DATE) → date of {dtype}")
            return lf.with_columns(expr.alias(field_name))

        # ── Pattern 2: timestamp_micros(col) ─────────────────────────────────
        m = _re.match(
            r"timestamp_micros\s*\(\s*(\w+)\s*\)",
            sql,
            _re.IGNORECASE,
        )
        if m:
            col_name = m.group(1)
            logger.debug(f"Native Polars derive: timestamp_micros({col_name}) → cast(Datetime(us, UTC))")
            return lf.with_columns(
                self._cast_as(
                    pl.col(col_name), lf.collect_schema().get(col_name), pl.Datetime(time_unit="us", time_zone="UTC")
                ).alias(field_name)
            )

        # ── Pattern 3: CONCAT(col, 'literal', CAST(col AS VARCHAR)) ──────────
        # Matches: CONCAT(transaction_id, '||', CAST(conversion_timestamp As varchar))
        # Or: CONCAT(col1, 'str', col2)
        m = _re.match(r"^CONCAT\s*\((.*?)\)$", sql, _re.IGNORECASE | _re.DOTALL)
        if m:
            args_str = m.group(1)
            # Simple split by comma (doesn't handle commas inside nested parens perfectly,
            # but good enough for our standard derivation patterns)
            args = [a.strip() for a in args_str.split(",")]
            exprs = []
            valid = True
            for a in args:
                if a.startswith("'") and a.endswith("'"):
                    exprs.append(pl.lit(a[1:-1]))
                elif a.startswith('"') and a.endswith('"'):
                    exprs.append(pl.lit(a[1:-1]))
                else:
                    # check for CAST(x AS type)
                    cm = _re.match(r"CAST\s*\(\s*(\w+)\s+AS\s+\w+\s*\)", a, _re.IGNORECASE)
                    if cm:
                        exprs.append(pl.col(cm.group(1)).cast(pl.Utf8, strict=False))
                    elif _re.match(r"^\w+$", a):  # pure column name
                        exprs.append(pl.col(a).cast(pl.Utf8, strict=False))
                    else:
                        valid = False
                        break
            if valid and len(exprs) > 0:
                logger.debug("Native Polars derive: CONCAT(...) → concat_str(...)")
                return lf.with_columns(pl.concat_str(exprs).alias(field_name))

        return None

    @staticmethod
    def _json_path_for_polars(path: str) -> str:
        """Rewrite a quoted JSON path key into the bracket form Polars can compile.

        ``$."my key"`` does not compile — it raises ComputeError ('error compiling
        JSON path expression') and takes the whole run down, so any key containing a
        space was unreachable on this engine. ``$['my key']`` works, so translate.
        """
        import re as _re

        return _re.sub(r"\.\"([^\"]+)\"", lambda m: f"['{m.group(1)}']", str(path))

    def _json_extract_expr(self, cfg):
        """Build the json_extract expression, with a cast that actually applies.

        Temporal targets go through ``str.to_datetime``/``str.to_date`` rather than a
        plain cast. Casting the extracted STRING straight to Datetime silently yields
        null for a date-only value like "2024-01-15" — so a column declared
        `cast: timestamp` arrived empty, with nothing reported.
        """
        import polars as pl

        extracted = pl.col(cfg.source).str.json_path_match(self._json_path_for_polars(cfg.path))
        if not cfg.cast:
            return extracted

        key = str(cfg.cast).lower()
        if key in ("timestamp", "datetime"):
            return extracted.str.to_datetime(strict=False)
        if key == "date":
            return extracted.str.to_date(strict=False)

        dtype = self._to_polars_dtype(cfg.cast) or pl.Utf8
        return self._cast_as(extracted, pl.String, dtype)

    def _all_as_text(self, schema) -> list:
        """Every column but LakeLogic's own as text, for ``cast_to_string`` (raw Bronze).
        A list or struct becomes JSON, as on the typed path: Polars cannot cast it to a
        string at all, and its display form drops the field names."""
        import json as _json

        def _dump(v):
            if v is None:
                return None
            return _json.dumps(v.to_list() if hasattr(v, "to_list") else v, ensure_ascii=False, separators=(",", ":"))

        out = []
        for col, dtype in schema.items():
            if self._keeps_its_type(col):
                continue
            if isinstance(dtype, (pl.List, pl.Struct)):
                out.append(pl.col(col).map_elements(_dump, return_dtype=pl.Utf8).alias(col))
            else:
                out.append(pl.col(col).cast(pl.Utf8, strict=False))
        return out

    def _to_polars_dtype(self, type_name: str):
        """
        Map contract type names to Polars dtypes.

        Args:
            type_name: Logical type name from contract.

        Returns:
            Polars dtype or None.
        """
        type_name = (type_name or "").lower().strip()
        # Parameterised `decimal(p,s)` is not a registry key (the DDL resolves it to a
        # true DECIMAL(p,s) separately). Returning None here left the column UNCAST — a
        # string "24.56" stayed a string in silver, and every gold `SUM(cost)` over it
        # failed with sum(VARCHAR). Cast to the same DECIMAL(p,s) the table is created with.
        _dec = re.match(r"^(?:decimal|numeric)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)$", type_name)
        if _dec:
            return pl.Decimal(int(_dec.group(1)), int(_dec.group(2) or 0))
        # One registry, shared with the DDL. This map said Float64 for `float`
        # while the column was created FLOAT — the same disagreement that broke
        # the Spark write, just silent here because Polars does not check.
        if not _types.is_known(type_name):
            return None
        return _types.polars_dtype(type_name)

    def _apply_schema(self, lf: pl.LazyFrame) -> Tuple[pl.LazyFrame, List[str]]:
        """
        Apply schema casts, missing columns, and unknown field handling.

        Args:
            lf: Input LazyFrame.

        Returns:
            Tuple of (LazyFrame, schema_errors).
        """
        if not self.contract.model or not self.contract.model.fields:
            if self.contract.server and self.contract.server.mode == "ingest" and self.contract.server.cast_to_string:
                lf = lf.with_columns(self._all_as_text(lf.collect_schema()))
            return lf, []

        expected_fields = [f.name for f in self.contract.model.fields]
        existing_cols = lf.collect_schema().names()
        existing = set(existing_cols)
        expected = set(expected_fields)

        missing = expected - existing
        unknown = existing - expected

        # Exclude transient, framework, and lineage columns from unknown field assessment
        transient_cols = {"rn", "__index_level_0__", "_row_number"}
        system_cols = {c for c in unknown if c.startswith("_lakelogic_") or c in CARRIED_MARKERS}
        unknown = unknown - transient_cols - system_cols - self._lineage_columns()

        for col in missing:
            lf = lf.with_columns(pl.lit(None).alias(col))

        server = self.contract.server
        from lakelogic.core.models import SchemaPolicy as _SP

        _sp_defaults = _SP()
        evolution = _sp_defaults.evolution
        policy = _sp_defaults.unknown_fields
        cast_to_string = False

        if server:
            cast_to_string = bool(server.cast_to_string)
        from lakelogic.core.models import effective_schema_policy

        _sp = effective_schema_policy(self.contract)
        evolution = (_sp.evolution or _sp_defaults.evolution).lower()
        policy = (_sp.unknown_fields or _sp_defaults.unknown_fields).lower()

        self._type_err_cols = []
        # A record the READER rejected (fixed-width: wrong record length) carries its reason in
        # this column; it quarantines the row exactly like a failed cast.
        if "__type_err__record" in lf.collect_schema().names():
            self._type_err_cols.append("__type_err__record")

        if cast_to_string:
            lf = lf.with_columns(self._all_as_text(lf.collect_schema()))
        else:
            current_schema = lf.collect_schema()
            exprs = []
            for field in self.contract.model.fields:
                dtype = self._to_polars_dtype(field.type)
                if dtype is None:
                    continue
                if field.name not in current_schema.names():
                    continue
                current_dtype = current_schema[field.name]
                # List[*] / Struct → String: serialise to JSON, not to Polars' own
                # display form. Polars renders a struct POSITIONALLY ('{1,"x"}'),
                # discarding the field names — lossy, and unparseable by any JSON
                # reader. A nested value stored in a string column has to round-trip.
                if isinstance(current_dtype, (pl.List, pl.Struct)) and dtype == pl.Utf8:
                    import json as _json

                    exprs.append(
                        pl.col(field.name)
                        .map_elements(
                            lambda v: (
                                _json.dumps(
                                    v.to_list() if hasattr(v, "to_list") else v,
                                    ensure_ascii=False,
                                    separators=(",", ":"),  # compact — match DuckDB to_json
                                )
                                if v is not None
                                else None
                            ),
                            return_dtype=pl.Utf8,
                        )
                        .alias(field.name)
                    )
                elif dtype == pl.Boolean and current_dtype != pl.Boolean:
                    # Polars refuses a direct String→Boolean cast ("casting from
                    # Utf8View to Boolean not supported"), which would crash the
                    # whole contract. Map the common textual truthy/falsy tokens
                    # explicitly; anything unrecognized becomes null and is
                    # quarantined as a type mismatch, identical to the numeric path.
                    cast_expr = self._spark_string_to_boolean(pl.col(field.name))
                    err_col = f"__type_err_{field.name}"
                    self._type_err_cols.append(err_col)
                    msg = f"Type Mismatch: {field.name} cannot be cast to {field.type}"
                    exprs.append(
                        pl.when(pl.col(field.name).is_not_null() & cast_expr.is_null())
                        .then(pl.lit(msg))
                        .otherwise(pl.lit(None))
                        .alias(err_col)
                    )
                    exprs.append(cast_expr.alias(field.name))
                else:
                    is_decimal = isinstance(dtype, pl.Decimal) or dtype == pl.Decimal
                    if isinstance(dtype, pl.Decimal) and (
                        current_dtype in (pl.String, pl.Float32, pl.Float64) or isinstance(current_dtype, pl.Decimal)
                    ):
                        cast_expr = as_decimal(pl.col(field.name), current_dtype, dtype)
                    elif is_decimal and current_dtype != pl.Utf8 and not isinstance(current_dtype, pl.Decimal):
                        # A number -> Decimal cast RAISES on overflow even with strict=False
                        # ("decimal precision 10 can't fit values with 11 digits"), crashing
                        # the whole contract. Via text, an overflow is a null — quarantined on
                        # that row, the same as DuckDB's TRY_CAST and Spark's try_cast.
                        cast_expr = pl.col(field.name).cast(pl.Utf8).cast(dtype, strict=False)
                    elif current_dtype in (pl.Utf8, pl.String) and (
                        isinstance(dtype, pl.Datetime) or dtype in (pl.Datetime, pl.Date)
                    ):
                        # A plain String->Datetime cast accepts only the 'T' separator: the
                        # "2026-10-01 09:00:00" form that SQL databases, Excel and most CSV exports
                        # write became NULL and the row was quarantined as a type mismatch (found
                        # reading MongoDB, 2026-10-07). Parse the common forms explicitly; the old
                        # cast stays as the final fallback so nothing that parsed before regresses.
                        cast_expr = self._spark_string_to_datetime(pl.col(field.name), dtype)
                    else:
                        cast_expr = pl.col(field.name).cast(dtype, strict=False)
                    err_col = f"__type_err_{field.name}"
                    self._type_err_cols.append(err_col)
                    msg = (
                        f"Type Mismatch: {field.name} exceeds {field.type} or is not a number"
                        if is_decimal
                        else f"Type Mismatch: {field.name} cannot be cast to {field.type}"
                    )
                    exprs.append(
                        pl.when(pl.col(field.name).is_not_null() & cast_expr.is_null())
                        .then(pl.lit(msg))
                        .otherwise(pl.lit(None))
                        .alias(err_col)
                    )
                    exprs.append(cast_expr.alias(field.name))
            if exprs:
                lf = lf.with_columns(exprs)

        # ── Detect post-phase SQL transforms that reshape columns ────────────
        # When a contract has a post-phase SQL transform (e.g. gold aggregation
        # with GROUP BY), the model fields describe the *output* of the SQL, not
        # the source.  Strict missing/unknown enforcement at this stage would
        # produce false positives because the source columns haven't been
        # transformed yet (post-transforms run AFTER schema enforcement).
        _has_post_sql = False
        if self.contract.transformations:
            for _t in self.contract.transformations:
                _phase = (getattr(_t, "phase", None) or "post").lower()
                if _phase == "post" and getattr(_t, "sql", None):
                    _has_post_sql = True
                    break

        # SCD2 mechanics columns (rider_sk, effective_from/to, is_current,
        # version_number, _change_reason) are injected by the materializer AFTER
        # this check runs, so don't flag them as missing here.
        _scd2_injected = self._scd2_injected_columns()
        if _scd2_injected:
            missing = missing - _scd2_injected

        schema_errors: List[str] = []

        # Drift INSIDE a struct. `missing` above compares top-level names only, so a
        # struct that lost declared members passed as long as the column itself was
        # present — the declaration was treated as a label, not a shape. Reported
        # regardless of the evolution policy: losing a declared member is a breach of
        # the type, not an additive change a lenient policy is meant to tolerate.
        try:
            _schema = lf.collect_schema()
            _members = {
                name: ([f.name for f in dt.fields] if isinstance(dt, pl.Struct) else None)
                for name, dt in zip(_schema.names(), _schema.dtypes())
            }
            schema_errors.extend(struct_drift_errors(self.contract.model.fields, _members))
        except Exception as exc:  # never let the extra check break a working run
            logger.debug(f"struct drift check skipped: {exc}")

        if evolution == "strict" and missing and not _has_post_sql:
            schema_errors.append(f"Missing fields: {', '.join(sorted(missing))}")

        if policy == "drop" and unknown:
            if not _has_post_sql:
                lf = lf.drop(list(unknown))
        elif policy == "quarantine" and unknown and not _has_post_sql:
            schema_errors.append(f"Unknown fields present: {', '.join(sorted(unknown))}")

        self.schema_drift = {
            "missing_fields": sorted(missing),
            "unknown_fields": sorted(unknown),
            "policy": policy,
            "evolution": evolution or "",
        }

        return lf, schema_errors

    def execute(self, df: Any) -> Tuple[pl.DataFrame, pl.DataFrame]:
        """
        Execute the contract on a Polars dataframe.

        Args:
            df: Input dataframe (Polars/Pandas/compatible).

        Returns:
            Tuple of (good_df, bad_df).
        """
        start_time = time.perf_counter()
        self.dataset_rule_results = []
        self.schema_drift = {}
        self.trace = []

        # 0. Load as LazyFrame
        if isinstance(df, pl.DataFrame):
            lf = df.lazy()
        elif isinstance(df, pl.LazyFrame):
            lf = df
        else:
            lf = pl.from_pandas(df).lazy() if hasattr(df, "to_numpy") else pl.DataFrame(df).lazy()

        raw_count = self._get_row_count(lf)
        self._add_trace(
            "Load Source",
            input_rows=None,
            output_rows=raw_count,
            duration_ms=(time.perf_counter() - start_time) * 1000,
        )

        # 0.25 Apply renames, filters, deduplication before schema enforcement
        # This handles the 'supersede' case where we want to clean data ASAP
        if self.contract.transformations:
            step_start = time.perf_counter()
            pre_input_count = raw_count
            # Computed once here: every later step, count and rule reads the result, not the plan.
            lf = self._apply_pre_transformations(lf).collect().lazy()
            pre_output_count = self._get_row_count(lf)
            self._add_trace(
                "Pre-Transformations",
                input_rows=pre_input_count,
                output_rows=pre_output_count,
                duration_ms=(time.perf_counter() - step_start) * 1000,
            )

        # 0.5 Apply schema enforcement (casts, missing cols, unknowns)
        step_start = time.perf_counter()
        schema_input_count = self._get_row_count(lf) if self.contract.transformations else raw_count
        lf, schema_errors = self._apply_schema(lf)
        schema_output_count = schema_input_count  # casts and columns only: no row is added or removed
        self._add_trace(
            "Schema Enforcement",
            input_rows=schema_input_count,
            output_rows=schema_output_count,
            duration_ms=(time.perf_counter() - step_start) * 1000,
            details={"errors": schema_errors},
        )

        # Execution order (OLC; one definition in lakelogic.core.rule_phases):
        #   type checks + PRE rules -> good/bad split -> post transforms on GOOD rows -> POST rules.
        # Until 2026-10-07 Polars applied post transforms to every row and then ran every rule,
        # whatever its phase, while Spark followed the spec: one contract, two results.
        row_rules = self.get_row_rules()
        pre_rules = [r for r in row_rules if str(getattr(r, "phase", "pre") or "pre").lower() != "post"]
        post_rules = [r for r in row_rules if str(getattr(r, "phase", "pre") or "pre").lower() == "post"]

        lf_with_errors, internal_cols, _aux_to_drop = self._evaluate_row_rules(
            lf, pre_rules, schema_errors, list(getattr(self, "_type_err_cols", [])), "_rule_"
        )
        good_lf, bad_lf = self._split_on_errors(
            lf_with_errors,
            good_drops=internal_cols + _aux_to_drop + [self.ERROR_COLUMN, self.CATEGORY_COLUMN],
            bad_drops=_aux_to_drop,
        )

        # Post transforms: GOOD rows only (a quarantined row keeps the shape it failed in).
        ctx = self._get_context(good_lf)
        if self.contract.transformations:
            step_start = time.perf_counter()
            post_input_count = self._get_row_count(good_lf)
            good_lf = self._apply_post_transformations(good_lf, ctx).collect().lazy()
            self._add_trace(
                "Post-Transformations",
                input_rows=post_input_count,
                output_rows=self._get_row_count(good_lf),
                duration_ms=(time.perf_counter() - step_start) * 1000,
            )

        if post_rules:
            post_with_errors, post_internal, _ = self._evaluate_row_rules(good_lf, post_rules, [], [], "_post_rule_")
            good_lf, post_bad_lf = self._split_on_errors(
                post_with_errors,
                good_drops=post_internal + [self.ERROR_COLUMN, self.CATEGORY_COLUMN],
                bad_drops=post_internal,
            )
            bad_lf = pl.concat([bad_lf, post_bad_lf], how="diagonal_relaxed")

        bad_lf = bad_lf.with_columns(
            [pl.lit("active").alias("quarantine_state"), pl.lit(False).alias("quarantine_reprocessed")]
        )

        # 3. Apply Dataset-Level (Aggregate) Checks — on the final good rows, as before.
        ctx = self._get_context(good_lf)
        self._run_dataset_rules(good_lf, ctx)

        include_errors = True
        if self.contract.quarantine:
            include_errors = self.contract.quarantine.include_error_reason

        if not include_errors:
            bad_lf = bad_lf.drop([self.ERROR_COLUMN, self.CATEGORY_COLUMN])

        return good_lf.collect(), bad_lf.drop(internal_cols, strict=False).collect()

    def _split_on_errors(
        self, lf_with_errors: pl.LazyFrame, good_drops: List[str], bad_drops: List[str]
    ) -> Tuple[pl.LazyFrame, pl.LazyFrame]:
        """``(good rows, rejected rows)`` from ONE evaluation of the rules.

        As two lazy filters, every row count, every dataset rule and each side of the result read
        the source and ran every cast and rule again (2026-12-20).
        """
        judged = lf_with_errors.collect()
        has_errors = judged.get_column(self.ERROR_COLUMN).list.len() > 0
        good = judged.drop(good_drops).filter(~has_errors)
        bad = judged.drop(bad_drops).filter(has_errors)
        return good.lazy(), bad.lazy()

    def _pivot_first_last(self, lf, plan):
        """A pivot whose aggregations are all first/last, built without SQL; else ``None``.

        Polars SQL cannot skip blanks in FIRST/LAST (no FILTER, no ANY_VALUE), and a pivot is
        mostly blanks: the SQL form returned empty where a value existed.
        """
        columns = plan.get("columns") or []
        if not columns or any(agg not in ("first", "any_value", "last") for _, _, _, agg in columns):
            return None
        pivot_col, fill = pl.col(plan["pivot_col"]), plan.get("fill_value")
        exprs = []
        for alias, value_col, value, agg in columns:
            picked = pl.col(value_col).filter(pivot_col == value).drop_nulls()
            picked = picked.last() if agg == "last" else picked.first()
            exprs.append((picked if fill is None else picked.fill_null(fill)).alias(alias))
        id_vars = plan.get("id_vars") or []
        if id_vars:
            return lf.group_by(id_vars, maintain_order=True).agg(exprs)
        return lf.select(exprs)

    def _reference_rule_columns(self, lf, row_rules, ctx, prefix):
        """Evaluate referential-integrity and lifecycle-window rules as joins, not SQL.

        Their SQL puts a subquery inside a row expression, which Polars SQL refuses ("subplan
        not allowed in this context"): the run failed outright. Returns the frame with one
        boolean column per such rule, and ``{rule index: column name}``.
        """
        parts = self._reference_rules()
        cols: Dict[int, str] = {}
        for i, rule in enumerate(row_rules):
            spec = parts.get(rule.name)
            if not spec:
                continue
            col = f"__ll_ref_{prefix}{i}"
            try:
                ref = ctx.execute(f"SELECT * FROM {spec['reference']}")
            except Exception as exc:
                logger.warning(f"Rule '{rule.name}': reference '{spec['reference']}' is not loaded: {exc}")
                continue
            schema, ref_schema = lf.collect_schema(), ref.collect_schema()
            if spec["kind"] == "referential_integrity":
                keys = (
                    ref.select(self._cast_as(pl.col(spec["key"]), ref_schema.get(spec["key"]), schema[spec["field"]]))
                    .drop_nulls()
                    .unique()
                    .collect()
                    .to_series()
                )
                # An empty value names no record, so it passes: the same as on the other engines.
                field = pl.col(spec["field"])
                lf = lf.with_columns((field.is_null() | field.is_in(keys.implode())).alias(col))
            else:
                ts_type = schema[spec["event_ts"]]
                window = (
                    ref.select(
                        *(
                            self._cast_as(pl.col(spec[k]), ref_schema.get(spec[k]), to).alias(name)
                            for k, to, name in (
                                ("reference_key", schema[spec["event_key"]], "__ll_k"),
                                ("start_field", ts_type, "__ll_s"),
                                ("end_field", ts_type, "__ll_e"),
                            )
                        )
                    )
                    .group_by("__ll_k")
                    .agg(pl.col("__ll_s").max(), pl.col("__ll_e").max())
                )
                end = pl.coalesce(pl.col("__ll_e"), self._cast_as(pl.lit(str(spec["end_default"])), pl.String, ts_type))
                ts = pl.col(spec["event_ts"])
                lf = (
                    lf.join(window, left_on=spec["event_key"], right_on="__ll_k", how="left", maintain_order="left")
                    .with_columns(((ts >= pl.col("__ll_s")) & (end >= ts)).alias(col))
                    .drop("__ll_s", "__ll_e")
                )
            cols[i] = col
        return lf, cols

    def _evaluate_row_rules(self, lf, row_rules, schema_errors, type_err_cols, prefix):
        """Attach ERROR/CATEGORY columns for ``row_rules`` (+ schema and type errors) to ``lf``.

        Returns ``(lf_with_errors, internal_cols, aux_cols)``. Run once for the pre-phase checks
        and once, after post transforms, for the post-phase ones.
        """
        post_output_count = None
        ctx = self._get_context(lf)

        if row_rules:
            step_start = time.perf_counter()
            lf, native_rule_cols = self._reference_rule_columns(lf, row_rules, ctx, prefix)
            if native_rule_cols:
                ctx = self._get_context(lf)
            rule_exprs = []
            for i, rule in enumerate(row_rules):
                rule_sql = (
                    f'"{native_rule_cols[i]}"'
                    if i in native_rule_cols
                    else self._normalize_sql(rule.sql)
                    if self._is_built_rule(rule)
                    else unescape_spark_literals(self._normalize_sql(rule.sql))
                )
                rule_exprs.append(f"CAST(({rule_sql}) AS BOOLEAN) as {prefix}{i}")

            dataset_name = self.contract.dataset or "source"

            # Coerce string columns that a rule compares to a numeric literal to
            # Float64 for rule evaluation only (see _numeric_compared_cols). Keeps
            # numeric comparisons working under strict Polars while the emitted
            # good/bad frames retain their original dtypes.
            try:
                _schema = lf.collect_schema()
            except Exception:
                _schema = lf.schema
            coerce_cols = self._numeric_compared_cols(row_rules, _schema)

            if coerce_cols:
                lf_rules_src = lf.with_columns([pl.col(c).cast(pl.Float64, strict=False) for c in coerce_cols])
                rules_ctx = self._get_context(lf_rules_src)
                eval_sql = f"SELECT {', '.join(rule_exprs)} FROM {dataset_name}"
                # Masks computed on the coerced frame, concatenated back onto the
                # original (unchanged) columns — row order is preserved by both.
                lf_eval = pl.concat([lf, rules_ctx.execute(eval_sql)], how="horizontal")
            else:
                # Run all rules in one pass
                eval_sql = f"SELECT *, {', '.join(rule_exprs)} FROM {dataset_name}"
                lf_eval = ctx.execute(eval_sql)
            self._add_trace(
                "Row Rules Evaluation",
                input_rows=post_output_count,
                output_rows=post_output_count,
                duration_ms=(time.perf_counter() - step_start) * 1000,
                details={"sql": eval_sql, "rules_count": len(row_rules)},
            )

            error_tracking_exprs = []
            category_tracking_exprs = []
            _schema_aux_cols: List[
                str
            ] = []  # internal scratch — must be dropped before yielding quarantine/good frames
            _schema_aux_cols.extend(native_rule_cols.values())

            if schema_errors:
                # Schema errors apply to every row (or no rows on empty frames).
                # Add them as named columns on lf_eval so Polars broadcasts the
                # scalar literal to the correct frame length before concat_list.
                # Using pl.lit() directly inside concat_list causes ShapeError on
                # empty DataFrames because Polars cannot infer the frame length.
                schema_err_col_names = [f"__schema_err_{i}" for i in range(len(schema_errors))]
                schema_cat_col_name = "__schema_err_cat"
                _schema_aux_cols.extend(schema_err_col_names + [schema_cat_col_name])
                lf_eval = lf_eval.with_columns(
                    [pl.lit(err).alias(schema_err_col_names[i]) for i, err in enumerate(schema_errors)]
                    + [pl.lit("schema").alias(schema_cat_col_name)]
                )
                error_tracking_exprs.extend([pl.col(c) for c in schema_err_col_names])
                category_tracking_exprs.extend([pl.col(schema_cat_col_name) for _ in schema_errors])

            for type_err_col in type_err_cols:
                error_tracking_exprs.append(pl.col(type_err_col))
                category_tracking_exprs.append(
                    pl.when(pl.col(type_err_col).is_not_null()).then(pl.lit("schema")).otherwise(None)
                )

            for i, rule in enumerate(row_rules):
                col_name = f"{prefix}{i}"
                error_msg = f"Rule failed: {plain_text(rule.name)} ({rule.sql})"
                condition = pl.col(col_name).is_null() | pl.col(col_name).not_()

                error_tracking_exprs.append(pl.when(condition).then(pl.lit(error_msg)).otherwise(None))
                category_tracking_exprs.append(pl.when(condition).then(pl.lit(runtime_category(rule))).otherwise(None))

            lf_with_errors = lf_eval.with_columns(
                [
                    pl.concat_list(error_tracking_exprs).list.drop_nulls().alias(self.ERROR_COLUMN),
                    pl.concat_list(category_tracking_exprs).list.drop_nulls().alias(self.CATEGORY_COLUMN),
                ]
            )
        else:
            schema_error_exprs = []
            schema_category_exprs = []
            if schema_errors:
                schema_error_exprs.extend([pl.lit(err) for err in schema_errors])
                schema_category_exprs.extend([pl.lit("schema") for _ in schema_errors])

            for type_err_col in type_err_cols:
                schema_error_exprs.append(pl.col(type_err_col))
                schema_category_exprs.append(
                    pl.when(pl.col(type_err_col).is_not_null()).then(pl.lit("schema")).otherwise(None)
                )

            lf_with_errors = lf.with_columns(
                [
                    pl.concat_list(schema_error_exprs).list.drop_nulls().alias(self.ERROR_COLUMN)
                    if schema_error_exprs
                    else pl.lit([]).cast(pl.List(pl.Utf8)).alias(self.ERROR_COLUMN),
                    pl.concat_list(schema_category_exprs).list.drop_nulls().alias(self.CATEGORY_COLUMN)
                    if schema_category_exprs
                    else pl.lit([]).cast(pl.List(pl.Utf8)).alias(self.CATEGORY_COLUMN),
                ]
            )

        internal_cols = [f"{prefix}{i}" for i in range(len(row_rules))] + list(type_err_cols)
        return lf_with_errors, internal_cols, locals().get("_schema_aux_cols", []) or []

    def _run_dataset_rules(self, lf: pl.LazyFrame, ctx: SQLContext):
        """
        Execute dataset-level quality rules.

        Args:
            lf: LazyFrame of good records.
            ctx: SQLContext for query execution.
        """
        rules = self.get_dataset_rules()
        if not rules:
            return

        tbl_name = self.contract.dataset or "source"
        ctx.register(tbl_name, lf)
        if tbl_name != "source":
            ctx.register("source", lf)

        # Columns the SCD2 materializer has not created yet. This method runs during
        # VALIDATION; the materializer injects the surrogate key, effective_from/to,
        # is_current and version_number AFTERWARDS.
        #
        # A rule over one of them is not merely unhelpful here, it is guaranteed to fail
        # and to fail with a number that looks meaningful. `unique: driver_sk` compiles to
        # `COUNT(*) - COUNT(DISTINCT driver_sk)`; against an all-NULL column COUNT(DISTINCT)
        # is 0, so the rule returns the ROW COUNT and reports it as that many duplicates.
        # Observed in the RideFlow estate as `driver_sk_unique | 249 (expected < 1.0)` on a
        # run where all 249 rows were valid, and `2042 (expected < 1.0)` on a larger one —
        # the "duplicate count" always equals the row count, which is the tell.
        #
        # The cost is not just a bad number: `failed_rules > 0` pins the product to
        # Degraded/Failing forever, and a gate that can never pass teaches people to
        # ignore gates.
        #
        # `_scd2_injected_columns` already exists for exactly this and its docstring says so
        # ("checks that run BEFORE materialization ... must treat them as derived — not
        # missing"). The schema-drift check consults it; this path never did.
        deferred_cols = self._scd2_injected_columns()

        for rule in rules:
            target = self._rule_targets_deferred_column(rule, deferred_cols)
            if target:
                # DEFERRED, not passed and not failed. Recording it as passed would assert
                # a uniqueness this run never checked.
                logger.info(
                    f"Quality Check: {rule.name} | DEFERRED — '{target}' is injected by the "
                    "SCD2 materializer after validation, so it cannot be evaluated here"
                )
                self.dataset_rule_results.append(
                    {
                        "name": rule.name,
                        "value": f"not evaluated — '{target}' is materialized after validation",
                        "passed": None,
                        "deferred": True,
                        "description": rule.description,
                    }
                )
                continue
            try:
                sql = rule.sql.replace("{dataset}", tbl_name)
                res = ctx.execute(sql).collect()
                val = res.row(0)[0]

                passed, expected = dataset_rule_verdict(
                    rule, val, lambda: null_means_no_rows(sql, lambda q: ctx.execute(q).collect().row(0)[0])
                )

                status = "PASS" if passed else "FAIL"
                logger.info(f"Quality Check: {rule.name} | Result: {val} {expected} | Status: {status}")
                self.dataset_rule_results.append(
                    {
                        "name": rule.name,
                        "value": f"{val} {expected}".strip(),
                        "passed": passed,
                        "description": rule.description,
                    }
                )
            except Exception as e:
                # Recorded as a FAILED result, not only logged (a rule that could not run read as passed).
                first_line = str(e).splitlines()[0] if str(e) else type(e).__name__
                logger.error(f"Error executing dataset rule '{rule.name}': {first_line}")
                self.dataset_rule_results.append(
                    {
                        "name": rule.name,
                        "value": f"error: {first_line}",
                        "passed": False,
                        "description": rule.description,
                    }
                )

    def _apply_pre_transformations(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """
        Apply filters, renames, and deduplication before schema/rules.

        Args:
            lf: Input LazyFrame.

        Returns:
            Transformed LazyFrame.
        """
        current_lf = lf
        existing = set(current_lf.collect_schema().names())
        self.dedup_blank_keys = None
        self.dedup_superseded = []
        for trans in self.contract.transformations:
            trans_phase = (trans.phase or "post").lower()
            if trans.sql and (trans.phase or "post").lower() == "pre":
                logger.debug(f"Pre-Transform [SQL]: {trans.sql}")
                try:
                    current_lf = self._apply_sql_transformation(current_lf, trans.sql)
                    existing = set(current_lf.collect_schema().names())
                except Exception as e:
                    raise TransformationFailed(f"Pre-Transform [SQL] failed: {e}") from e
                continue

            if trans.json_extract and trans_phase == "pre":
                cfg = trans.json_extract
                if cfg.source not in existing:
                    logger.warning(f"Pre-Transform [JsonExtract]: source column '{cfg.source}' not found, skipping.")
                    continue
                logger.debug(f"Pre-Transform [JsonExtract]: {cfg.source}[{cfg.path}] -> {cfg.field}")
                extracted = self._json_extract_expr(cfg)
                current_lf = current_lf.with_columns(extracted.alias(cfg.field))
                existing = set(current_lf.collect_schema().names())
                continue

            if trans.derive and trans_phase == "pre":
                logger.debug(f"Pre-Transform [Derive]: {trans.derive.field}")
                field_name = trans.derive.field
                _pre_derive_lf = current_lf
                _resolved = False

                # ── 1st attempt: Native Polars expressions (zero SQL, zero DuckDB) ──
                native_result = self._try_native_polars_derive(trans.derive.sql, field_name, current_lf)
                if native_result is not None:
                    current_lf = native_result
                    existing = set(current_lf.collect_schema().names())
                    _resolved = True

                # ── 2nd attempt: Polars SQL via fresh SQLContext ─────────────────────
                if not _resolved:
                    derive_sql = self._normalize_sql(self._transpile_derive_sql(trans.derive))
                    # Materialize to break Polars SQLContext graph cycles
                    try:
                        current_lf = current_lf.collect().lazy()
                    except Exception as e_mat:
                        logger.debug(f"Pre-Transform [Derive] failed to pre-materialize: {e_mat}")

                    try:
                        _ctx = SQLContext()
                        _ctx.register("source", current_lf)
                        if self.contract.dataset:
                            _ctx.register(self.contract.dataset, current_lf)
                        tbl = "source"
                        # Evaluate the expression ALONE and attach it natively, as the post
                        # phase does. Polars SQL's `SELECT * EXCLUDE (x), <expr> AS x` silently
                        # DROPS x, so a pre derive onto a column the frame already had (a gold
                        # `system` column a source also carries) lost the column and every row
                        # then failed its required check (2026-10-13).
                        _derived = _ctx.execute(f"SELECT ({derive_sql}) AS __lakelogic_derived FROM {tbl}")
                        current_lf = (
                            pl.concat([current_lf, _derived], how="horizontal")
                            .with_columns(pl.col("__lakelogic_derived").alias(field_name))
                            .drop("__lakelogic_derived")
                        )
                        existing = set(current_lf.collect_schema().names())
                        _resolved = True
                    except Exception as e:
                        current_lf = _pre_derive_lf  # Polars 2 finds a bad query only when its schema is read
                        logger.warning(
                            f"Pre-Transform [Derive] '{field_name}' Polars SQL failed ({e}); trying DuckDB fallback."
                        )

                # ── 3rd attempt: DuckDB fallback ────────────────────────────────────
                if not _resolved:
                    try:
                        if field_name in existing:
                            _dq = f"SELECT * EXCLUDE ({field_name}), ({derive_sql}) AS {field_name} FROM source"
                        else:
                            _dq = f"SELECT *, ({derive_sql}) AS {field_name} FROM source"
                        current_lf = self._apply_sql_transformation(current_lf, _dq)
                        existing = set(current_lf.collect_schema().names())
                        _resolved = True
                    except Exception as e2:
                        logger.error(
                            f"Pre-Transform [Derive] '{field_name}' FAILED all engines. "
                            f"SQL: {derive_sql} | Polars error + DuckDB error: {e2}"
                        )
                        raise RuntimeError(
                            f"Pre-Transform [Derive] '{field_name}' failed in both Polars SQL and DuckDB. "
                            f"SQL: {derive_sql} | DuckDB said: {str(e2).splitlines()[0][:300]}"
                        ) from e2
                continue

            if trans.pivot and trans_phase == "pre":
                pivot_plan: Dict[str, Any] = {}
                pivot_sql = self._build_pivot_sql(
                    trans.pivot, source_table=self.contract.dataset or "source", plan=pivot_plan
                )
                native = self._pivot_first_last(current_lf, pivot_plan) if pivot_sql else None
                if native is not None:
                    current_lf = native
                    continue
                if not pivot_sql:
                    continue
                logger.debug(f"Pre-Transform [Pivot]: {pivot_sql}")
                try:
                    current_lf = self._apply_sql_transformation(current_lf, pivot_sql)
                    existing = set(current_lf.collect_schema().names())
                except Exception as e:
                    raise TransformationFailed(f"Pre-Transform [Pivot] failed: {e}") from e
                continue

            if getattr(trans, "rollup", None) and trans_phase == "pre":
                try:
                    current_lf = self._rolled_up(current_lf, trans.rollup, self.contract.dataset or "source")
                except Exception as e:
                    raise TransformationFailed(f"Pre-Transform [Rollup] failed: {e}") from e
                existing = set(current_lf.collect_schema().names())
                continue

            if trans.unpivot and trans_phase == "pre":
                unpivot_sql = self._build_unpivot_sql(trans.unpivot, source_table=self.contract.dataset or "source")
                if not unpivot_sql:
                    continue
                logger.debug(f"Pre-Transform [Unpivot]: {unpivot_sql}")
                try:
                    current_lf = self._apply_sql_transformation(current_lf, unpivot_sql)
                    existing = set(current_lf.collect_schema().names())
                except Exception as e:
                    raise TransformationFailed(f"Pre-Transform [Unpivot] failed: {e}") from e
                continue

            if trans.rename:
                rename_pairs = trans.rename.iter_pairs()
                if not rename_pairs:
                    continue
                for from_col, to_col in rename_pairs:
                    if from_col not in existing:
                        logger.warning(f"Pre-Transform [Rename] skipped; column not found: {from_col}")
                        continue
                    logger.debug(f"Pre-Transform [Rename]: {from_col} -> {to_col}")
                    current_lf = current_lf.rename({from_col: to_col})
                    existing.remove(from_col)
                    existing.add(to_col)
            elif trans.select:
                logger.debug(f"Pre-Transform [Select]: {trans.select.columns}")
                current_lf = current_lf.select(trans.select.columns)
                existing = set(current_lf.collect_schema().names())
            elif trans.drop:
                logger.debug(f"Pre-Transform [Drop]: {trans.drop.columns}")
                current_lf = current_lf.drop(trans.drop.columns)
                existing = set(current_lf.collect_schema().names())
            elif trans.cast:
                logger.debug(f"Pre-Transform [Cast]: {list(trans.cast.columns.keys())}")
                exprs = []
                for col, dtype_name in trans.cast.columns.items():
                    if col not in existing:
                        continue
                    dtype = self._to_polars_dtype(dtype_name) or pl.Utf8
                    # The same string parsing as schema enforcement (Spark's cast semantics): a
                    # direct cast raised on String->Boolean ("Utf8View to Boolean not supported",
                    # LakeConform silver_alpha_exam) and nulled 'yyyy-MM-dd HH:mm:ss' timestamps
                    # in silence (silver_alpha_claim).
                    src = current_lf.collect_schema().get(col)
                    if src in (pl.Utf8, pl.String) and dtype == pl.Boolean:
                        exprs.append(self._spark_string_to_boolean(pl.col(col)).alias(col))
                    elif src in (pl.Utf8, pl.String) and (
                        isinstance(dtype, pl.Datetime) or dtype in (pl.Datetime, pl.Date)
                    ):
                        exprs.append(self._spark_string_to_datetime(pl.col(col), dtype).alias(col))
                    elif isinstance(dtype, pl.Decimal):
                        exprs.append(as_decimal(pl.col(col), src, dtype, empty_if_too_big=False).alias(col))
                    else:
                        exprs.append(pl.col(col).cast(dtype, strict=False).alias(col))
                if exprs:
                    current_lf = current_lf.with_columns(exprs)
                    existing = set(current_lf.collect_schema().names())
            elif trans.trim:
                logger.debug(f"Pre-Transform [Trim]: {trans.trim.fields}")
                exprs = []
                for col in trans.trim.fields:
                    if col not in existing:
                        continue
                    if trans.trim.side == "left":
                        exprs.append(pl.col(col).str.strip_chars_start().alias(col))
                    elif trans.trim.side == "right":
                        exprs.append(pl.col(col).str.strip_chars_end().alias(col))
                    else:
                        exprs.append(pl.col(col).str.strip_chars().alias(col))
                if exprs:
                    current_lf = current_lf.with_columns(exprs)
            elif trans.lower:
                logger.debug(f"Pre-Transform [Lower]: {trans.lower.fields}")
                exprs = [pl.col(col).str.to_lowercase().alias(col) for col in trans.lower.fields if col in existing]
                if exprs:
                    current_lf = current_lf.with_columns(exprs)
            elif trans.upper:
                logger.debug(f"Pre-Transform [Upper]: {trans.upper.fields}")
                exprs = [pl.col(col).str.to_uppercase().alias(col) for col in trans.upper.fields if col in existing]
                if exprs:
                    current_lf = current_lf.with_columns(exprs)
            elif trans.coalesce:
                sources = trans.coalesce.sources or []
                if not sources:
                    sources = [trans.coalesce.field]
                exprs = [pl.col(col) for col in sources if col in existing]
                if trans.coalesce.default is not None:
                    exprs.append(pl.lit(trans.coalesce.default))
                if exprs:
                    output = trans.coalesce.output or trans.coalesce.field
                    logger.debug(f"Pre-Transform [Coalesce]: {output}")
                    current_lf = current_lf.with_columns(pl.coalesce(exprs).alias(output))
                    existing = set(current_lf.collect_schema().names())
            elif trans.split:
                output = trans.split.output or trans.split.field
                if trans.split.field in existing:
                    logger.debug(f"Pre-Transform [Split]: {trans.split.field} -> {output}")
                    current_lf = current_lf.with_columns(
                        pl.col(trans.split.field).str.split(trans.split.delimiter).alias(output)
                    )
                    existing = set(current_lf.collect_schema().names())
            elif trans.explode:
                output = trans.explode.output or trans.explode.field
                if trans.explode.field in existing:
                    logger.debug(f"Pre-Transform [Explode]: {trans.explode.field} -> {output}")
                    src = pl.col(trans.explode.field)
                    if current_lf.collect_schema()[trans.explode.field] == pl.Utf8:
                        # A JSON-text array (nested JSON/XML after flatten_nested): one row per
                        # element, each element as text — objects stay JSON for json_extract.
                        src = src.map_elements(_json_array_items, return_dtype=pl.List(pl.Utf8))
                    if output != trans.explode.field or not isinstance(src, type(pl.col("x"))):
                        current_lf = current_lf.with_columns(src.alias(output))
                    current_lf = current_lf.explode(output, **KEEP_EMPTY)
                    existing = set(current_lf.collect_schema().names())
            elif trans.map_values:
                field = trans.map_values.field
                if field in existing:
                    logger.debug(f"Pre-Transform [Map Values]: {field}")
                    expr = None
                    for key, value in trans.map_values.mapping.items():
                        cond = pl.col(field) == pl.lit(key)
                        expr = (
                            pl.when(cond).then(pl.lit(value)) if expr is None else expr.when(cond).then(pl.lit(value))
                        )
                    if expr is not None:
                        default_val = trans.map_values.default
                        expr = expr.otherwise(pl.lit(default_val) if default_val is not None else pl.col(field))
                        output = trans.map_values.output or field
                        current_lf = current_lf.with_columns(expr.alias(output))
                        existing = set(current_lf.collect_schema().names())
            else:
                filter_cfg = getattr(trans, "filter", None)
                dedupe_cfg = self._resolve_deduplicate(trans)
                if filter_cfg:
                    logger.debug(f"Pre-Transform [Filter]: {filter_cfg.sql}")
                    try:
                        ctx = SQLContext()
                        ctx.register("source", current_lf)
                        _where = unescape_spark_literals(filter_cfg.sql)
                        current_lf = ctx.execute(f"SELECT * FROM source WHERE {_where}")
                    except Exception as e:
                        raise TransformationFailed(f"Pre-Transform [Filter] failed: {e}") from e
                elif dedupe_cfg:
                    logger.debug(f"Pre-Transform [Deduplicate]: {dedupe_cfg.on}")
                    # Nested dtypes are not orderable in Polars, so they can't take
                    # part in the tie-break; the scalar columns still make it stable.
                    _schema = current_lf.collect_schema()
                    _sortable = [n for n, dt in _schema.items() if not isinstance(dt, (pl.List, pl.Struct, pl.Object))]
                    _sort_by, _order = self._dedup_order(dedupe_cfg, _sortable)
                    if _sort_by:
                        try:
                            current_lf = current_lf.sort(_sort_by, descending=(_order == "desc"), maintain_order=True)
                        except Exception as _sort_err:
                            # Nested/unorderable columns (list, struct) can't be sorted;
                            # keep the dedup rather than failing the run.
                            logger.warning(f"Pre-Transform [Deduplicate] tie-break sort skipped: {_sort_err}")
                    # A blank key (any key column null) is never a duplicate of another
                    # blank key: keep those rows out of the grouping and pass them through.
                    # `blank_keys` decides their fate as a row rule (base._blank_dedup_key_rules).
                    _blank = pl.any_horizontal([pl.col(k).is_null() for k in dedupe_cfg.on])
                    try:
                        _n_blank = int(current_lf.filter(_blank).select(pl.len()).collect().item())
                    except Exception:
                        _n_blank = None
                    self._record_blank_dedup_keys(_n_blank, dedupe_cfg)
                    if self._keeps_superseded(dedupe_cfg):
                        from datetime import datetime, timezone

                        # The frame is sorted, so position within the key is the rank.
                        _on = list(dedupe_cfg.on)
                        _by = [
                            pl.concat_str(
                                [pl.lit(f"{c}="), pl.col(c).first().over(_on).cast(pl.Utf8).fill_null("null")]
                            )
                            for c in (dedupe_cfg.sort_by or [])
                        ]
                        _ranked = current_lf.filter(~_blank).with_columns(
                            (pl.int_range(pl.len()).over(_on) + 1).alias(self.SUPERSEDED_RANK_COLUMN),
                            (pl.concat_str(_by, separator="; ") if _by else pl.lit(None, dtype=pl.Utf8)).alias(
                                self.SUPERSEDED_BY_COLUMN
                            ),
                        )
                        self._record_superseded(
                            _ranked.filter(pl.col(self.SUPERSEDED_RANK_COLUMN) > 1)
                            .with_columns(pl.lit(datetime.now(timezone.utc)).alias(self.SUPERSEDED_AT_COLUMN))
                            .collect()
                        )
                    current_lf = pl.concat(
                        [
                            current_lf.filter(~_blank).unique(subset=dedupe_cfg.on, maintain_order=True),
                            current_lf.filter(_blank),
                        ],
                        how="vertical",
                    )
        return current_lf

    def _rolled_up(self, lf: pl.LazyFrame, cfg: Any, table: str) -> pl.LazyFrame:
        """One ``rollup`` step, in either phase. ``phase: pre`` used to be skipped without a word."""
        # Blank out the upstream lineage columns when the source does not carry them, so the
        # generated SQL does not name columns that are not there.
        columns = set(lf.collect_schema().names())
        run_id = getattr(cfg, "upstream_run_id_column", None)
        if run_id and columns and run_id not in columns:
            logger.debug(f"rollup: source has no '{run_id}' column, so upstream run ids are not collected.")
            cfg = cfg.model_copy(update={"upstream_run_id_column": None, "upstream_run_ids_column": None})
        sql = self._build_rollup_sql(cfg, source_table=table)
        logger.debug(f"Transform [Rollup]: {sql}")
        return self._apply_sql_transformation(lf, sql)

    def _apply_post_transformations(self, lf: pl.LazyFrame, ctx: SQLContext) -> pl.LazyFrame:
        """
        Apply derive, lookup, and any remaining transforms.

        Args:
            lf: Input LazyFrame.
            ctx: SQLContext for SQL execution.

        Returns:
            Transformed LazyFrame.
        """
        current_lf = lf
        tbl_name = self.contract.dataset or "source"

        # Track known columns explicitly — LazyFrame.columns is unreliable
        # on ctx.execute() results in some Polars versions.
        existing_cols = set(current_lf.collect_schema().names())

        # Keep references to all intermediate SQLContexts to prevent GC from
        # invalidating lazy plan nodes produced by ctx.execute()
        _ctx_refs = []

        for trans in self.contract.transformations:
            trans_phase = (trans.phase or "post").lower()
            # Re-register both aliases so queries can use either table name
            ctx.register(tbl_name, current_lf)
            if tbl_name != "source":
                ctx.register("source", current_lf)

            if trans.sql and trans_phase != "pre":
                logger.debug(f"Post-Transform [SQL]: {trans.sql}")
                sql = trans.sql.replace("{dataset}", tbl_name).replace("{source}", tbl_name)
                sql = self._normalize_sql(sql)
                # Materialize once before final SQL to collapse nested lazy plans
                # from derive steps — prevents SQLContext GC invalidation
                current_lf = current_lf.collect().lazy()
                current_lf = self._apply_sql_transformation(current_lf, sql)
                continue
            if trans.rollup and trans_phase != "pre":
                current_lf = self._rolled_up(current_lf, trans.rollup, tbl_name)
                continue

            if trans.pivot and trans_phase != "pre":
                pivot_plan = {}
                pivot_sql = self._build_pivot_sql(trans.pivot, source_table=tbl_name, plan=pivot_plan)
                if not pivot_sql:
                    continue
                native = self._pivot_first_last(current_lf, pivot_plan)
                if native is not None:
                    current_lf = native
                    continue
                logger.debug(f"Post-Transform [Pivot]: {pivot_sql}")
                current_lf = self._apply_sql_transformation(current_lf, pivot_sql)
                continue

            if trans.unpivot and trans_phase != "pre":
                unpivot_sql = self._build_unpivot_sql(trans.unpivot, source_table=tbl_name)
                if not unpivot_sql:
                    continue
                logger.debug(f"Post-Transform [Unpivot]: {unpivot_sql}")
                current_lf = self._apply_sql_transformation(current_lf, unpivot_sql)
                continue

            if trans.derive and trans_phase != "pre":
                logger.debug(f"Post-Transform [Derive]: {trans.derive.field}")
                field_name = trans.derive.field
                _pre_derive_lf = current_lf
                _resolved = False

                # Always compute the normalized SQL upfront so all fallback attempts have access
                derive_sql = self._normalize_sql(self._transpile_derive_sql(trans.derive))
                if field_name in existing_cols:
                    _step_query = f"SELECT * EXCLUDE ({field_name}), ({derive_sql}) AS {field_name} FROM _step"
                else:
                    _step_query = f"SELECT *, ({derive_sql}) AS {field_name} FROM _step"

                # ── 1st attempt: Native Polars expressions (zero SQL, zero DuckDB) ──
                native_result = self._try_native_polars_derive(trans.derive.sql, field_name, current_lf)
                if native_result is not None:
                    current_lf = native_result
                    existing_cols = set(current_lf.collect_schema().names())
                    _resolved = True
                    # print(f"  ✓ {field_name} resolved via Attempt 1 (Native Polars)")

                # ── 2nd attempt: Polars SQL via fresh SQLContext ─────────────────────
                if not _resolved:
                    try:
                        _fresh = SQLContext()
                        # Register as LazyFrame — SQLContext holds a strong ref, no GC issue
                        _fresh.register("_step", current_lf)
                        _fresh.register("source", current_lf)
                        if tbl_name not in ("_step", "source"):
                            _fresh.register(tbl_name, current_lf)
                        self._register_links(_fresh)
                        # Evaluate the expression ALONE and attach it natively. Polars SQL's
                        # `SELECT * EXCLUDE (x), <expr> AS x` silently DROPS x, so a derive that
                        # rewrites a column (amount = ABS(amount)) lost the column (2026-10-07).
                        # A projection with no filter keeps row order, so horizontal concat is exact.
                        _derived = _fresh.execute(f"SELECT ({derive_sql}) AS __lakelogic_derived FROM _step")
                        current_lf = (
                            pl.concat([current_lf, _derived], how="horizontal")
                            .with_columns(pl.col("__lakelogic_derived").alias(field_name))
                            .drop("__lakelogic_derived")
                        )
                        _ctx_refs.append(_fresh)  # prevent GC
                        # Validate schema is readable (forces plan check without full eval)
                        existing_cols = set(current_lf.collect_schema().names())
                        _resolved = True
                        # print(f"  ✓ {field_name} resolved via Attempt 2 (Polars SQL)")
                    except Exception as e:
                        current_lf = _pre_derive_lf
                        logger.warning(
                            f"Post-Transform [Derive] '{field_name}' Polars SQL failed: {e}. SQL: {_step_query}"
                        )

                # ── 3rd attempt: DuckDB — requires materialization ───────────────────
                if not _resolved:
                    try:
                        import duckdb

                        _dq = _step_query  # already uses _step alias
                        _snap_df = current_lf.collect()
                        con = duckdb.connect(database=":memory:")
                        con.register("_step", _snap_df)
                        con.register("source", _snap_df)
                        _snap_result = con.sql(for_duckdb(_dq)).pl()
                        current_lf = _snap_result.lazy()
                        existing_cols = set(current_lf.collect_schema().names())
                        _resolved = True
                        # print(f"  ✓ {field_name} resolved via Attempt 3 (DuckDB)")
                    except Exception as e2:
                        current_lf = _pre_derive_lf
                        logger.warning(
                            f"Post-Transform [Derive] '{field_name}' DuckDB failed: {e2}. SQL: {_step_query}"
                        )

                # ── 4th attempt: regex-based Polars expr fallback ────────────────────
                if not _resolved:
                    import re as _re2
                    import warnings

                    _expr_sql = derive_sql.strip()
                    _cm = _re2.match(
                        r"CAST\s*\(\s*([a-zA-Z_]\w*)\s+AS\s+([A-Z]+)\s*\)$",
                        _expr_sql,
                        _re2.IGNORECASE,
                    )
                    if _cm:
                        _dt = self._to_polars_dtype(_cm.group(2).lower())
                        if _dt is not None and _cm.group(1) in existing_cols:
                            try:
                                current_lf = current_lf.with_columns(
                                    self._cast_as(
                                        pl.col(_cm.group(1)), current_lf.collect_schema().get(_cm.group(1)), _dt
                                    ).alias(field_name)
                                )
                                existing_cols = set(current_lf.collect_schema().names())
                                _resolved = True
                            except Exception as e3:
                                logger.debug(f"Polars cast fallback: {e3}")
                    if not _resolved:
                        _em = _re2.match(
                            r"EXTRACT\s*\(\s*(YEAR|MONTH|DAY)\s+FROM\s+CAST\s*\(\s*([a-zA-Z_]\w*)\s+AS\s+\w+\s*\)\s*\)$",
                            _expr_sql,
                            _re2.IGNORECASE,
                        )
                        if _em and _em.group(2) in existing_cols:
                            try:
                                _de = self._cast_as(
                                    pl.col(_em.group(2)), current_lf.collect_schema().get(_em.group(2)), pl.Date
                                )
                                _pe = {
                                    "YEAR": _de.dt.year(),
                                    "MONTH": _de.dt.month(),
                                    "DAY": _de.dt.day(),
                                }[_em.group(1).upper()]
                                current_lf = current_lf.with_columns(_pe.alias(field_name))
                                existing_cols = set(current_lf.collect_schema().names())
                                _resolved = True
                            except Exception as e4:
                                logger.debug(f"Polars extract fallback: {e4}")
                    if not _resolved:
                        import warnings

                        warnings.warn(
                            f"[LakeLogic] Post-Transform Derive '{field_name}' FAILED all engines. SQL: {derive_sql}",
                            stacklevel=2,
                        )
                        logger.error(f"Post-Transform [Derive] '{field_name}' all engines failed. Injecting NULL.")
                        print(f"  ✗ {field_name} FAILED ALL ENGINES — injecting NULL")
                        current_lf = current_lf.with_columns(pl.lit(None).alias(field_name))
                        existing_cols = set(current_lf.collect_schema().names())
                continue
            elif trans.bucket:
                logger.debug(f"Post-Transform [Bucket]: {trans.bucket.field}")
                field_name = trans.bucket.field
                sql = self._build_bucket_sql(trans.bucket, source_table=tbl_name)
                if sql:
                    # _build_bucket_sql returns "SELECT *, (CASE...) AS field FROM source".
                    # If the field already exists (schema pre-added it as a declared model
                    # field), drop it and re-register — polars SQL '* EXCLUDE (f), (..) AS f'
                    # silently drops f, so the plain 'SELECT *, (..) AS f' must re-add it.
                    if field_name in existing_cols:
                        current_lf = current_lf.drop(field_name)
                        ctx.register(tbl_name, current_lf)
                    current_lf = ctx.execute(sql)
                    existing_cols = set(current_lf.collect_schema().names())
            elif (
                trans.date_diff
                and getattr(trans.date_diff, "from_col", None)
                and getattr(trans.date_diff, "to_col", None)
            ):
                dd = trans.date_diff
                logger.debug(f"Post-Transform [DateDiff]: {dd.field}")
                # Native Polars expression (date granularity, matching the DuckDB
                # DATE cast). `with_columns` cleanly overwrites a schema-pre-added
                # null when the output is a declared model field — the SQL
                # `* EXCLUDE (...)` path silently dropped it.
                unit = (getattr(dd, "unit", None) or "days").lower().rstrip("s")

                def _dparse(col: str):
                    c = pl.col(col).cast(pl.Utf8).str.slice(0, 10)
                    # Tolerant of ISO (YYYY-MM-DD) and compact (YYYYMMDD, e.g. GA4).
                    return pl.coalesce(
                        c.str.strptime(pl.Date, "%Y-%m-%d", strict=False),
                        c.str.strptime(pl.Date, "%Y%m%d", strict=False),
                    )

                fp = _dparse(dd.from_col)
                tp = _dparse(dd.to_col)
                delta = tp - fp
                unit_expr = {
                    "day": delta.dt.total_days(),
                    "hour": delta.dt.total_hours(),
                    "minute": delta.dt.total_minutes(),
                    "second": delta.dt.total_seconds(),
                }.get(unit, delta.dt.total_days())
                current_lf = current_lf.with_columns(unit_expr.cast(pl.Int64).alias(dd.field))
                existing_cols = set(current_lf.collect_schema().names())
            elif trans.json_extract:
                cfg = trans.json_extract
                logger.debug(f"Post-Transform [JsonExtract]: {cfg.source} -> {cfg.field} via {cfg.path}")
                extracted = self._json_extract_expr(cfg)
                current_lf = current_lf.with_columns(extracted.alias(cfg.field))
            elif trans.date_range_explode:
                cfg = trans.date_range_explode
                logger.debug(f"Post-Transform [DateRangeExplode]: {cfg.start_col} -> {cfg.end_col} => {cfg.output}")
                # Collect to apply row-wise date_range, then re-wrap as LazyFrame
                df = current_lf.collect()
                import datetime as _dt

                def _make_dates(start_val, end_val):
                    try:
                        if isinstance(start_val, str):
                            start_val = _dt.date.fromisoformat(start_val[:10])
                        elif hasattr(start_val, "date"):
                            start_val = start_val.date()
                        if end_val is None:
                            end_val = _dt.date.today()
                        elif isinstance(end_val, str):
                            end_val = _dt.date.fromisoformat(end_val[:10])
                        elif hasattr(end_val, "date"):
                            end_val = end_val.date()
                        # Clamp: don't explode beyond today
                        end_val = min(end_val, _dt.date.today())
                        if start_val > end_val:
                            return [start_val]
                        return pl.date_range(
                            start=start_val,
                            end=end_val,
                            interval=cfg.interval,
                            eager=True,
                        ).to_list()
                    except Exception:
                        return [None]

                end_col = cfg.end_col
                if end_col and end_col in df.columns:
                    date_series = [_make_dates(r[cfg.start_col], r[end_col]) for r in df.iter_rows(named=True)]
                else:
                    date_series = [_make_dates(r[cfg.start_col], None) for r in df.iter_rows(named=True)]

                df = df.with_columns(pl.Series(name=cfg.output, values=date_series)).explode(cfg.output)
                current_lf = df.lazy()
                # Re-register in ctx after structural change
                ctx.register(tbl_name, current_lf)
            elif trans.lookup:
                logger.debug(f"Post-Transform [Lookup]: {trans.lookup.field} from {trans.lookup.reference}")
                # If the output field is a declared model column, schema enforcement
                # pre-added it as null; drop it so `src.*` doesn't collide with the
                # joined `ref.<value> AS <field>` (polars errors on a duplicated column).
                if trans.lookup.field in existing_cols:
                    current_lf = current_lf.drop(trans.lookup.field)
                    ctx.register(tbl_name, current_lf)
                _value = f"ref.{trans.lookup.value}"
                if getattr(trans.lookup, "default_value", None) is not None:
                    _value = f"COALESCE({_value}, {self._format_literal(trans.lookup.default_value)})"
                query = f"""
                SELECT
                    src.*,
                    {_value} AS {trans.lookup.field}
                FROM {tbl_name} src
                LEFT JOIN {trans.lookup.reference} ref ON src.{trans.lookup.on} = ref.{trans.lookup.key}
                """
                current_lf = ctx.execute(query)
                existing_cols = set(current_lf.collect_schema().names())
            elif trans.join:
                logger.debug(f"Post-Transform [Join]: {trans.join.reference}")
                # Drop any joined-in columns that already exist (schema pre-added
                # declared model fields as null) so `src.*` doesn't collide with them.
                jn = trans.join
                _prefix = getattr(jn, "prefix", None)
                aliases = [(f"{_prefix}{f}" if _prefix else f) for f in (getattr(jn, "fields", None) or [])]
                collide = [a for a in aliases if a in existing_cols]
                if collide:
                    current_lf = current_lf.drop(collide)
                    ctx.register(tbl_name, current_lf)
                join_sql = self._build_join_sql(jn, tbl_name=tbl_name)
                current_lf = ctx.execute(join_sql)
                existing_cols = set(current_lf.collect_schema().names())
            else:
                filter_cfg = getattr(trans, "filter", None)
                if filter_cfg and trans_phase != "pre":
                    logger.debug(f"Post-Transform [Filter]: {filter_cfg.sql}")
                    query = f"SELECT * FROM {tbl_name} WHERE {filter_cfg.sql}"
                    current_lf = ctx.execute(query)

        return current_lf

    def _format_sql_literal(self, value: Any) -> str:
        """
        Format a literal for SQL.

        Args:
            value: Python value.

        Returns:
            SQL literal.
        """
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float)):
            return str(value)
        return "'" + str(value).replace("'", "''") + "'"

    def _build_join_sql(self, join_cfg, tbl_name: str = "source") -> str:
        """
        Build a SQL join query for enrichment.

        Args:
            join_cfg: Join configuration.
            tbl_name: Source table name.

        Returns:
            SQL query string.
        """
        join_type = (join_cfg.type or "left").upper()
        if join_type == "FULL":
            join_type = "FULL OUTER"

        select_fields = ["src.*"]
        for field in join_cfg.fields:
            alias = f"{join_cfg.prefix}{field}" if join_cfg.prefix else field
            default = join_cfg.defaults.get(field) if join_cfg.defaults else None
            if default is not None:
                expr = f"COALESCE(ref.{field}, {self._format_sql_literal(default)}) AS {alias}"
            else:
                expr = f"ref.{field} AS {alias}"
            select_fields.append(expr)

        return f"""
        SELECT {", ".join(select_fields)}
        FROM {tbl_name} src
        {join_type} JOIN {join_cfg.reference} ref ON src.{join_cfg.on} = ref.{join_cfg.key}
        """
