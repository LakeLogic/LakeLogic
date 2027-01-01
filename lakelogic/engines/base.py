import re
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Tuple

import sqlglot
from loguru import logger

from lakelogic.core.models import (
    DataContract,
    DatasetRuleNullRatio,
    DatasetRuleRowCountBetween,
    DatasetRuleUnique,
    QualityRule,
    RowRuleAcceptedValues,
    RowRuleLifecycleWindow,
    RowRuleNotNull,
    RowRuleRange,
    RowRuleReferentialIntegrity,
    RowRuleRegexMatch,
)

# ── Dialect map: engine_name -> sqlglot dialect ──────────────────────────────
ENGINE_DIALECT_MAP: Dict[str, str] = {
    "duckdb": "duckdb",
    "spark": "spark",
    "polars": "duckdb",  # Polars SQL is DuckDB-compatible
    "pandas": "duckdb",
    "bigquery": "bigquery",
    "snowflake": "snowflake",
    "postgres": "postgres",
    "postgresql": "postgres",
    "mysql": "mysql",
    "redshift": "redshift",
    "clickhouse": "clickhouse",
    "sqlserver": "tsql",
    "mssql": "tsql",
    "oracle": "oracle",
    "trino": "trino",
    "presto": "presto",
    "databricks": "databricks",
}

# Engines whose link loader honours Link.filter / Link.query (load-time row
# subsetting). Engines NOT listed here must call ``assert_link_subset_supported``
# so a `filter:`/`query:` never SILENTLY loads the full linked table.
_LINK_SUBSET_ENGINES = frozenset({"polars", "pandas", "duckdb", "spark"})


def assert_link_subset_supported(links: Any, engine_name: str) -> None:
    """Fail loudly if any link declares ``filter``/``query`` on an engine whose
    loader does not yet apply load-time subsetting — silently loading the full
    table would violate the contract's stated intent."""
    if engine_name in _LINK_SUBSET_ENGINES:
        return
    for link in links or []:
        if getattr(link, "filter", None) or getattr(link, "query", None):
            raise NotImplementedError(
                f"Link '{getattr(link, 'name', '?')}' declares filter/query, but the "
                f"'{engine_name}' engine does not yet apply load-time link subsetting. "
                "Use an engine that supports it (polars, duckdb, spark) or remove "
                "filter/query from the link."
            )


def parse_struct_members(type_name: Any) -> Optional[List[str]]:
    """Member names declared by a ``struct<a:int,b:string>`` type, else None.

    Drift detection compares TOP-LEVEL column names, so a struct that lost half its
    members still satisfied ``struct<a:int,b:string>`` — the declaration was accepted
    as a label rather than checked as a shape. This parses the declared members so
    the check can reach inside.

    Nested angle brackets are tracked by depth, so ``struct<a:struct<x:int>,b:string>``
    yields ``["a", "b"]`` rather than splitting on the inner comma.
    """
    text = str(type_name or "").strip()
    if not text.lower().startswith("struct<") or not text.endswith(">"):
        return None
    inner = text[len("struct<") : -1]

    members: List[str] = []
    depth = 0
    current = ""
    for ch in inner:
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        if ch == "," and depth == 0:
            members.append(current)
            current = ""
        else:
            current += ch
    if current.strip():
        members.append(current)

    names = []
    for part in members:
        name = part.split(":", 1)[0].strip()
        if name:
            names.append(name)
    return names or None


def struct_drift_errors(contract_fields: Any, actual_members: Any) -> List[str]:
    """Schema errors for declared struct members that are absent from the data.

    ``actual_members`` maps column name -> the member names actually present (or
    None when the column is not a struct at all).

    A struct's shape is uniform across the batch, so this is a schema-level breach,
    not a per-row one — but it is reported through the same schema-error channel so
    the offending rows are quarantined with attribution rather than accepted.
    """
    errors: List[str] = []
    for field in contract_fields or []:
        declared = parse_struct_members(getattr(field, "type", None))
        if not declared:
            continue
        name = getattr(field, "name", None)
        if name not in (actual_members or {}):
            continue
        present = actual_members.get(name)
        if present is None:
            errors.append(f"Field '{name}' is declared struct<...> but the data is not a struct")
            continue
        absent = [m for m in declared if m not in present]
        if absent:
            errors.append(f"Struct '{name}' is missing declared member(s): {', '.join(absent)}")
    return errors


# `col IS NOT NULL`, the column bare or quoted ("", ``, []), optionally wrapped in parentheses.
_NOT_NULL_SQL = re.compile(
    r'^\s*\(?\s*(?:"([^"]+)"|`([^`]+)`|\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*))\s+IS\s+NOT\s+NULL\s*\)?\s*$',
    re.IGNORECASE,
)


def _not_null_columns(rules: List[Any]) -> set:
    """Lower-cased columns that one of ``rules`` checks with exactly ``<col> IS NOT NULL``."""
    cols = set()
    for rule in rules:
        m = _NOT_NULL_SQL.match(getattr(rule, "sql", None) or "")
        if m:
            cols.add(next(g for g in m.groups() if g).lower())
    return cols


def unique_rule_columns(spec: Any) -> List[str]:
    """The column(s) a ``unique`` rule covers, in any accepted form — on OLC 0.22+ (typed
    mapping) and on older OLC (free-form dict), so Core never depends on which one is installed."""
    if hasattr(spec, "columns") and callable(spec.columns):
        return spec.columns()
    u = spec.unique
    if isinstance(u, str):
        return [u]
    if isinstance(u, list):
        return [c for c in u if isinstance(c, str)]
    cfg = u if isinstance(u, dict) else {}
    cols = cfg.get("columns") or cfg.get("fields")
    if isinstance(cols, list):
        return [c for c in cols if isinstance(c, str)]
    return [cfg["field"]] if isinstance(cfg.get("field"), str) else []


def unique_rule_label(spec: Any, key: str) -> Optional[str]:
    """``name``/``severity``/``category``/``description`` of a ``unique`` rule: beside it, else inside it."""
    if hasattr(spec, "label") and callable(spec.label):
        return spec.label(key)
    own = getattr(spec, key, None)
    if own is not None:
        return own
    u = spec.unique
    return u.get(key) if isinstance(u, dict) else getattr(u, key, None)


def _checked_unique_columns(sql: Optional[str]) -> Optional[set]:
    """The columns a SQL rule checks for duplicates, lower-cased; None if it is not such a check.

    Recognises ``COUNT(DISTINCT a)`` / ``COUNT(DISTINCT CONCAT_WS(…, a, b))`` (what the
    ``unique`` shorthand expands to, and how people write it) and
    ``GROUP BY a, b HAVING COUNT(*) > 1``.
    """
    if not sql:
        return None
    try:
        tree = sqlglot.parse_one(sql)
    except Exception:  # noqa: BLE001 - an unparseable rule simply isn't recognised
        return None
    for count in tree.find_all(sqlglot.exp.Count):
        inner = count.this
        if isinstance(inner, sqlglot.exp.Distinct):
            cols = {c.name.lower() for c in inner.find_all(sqlglot.exp.Column)}
            if cols:
                return cols
    group = tree.find(sqlglot.exp.Group)
    if group is not None and tree.find(sqlglot.exp.Having) is not None:
        cols = {c.name.lower() for e in group.expressions for c in e.find_all(sqlglot.exp.Column)}
        return cols or None
    return None


def spark_literal(text: Any) -> str:
    """``text`` as a Spark SQL string literal. Spark reads a backslash as an escape, and ``''`` inside
    a literal as nothing at all: ``'O''Brien'`` is ``OBrien``."""
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'") + "'"


def matched_rows_sql(sql: str, dialect: str = "duckdb") -> Optional[str]:
    """``SELECT COUNT(*)`` over the same FROM/WHERE as a single-aggregate dataset rule, or None
    when the rule is not that simple shape. A rule like ``SELECT SUM(amt) FROM source WHERE
    amt < 0`` returns NULL when NO row matches - nothing broke the rule - and that NULL failed
    every clean batch (and every healthy quarantine_scope group; 2026-11-19)."""
    try:
        from sqlglot import exp

        tree = sqlglot.parse_one(sql, read=dialect)
        if not isinstance(tree, exp.Select) or len(tree.expressions) != 1 or not tree.args.get("where"):
            return None
        if any(tree.args.get(k) for k in ("group", "having", "joins", "distinct", "qualify", "limit")):
            return None
        if tree.find(exp.Subquery) or tree.find(exp.Window) or len(list(tree.find_all(exp.Select))) > 1:
            return None
        if not tree.expressions[0].find(exp.AggFunc):
            return None
        counted = tree.copy()
        counted.set("expressions", [exp.Count(this=exp.Star())])
        counted.set("order", None)
        return counted.sql(dialect=dialect)
    except Exception:  # noqa: BLE001
        return None


def null_means_no_rows(sql: str, run, dialect: str = "duckdb") -> bool:
    """True when a dataset rule's NULL result is only "its WHERE matched no rows" (a pass);
    False when rows matched and still gave NULL (unmeasured - a failure)."""
    count_sql = matched_rows_sql(sql, dialect)
    if count_sql is None:
        return False
    try:
        return int(run(count_sql) or 0) == 0
    except Exception:  # noqa: BLE001
        return False


def dataset_rule_verdict(rule: Any, val: Any, when_null: Any = lambda: False) -> Tuple[bool, str]:
    """``(passed, expected)`` for a dataset rule's one value: the ONE reading, on every engine.

    With bounds (``must_be_*``) the value must satisfy all of them. Without bounds the rule's
    SQL must itself answer true or false (``SELECT SUM(paid) = SUM(due) FROM source``). A number
    with no bound has nothing to be judged against, so it FAILS and says what is missing. Until
    2026-12-26 every value without a bound passed, FALSE included.
    ``when_null`` decides a NULL (see ``null_means_no_rows``)."""
    if val is None:
        return bool(when_null()), ""
    between = getattr(rule, "must_be_between", None)
    less = getattr(rule, "must_be_less_than", None)
    greater = getattr(rule, "must_be_greater_than", None)
    if not between and less is None and greater is None:
        if type(val).__name__ in ("bool", "bool_"):
            return bool(val), "(expected true)"
        return False, "(no limit to judge it by: add must_be_less_than, must_be_greater_than or must_be_between)"
    passed, expected = True, []
    if between:
        passed = passed and between[0] <= val <= between[1]
        expected.append(f"{between[0]} to {between[1]}")
    if less is not None:
        passed = passed and val < less
        expected.append(f"< {less}")
    if greater is not None:
        passed = passed and val > greater
        expected.append(f"> {greater}")
    return bool(passed), f"(expected {' and '.join(expected)})"


def _spark_lenient_parsing(sql: str) -> str:
    """Keep Spark's parse semantics after transpiling a derive to DuckDB/Polars SQL.

    Spark's ``to_timestamp(x, fmt)`` / ``to_date(x, fmt)`` return NULL for a value that does
    not match; sqlglot writes ``STRPTIME``, which RAISES — so one off-format row failed the
    whole table (``COALESCE(to_timestamp(cover_start, 'd MMMM yyyy'), CAST(cover_start AS
    TIMESTAMP))`` on RideFlow onboarding, 2026-11-29). Spark's TIMESTAMP is also written as
    ``TIMESTAMPTZ``, which Polars SQL cannot evaluate at all; contracts hold naive timestamps.
    """
    sql = re.sub(r"(?<![A-Za-z_])STRPTIME\s*\(", "TRY_STRPTIME(", sql, flags=re.IGNORECASE)
    return re.sub(r"\bTIMESTAMPTZ\b", "TIMESTAMP", sql, flags=re.IGNORECASE)


def _contract_layer(contract: Any) -> str:
    """The contract's layer: ``metadata.data_layer``, else ``info.data_layer``/``target_layer``."""
    meta = getattr(contract, "metadata", None) or {}
    info = getattr(contract, "info", None)
    layer = (
        (meta.get("data_layer") if isinstance(meta, dict) else None)
        or getattr(info, "data_layer", None)
        or getattr(info, "target_layer", None)
    )
    return str(layer or "").lower()


class TransformationFailed(RuntimeError):
    """A contract transformation errored. The run stops: the output would not be what the contract says.

    Until 2026-10-14 DuckDB logged a warning, skipped the step and wrote the UNtransformed rows
    as if they were the result (a gold aggregation wrote silver's rows, reported as success);
    Polars did the same for four pre-phase steps; Spark failed. One contract, three answers.
    """


class EngineAdapter(ABC):
    """
    Abstract Base Class for all execution engines.
    """

    ERROR_COLUMN = "_lakelogic_errors"
    CATEGORY_COLUMN = "_lakelogic_categories"

    def __init__(self, contract: DataContract, trace: Optional[List[Any]] = None):
        """
        Initialize adapter with a contract.

        Args:
            contract: DataContract instance.
            trace: Optional list of trace steps to pre-populate.
        """
        self.contract = contract
        self.dataset_rule_results: List[Dict[str, Any]] = []
        self.schema_drift: Dict[str, List[str]] = {}
        # Rows whose dedup key was blank in the last run (None = not measured / no dedup).
        self.dedup_blank_keys: Optional[int] = None
        self.engine_name: str = ""
        self.engine_dialect: str = ""  # set by subclass or _resolve_dialect()
        self.trace: List[Any] = []  # Avoid circular import of TraceStep here if needed, or import at runtime

    def _add_trace(
        self,
        step: str,
        input_rows: Optional[int] = None,
        output_rows: Optional[int] = None,
        duration_ms: Optional[float] = None,
        details: Optional[Dict[str, Any]] = None,
        status: str = "ok",
    ):
        import time

        from lakelogic.core.models import TraceStep

        self.trace.append(
            TraceStep(
                step=step,
                timestamp=time.time(),
                input_rows=input_rows,
                output_rows=output_rows,
                duration_ms=duration_ms,
                details=details or {},
                status=status,
            )
        )

    def _get_row_count(self, df: Any) -> Optional[int]:
        """Helper to get row count safely across engines."""
        if df is None:
            return 0
        try:
            # Polars LazyFrame — must collect to count
            try:
                import polars as pl

                if isinstance(df, pl.LazyFrame):
                    return df.select(pl.len()).collect().item()
            except ImportError:
                pass
            if hasattr(df, "height"):
                return int(df.height)
            if hasattr(df, "count"):
                # DuckDB/Spark relation
                try:
                    res = df.count()
                    if hasattr(res, "fetchall"):
                        return res.fetchall()[0][0]
                    if isinstance(res, int):
                        return res
                except Exception as e:
                    logger.debug(f"`count()` failed natively, falling back to len(): {e}")
                    pass
            return int(len(df))
        except Exception:
            return None

    @abstractmethod
    def execute(self, df: Any) -> Tuple[Any, Any]:
        """
        Primary execution method: Validates and Transforms data.

        Args:
            df: Input dataframe.

        Returns:
            Tuple of (good_df, bad_df).
        """
        pass

    def _scd2_injected_columns(self) -> set:
        """
        Names of columns the SCD2 materializer injects (surrogate key, effective
        from/to, current flag, version, change reason). These won't exist on the
        source dataframe at validation time, so checks that run BEFORE
        materialization (auto-`_required` row rules, strict "missing fields"
        schema enforcement) must treat them as derived — not missing.

        Mirrors the suppression in
        lakelogic.core.processor:_handle_drift (the drift warning already
        skips these); this extends the same awareness to the engine.
        """
        mat = getattr(self.contract, "materialization", None)
        strategy = getattr(mat, "strategy", None) if mat else None
        if strategy != "scd2":
            # SCD1 (merge) dimensions: the materializer injects the surrogate key too, so
            # strict "missing fields" rejected every row of a type-1 code dimension.
            scd1_cfg = getattr(mat, "scd1", None) if mat else None
            if scd1_cfg is None:
                return set()
            cfg1 = (
                scd1_cfg
                if isinstance(scd1_cfg, dict)
                else (scd1_cfg.model_dump() if hasattr(scd1_cfg, "model_dump") else {})
            )
            sk = cfg1.get("surrogate_key")
            return {sk} if sk else set()
        scd2_cfg = getattr(mat, "scd2", None)
        if scd2_cfg is None:
            return set()
        cfg = (
            scd2_cfg
            if isinstance(scd2_cfg, dict)
            else (scd2_cfg.model_dump() if hasattr(scd2_cfg, "model_dump") else {})
        )
        injected = set()
        for key, default in (
            ("surrogate_key", "_sk"),
            ("effective_from_field", "effective_from"),
            ("effective_to_field", "effective_to"),
            ("current_flag_field", "is_current"),
            ("version_column", "_version"),
            ("change_reason_column", "_change_reason"),
        ):
            val = cfg.get(key, default)
            if val:
                injected.add(val)
        return injected

    @staticmethod
    def _rule_targets_deferred_column(rule, deferred: set):
        """The deferred column this dataset rule is written against, or None.

        Matched against the rule's compiled SQL rather than its name. The name is a
        convention (``{column}_unique``) and conventions drift; the SQL is what actually
        runs, so a rule that references the column under any spelling is caught.

        Word-boundary matched so ``driver_sk`` does not also swallow a rule about
        ``driver_sk_backup`` or ``prev_driver_sk``.
        """
        if not deferred:
            return None
        sql = str(getattr(rule, "sql", "") or "")
        if not sql:
            return None
        # Tokenised rather than regex-escaped per column: identifiers are word characters,
        # so splitting the SQL into identifier tokens gives exact whole-word matching with
        # no escaping. (The first cut used a  word-boundary pattern; written through a
        # shell heredoc the escape arrived as a literal backspace byte and the helper
        # silently matched nothing.)
        tokens = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", sql))
        for col in sorted(deferred):
            if col and col in tokens:
                return col
        return None

    def get_row_rules(self) -> List[QualityRule]:
        """
        Returns all rules that should trigger row-level quarantine.
        """
        rules: List[QualityRule] = []
        built: set = set()
        self._built_rule_sql = built

        enforce_required = True
        if self.contract.quality is not None:
            enforce_required = bool(getattr(self.contract.quality, "enforce_required", True))

        # SCD2 mechanics columns are injected AFTER validation, so auto-generated
        # `_required` (IS NOT NULL) rules on them would always fail. Skip them.
        scd2_injected = self._scd2_injected_columns()

        declared: List[QualityRule] = []
        owner: Dict[int, str] = {}  # id(rule) -> the model field it checks (required / field rules)
        if self.contract.quality and self.contract.quality.row_rules:
            for spec in self.contract.quality.row_rules:
                expanded = self._expand_row_rule(spec)
                if not expanded:
                    continue
                if not isinstance(spec, QualityRule):
                    built.update(r.sql for r in (expanded if isinstance(expanded, list) else [expanded]))
                if isinstance(expanded, list):
                    declared.extend(expanded)
                else:
                    declared.append(expanded)

        if self.contract.model and self.contract.model.fields:
            field_rules = [r for f in self.contract.model.fields for r in (f.rules or [])]
            # A written `<field> IS NOT NULL` (or `not_null: <field>`) already checks what
            # `required: true` would add. Keep the author's named rule and skip the automatic
            # one, so each row is not scanned twice for the same thing and a null is not
            # reported against two rules.
            already_not_null = _not_null_columns(declared + field_rules)
            covered = self._shorthand_covered_fields()
            # A primary key column cannot be null: the key identifies the row, and the database
            # writer's table makes it NOT NULL, so one null key failed the WHOLE batch's write
            # instead of quarantining that row (2026-11-19).
            pk_cols = {str(c).lower() for c in (getattr(self.contract, "primary_key", None) or []) if c}
            for field in self.contract.model.fields:
                # `enforce_required: false` turns off the automatic required checks ONLY. It
                # used to skip every field-level rule too, because both sat under this flag.
                if (
                    enforce_required
                    and (field.required or field.name.lower() in pk_cols)
                    and field.name not in scd2_injected
                    and field.name.lower() not in already_not_null
                ):
                    rules.append(
                        QualityRule(
                            name=f"{field.name}_required",
                            sql=f"{self._quote_ident(field.name)} IS NOT NULL",
                            category="completeness",
                            description=f"{field.name} is required",
                        )
                    )
                    built.add(rules[-1].sql)
                    owner[id(rules[-1])] = field.name
                if field.rules:
                    for r in field.rules:
                        owner[id(r)] = field.name
                    rules.extend(field.rules)
                for r in self._field_constraint_rules(field, covered):
                    rules.append(r)
                    owner[id(r)] = field.name

        rules.extend(declared)
        rules.extend(self._blank_dedup_key_rules(rules))
        return self._place_in_phase(rules, owner)

    # ── Field-level constraints ───────────────────────────────────────────────
    # OLC: "Rules can also travel with a field … validity lives next to the column it
    # constrains — still SQL under the hood" (`accepted_values`, `min`/`max`, `max_length`).
    # Core read them for profiling and data generation but never ran them, so a contract
    # declaring `status: accepted_values: [...]` let any status through (2026-10-24).
    # `accepted_values` and `min`/`max` compile to EXACTLY the SQL of their shorthand twins
    # (OLC quality.md: `status IN (...)`, `age >= 18 AND age <= 120`), so one word means one
    # thing: an empty value fails both forms alike. `max_length` has no twin; an empty value
    # passes it. A field a written shorthand rule already covers (the OLC examples declare both)
    # gets no second rule — one row, one attribution.

    def _shorthand_covered_fields(self) -> Dict[str, set]:
        covered: Dict[str, set] = {"accepted_values": set(), "range": set()}
        quality = getattr(self.contract, "quality", None)
        for spec in getattr(quality, "row_rules", None) or []:
            if isinstance(spec, RowRuleAcceptedValues):
                cfg, kind = spec.accepted_values or {}, "accepted_values"
            elif isinstance(spec, RowRuleRange):
                cfg, kind = spec.range or {}, "range"
            else:
                continue
            name = cfg.get("field") or cfg.get("column")
            if name:
                covered[kind].add(str(name).lower())
        return covered

    def _field_constraint_rules(self, field: Any, covered: Dict[str, set]) -> List[QualityRule]:
        out: List[QualityRule] = []
        q = self._quote_ident(field.name)
        values = getattr(field, "accepted_values", None)
        if values and field.name.lower() not in covered["accepted_values"]:
            listed = ", ".join(self._rule_literal(v) for v in values)
            out.append(
                QualityRule(
                    name=f"{field.name}_accepted_values",
                    sql=f"{q} IN ({listed})",
                    category="validity",
                    description=f"{field.name} is one of: {', '.join(str(v) for v in values)}",
                )
            )
        lo, hi = getattr(field, "min", None), getattr(field, "max", None)
        if (lo is not None or hi is not None) and field.name.lower() not in covered["range"]:
            bounds = []
            if lo is not None:
                bounds.append(f"{q} >= {self._rule_literal(lo)}")
            if hi is not None:
                bounds.append(f"{q} <= {self._rule_literal(hi)}")
            span = (
                f"between {lo} and {hi}"
                if lo is not None and hi is not None
                else (f"at least {lo}" if lo is not None else f"at most {hi}")
            )
            out.append(
                QualityRule(
                    name=f"{field.name}_range",
                    sql=" AND ".join(bounds),
                    category="validity",
                    description=f"{field.name} is {span}",
                )
            )
        limit = getattr(field, "max_length", None)
        if limit is not None:
            out.append(
                QualityRule(
                    name=f"{field.name}_max_length",
                    sql=f"{q} IS NULL OR length({q}) <= {int(limit)}",
                    category="validity",
                    description=f"{field.name} is at most {int(limit)} characters",
                )
            )
        if hasattr(self, "_built_rule_sql"):
            self._built_rule_sql.update(r.sql for r in out)
        return out

    def _place_in_phase(self, rules: List[QualityRule], owner: Dict[int, str]) -> List[QualityRule]:
        """Set each rule's phase per ``lakelogic.core.rule_phases`` (one definition, every engine).

        A rule whose phase the contract did not write runs where its columns exist: post when it
        reads — or belongs to a field — that only a post transformation creates.
        """
        from lakelogic.core.rule_phases import effective_phase, post_created_columns

        created = post_created_columns(self.contract)
        if not created:
            return rules
        placed = []
        for r in rules:
            phase = effective_phase(r, created, owner.get(id(r)))
            if str(getattr(r, "phase", "pre") or "pre").lower() != phase:
                r = r.model_copy(update={"phase": phase})
            placed.append(r)
        return placed

    # ── Blank dedup keys ─────────────────────────────────────────────────────
    # A row whose dedup key is blank (ANY key column null) is never a duplicate of
    # another blank-key row. Every engine used to PARTITION BY / unique() over the
    # key, which groups NULLs together: 5 keyless trips became 1 and the other 4
    # vanished before a quality rule could see them. Engines now leave blank-key
    # rows out of the grouping and pass them through; `blank_keys` then decides
    # their fate here, as an ordinary named row rule:
    #
    #   * `quarantine` (default) — `<k1>__<k2>_required_for_dedup` quarantines them.
    #     If EVERY key column already has an exact `<col> IS NOT NULL` rule (the
    #     automatic `<field>_required`, or one the author wrote), no rule is added:
    #     that rule already quarantines the row, and a second one would report the
    #     same null twice. One row, one attribution.
    #   * `keep` — no rule; the rows are kept.
    #
    # An empty string is a value, not a blank: Core's `_required` checks are
    # `IS NOT NULL` and nothing in the engines coerces '' to NULL.

    BLANK_KEY_RULE_SUFFIX = "_required_for_dedup"

    def _dedup_configs(self) -> List[Any]:
        """Every deduplicate in the contract, without the deprecation warning side effect."""
        out = []
        for trans in getattr(self.contract, "transformations", None) or []:
            dd = getattr(trans, "deduplicate", None)
            if dd and getattr(dd, "on", None):
                out.append(dd)
                continue
            dbl = getattr(trans, "deduplicate_by_latest", None)
            if dbl and getattr(dbl, "key_columns", None):
                out.append(dbl)
        return out

    @staticmethod
    def _dedup_keys(cfg: Any) -> List[str]:
        return list(getattr(cfg, "on", None) or getattr(cfg, "key_columns", None) or [])

    @staticmethod
    def _blank_keys_mode(cfg: Any) -> str:
        mode = (getattr(cfg, "blank_keys", None) or "quarantine").lower()
        return mode if mode in ("quarantine", "keep") else "quarantine"

    def _blank_dedup_key_rules(self, existing: List[QualityRule]) -> List[QualityRule]:
        """The automatic `<key>_required_for_dedup` rules (see the block comment above)."""
        added: List[QualityRule] = []
        names = {getattr(r, "name", None) for r in existing}
        for cfg in self._dedup_configs():
            keys = self._dedup_keys(cfg)
            if not keys or self._blank_keys_mode(cfg) != "quarantine":
                continue
            covered = _not_null_columns(list(existing) + added)
            if all(k.lower() in covered for k in keys):
                continue  # an existing not-null rule already quarantines these rows
            name = "__".join(keys) + self.BLANK_KEY_RULE_SUFFIX
            if name in names:
                continue
            names.add(name)
            added.append(
                QualityRule(
                    name=name,
                    sql=" AND ".join(f"{self._quote_ident(k)} IS NOT NULL" for k in keys),
                    category="completeness",
                    description="dedup key must not be blank",
                )
            )
        return added

    def _blank_key_predicate_sql(self, keys: List[str], quote=None) -> str:
        """SQL that is TRUE when ANY key column is null."""
        q = quote or self._quote_ident
        return "(" + " OR ".join(f"{q(k)} IS NULL" for k in keys) + ")"

    def _record_blank_dedup_keys(self, count: Optional[int], cfg: Any) -> None:
        """Accumulate the blank-key count for the run report and log it once per dedup."""
        if count is None:
            return
        prev = getattr(self, "dedup_blank_keys", None) or 0
        self.dedup_blank_keys = prev + int(count)
        if count:
            mode = self._blank_keys_mode(cfg)
            logger.info(
                f"Deduplicate on {self._dedup_keys(cfg)}: {count} rows had a blank dedup key "
                f"({'quarantined' if mode == 'quarantine' else 'kept'}, not deduplicated)"
            )

    # ── Superseded rows (`deduplicate: {superseded: keep}`) ──────────────────────────
    # The rows a deduplicate ranks below the first in each key. With `keep`, each engine hands
    # them here instead of discarding them; the processor masks them like quarantine rows and
    # writes them through the quarantine writer to `superseded_{table}`. They failed nothing,
    # so they are never quarantine. Spec: docs/specs/superseded-rows.md.

    SUPERSEDED_RANK_COLUMN = "_lakelogic_superseded_rank"
    SUPERSEDED_BY_COLUMN = "_lakelogic_superseded_by"
    SUPERSEDED_AT_COLUMN = "_lakelogic_superseded_at"

    @staticmethod
    def _keeps_superseded(cfg: Any) -> bool:
        return str(getattr(cfg, "superseded", "drop") or "drop").lower() == "keep"

    def _record_superseded(self, frame: Any) -> None:
        """Hold one deduplicate's superseded rows (engine-native frame) for the processor."""
        held = getattr(self, "dedup_superseded", None)
        if held is None:
            held = []
            self.dedup_superseded = held
        held.append(frame)

    def get_dataset_rules(self) -> List[QualityRule]:
        """
        Returns all rules that are aggregate/metric based, plus the uniqueness check
        ``primary_key`` implies (``_primary_key_rule``).
        """
        rules: List[QualityRule] = []
        built = self._built_dataset_sql = set()
        specs = list(self.contract.quality.dataset_rules) if self.contract.quality else []
        for spec in specs:
            expanded = self._expand_dataset_rule(spec)
            if expanded:
                rules.append(expanded)
                if not isinstance(spec, QualityRule):
                    built.add(expanded.sql)
        implied = self._primary_key_rule(rules)
        if implied is not None:
            rules.append(implied)
            built.add(implied.sql)
        return rules

    def _primary_key_rule(self, declared: List[QualityRule]) -> Optional[QualityRule]:
        """The ``<keys>_unique`` check ``primary_key`` implies, or None when it is not wanted.

        Skipped when a declared rule already checks exactly the key columns — a ``unique``
        shorthand, a ``COUNT(DISTINCT …)`` SQL rule, or a ``GROUP BY … HAVING COUNT(*) > 1``
        SQL rule — so the same check never runs twice. Skipped for ``scd2``, whose table
        keeps several versions of each key by design.
        """
        pk = [str(c) for c in (self.contract.primary_key or []) if c]
        if not pk:
            return None
        mat = getattr(self.contract, "materialization", None)
        if (getattr(mat, "strategy", None) or "").lower() == "scd2":
            return None
        if _contract_layer(self.contract) == "bronze":
            # Raw data repeats a key on purpose (every update arrives); silver keeps one row.
            return None
        wanted = {c.lower() for c in pk}
        if any(_checked_unique_columns(r.sql) == wanted for r in declared):
            return None
        rule = self._expand_dataset_rule(DatasetRuleUnique(unique=pk))
        if rule is not None:
            rule.description = "Implied by primary_key: no two rows share the key."
        return rule

    def _normalize_engine(self) -> str:
        """
        Normalize engine name for helper logic.

        Returns:
            Normalized engine name.
        """
        engine = (self.engine_name or "").lower()
        if engine == "pandas":
            return "duckdb"
        return engine

    def _resolve_dialect(self) -> str:
        """
        Resolve the sqlglot dialect for the current engine.

        Priority: explicit engine_dialect > engine_name lookup > "duckdb" default.
        """
        if self.engine_dialect:
            return self.engine_dialect
        engine = self._normalize_engine()
        return ENGINE_DIALECT_MAP.get(engine, "duckdb")

    def _transpile(self, sql: str, read_dialect: str = "duckdb") -> str:
        """
        Transpile a SQL expression from a source dialect to the target engine dialect.

        Standard SQL in contracts is written in DuckDB dialect (the default "read").
        This method converts it to the active engine's dialect.

        Args:
            sql: SQL expression string (e.g. a quality rule or transformation).
            read_dialect: Source dialect of the input SQL. Defaults to "duckdb".

        Returns:
            Transpiled SQL for the current engine.
        """
        target = self._resolve_dialect()
        if read_dialect == target:
            return sql
        try:
            if read_dialect == "duckdb" and ("~" in sql or "REGEXP_FULL_MATCH" in sql.upper()):
                from lakelogic.core.pattern_sql import read_rule

                return read_rule(sql).sql(dialect=target)
            result = sqlglot.transpile(sql, read=read_dialect, write=target)
            return result[0] if result else sql
        except sqlglot.errors.ErrorLevel:
            logger.warning(f"sqlglot transpile failed for: {sql!r} -> {target}; using original")
            return sql
        except Exception:
            # Fallback: return original SQL if transpilation fails
            return sql

    def _transpile_derive_sql(self, derive) -> str:
        """
        Resolve the best SQL expression for a derive transform.

        Resolution order:
          1. Engine-specific override (``sql_duckdb`` / ``sql_spark``) — always wins.
          2. Auto-transpile ``sql`` from Spark dialect → engine dialect via sqlglot.
          3. Fall back to raw ``sql`` if transpilation fails.

        Contracts are authored in **Spark SQL** (the most widely known dialect).
        When running on Polars or DuckDB, sqlglot auto-converts standard functions.
        For Spark-specific functions missing in sqlglot (e.g. try_to_date, timestamp_micros),
        we apply regex polyfills before transpilation.

        Args:
            derive: TransformationDerive instance with .sql, .sql_duckdb, .sql_spark.

        Returns:
            SQL expression string ready for the current engine.
        """
        target = self._resolve_dialect()

        # 1. Explicit engine override wins
        if target in ("duckdb",) and getattr(derive, "sql_duckdb", None):
            return derive.sql_duckdb
        if target in ("spark", "databricks") and getattr(derive, "sql_spark", None):
            return derive.sql_spark

        # 2. Auto-transpile from Spark → target dialect
        raw_sql = derive.sql
        if target not in ("spark", "databricks"):
            try:
                import re

                # Polyfill: Spark-specific functions to DuckDB equivalents
                if target == "duckdb":
                    # timestamp_micros(x) -> make_timestamp(CAST(x AS BIGINT))
                    raw_sql = re.sub(
                        r"timestamp_micros\s*\((.*?)\)",
                        r"make_timestamp(CAST(\1 AS BIGINT))",
                        raw_sql,
                        flags=re.IGNORECASE,
                    )

                    # try_to_date(x, 'yyyyMMdd') -> strptime(x, '%Y%m%d')::date
                    def _date_repl(m):
                        arg1, fmt = m.group(1), m.group(2)
                        fmt = fmt.replace("yyyy", "%Y").replace("MM", "%m").replace("dd", "%d")
                        return f"try_strptime({arg1}, '{fmt}')::DATE"

                    raw_sql = re.sub(
                        r"try_to_date\s*\(\s*(.*?)\s*,\s*'(.*?)'\s*\)",
                        _date_repl,
                        raw_sql,
                        flags=re.IGNORECASE,
                    )

                if target == "duckdb":
                    from lakelogic.engines.duckdb_sql import spark_to_duckdb

                    _one = spark_to_duckdb(raw_sql)
                    transpiled = [_one] if _one is not None else []
                else:
                    transpiled = sqlglot.transpile(raw_sql, read="spark", write=target)
                if transpiled and target == "duckdb":
                    transpiled = [_spark_lenient_parsing(transpiled[0])]
                if transpiled and transpiled[0] != derive.sql:
                    logger.debug(f"Auto-transpiled derive SQL: {derive.sql!r} → {transpiled[0]!r}")
                    return transpiled[0]
            except Exception as e:
                logger.debug(f"sqlglot transpile failed for derive: {derive.sql!r} → {target}: {e}")

        # 3. Fallback: return raw SQL as-is
        return raw_sql

    def _format_literal(self, value: Any) -> str:
        """
        Format a literal for SQL.

        Args:
            value: Python value.

        Returns:
            SQL literal string.
        """
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float)):
            return str(value)
        text = str(value).replace("'", "''")
        return f"'{text}'"

    #: True where a rule's SQL is read as Spark SQL before it runs. Rules people write are Spark SQL,
    #: so a rule Core builds must escape its text the same way. Polars and DuckDB run built rules as
    #: they are (``_is_built_rule``), and the generic SQL adapter reads standard SQL.
    RULES_READ_AS_SPARK = True

    def _rule_literal(self, value: Any) -> str:
        """A value from the contract, as text inside a rule Core builds."""
        if self.RULES_READ_AS_SPARK and isinstance(value, str):
            return spark_literal(value)
        return self._format_literal(value)

    def _is_built_rule(self, rule: Any) -> bool:
        """Core built this rule's SQL for this engine, so its text is not Spark's to unescape:
        ``^\\d{2}$`` lost its backslash and refused "12" (found 2026-12-30)."""
        sql = getattr(rule, "sql", None)
        return sql in getattr(self, "_built_rule_sql", ()) or sql in getattr(self, "_built_dataset_sql", ())

    def _regex_sql(self, field: str, pattern: str) -> str:
        """
        Build an engine-specific regex SQL clause.

        Uses sqlglot transpilation from a DuckDB-dialect REGEXP_MATCHES
        expression to the target engine's equivalent.

        Args:
            field: Column name.
            pattern: Regex pattern.

        Returns:
            SQL boolean expression.
        """
        qfield = self._quote_ident(field)
        # Write in DuckDB dialect, let sqlglot transpile to target
        escaped = str(pattern).replace("'", "''")
        duckdb_sql = f"REGEXP_MATCHES({qfield}, '{escaped}')"
        return self._transpile(duckdb_sql, read_dialect="duckdb")

    def _quote_ident(self, name: str) -> str:
        """
        Quote an identifier for SQL generation in rule expressions.

        Default uses ANSI double quotes which are supported by DuckDB/Snowflake
        and accepted by Polars SQL. Engines can override if needed.
        """
        text = str(name)
        if text.startswith('"') and text.endswith('"'):
            return text
        escaped = text.replace('"', '""')
        return f'"{escaped}"'

    def _keeps_its_type(self, column: str) -> bool:
        """LakeLogic's own columns stay TYPED even when `cast_to_string` makes a bronze
        table all-text: `_lakelogic_*` and the configured lineage columns carry timestamps,
        run ids and flags the engine reads back (watermarks, run log, SLO freshness). Cast
        to text, `_lakelogic_processed_at` stops being a timestamp."""
        return column.startswith("_lakelogic_") or column in self._lineage_columns()

    def _lineage_columns(self) -> set[str]:
        """
        Return lineage column names to ignore during schema drift checks.
        """
        lineage = getattr(self.contract, "lineage", None)
        if not lineage or not getattr(lineage, "enabled", False):
            return set()

        cols: set[str] = set()
        if getattr(lineage, "capture_source_path", False):
            cols.add(lineage.source_column_name)
        if getattr(lineage, "capture_timestamp", False):
            cols.add(lineage.timestamp_column_name)
        if getattr(lineage, "capture_run_id", False):
            cols.add(lineage.run_id_column_name)
        if getattr(lineage, "capture_contract_name", False):
            cols.add(lineage.contract_name_column_name)
        if getattr(lineage, "capture_domain", False):
            cols.add(lineage.domain_column_name)
        if getattr(lineage, "capture_system", False):
            cols.add(lineage.system_column_name)
        return cols

    def _build_rollup_sql(self, rollup: Any, source_table: str = "source", source_columns: Optional[Any] = None) -> str:
        """
        Build SQL for a rollup transformation.

        Args:
            rollup: TransformationRollup config.
            source_table: Source table/view name.

        Returns:
            SQL query string.
        """
        group_by = list(getattr(rollup, "group_by", []) or [])
        aggregations = dict(getattr(rollup, "aggregations", {}) or {})
        keys = getattr(rollup, "keys", None)
        key_expr = getattr(rollup, "key_expr", None)
        rollup_keys_col = getattr(rollup, "rollup_keys_column", None)
        rollup_keys_count_col = getattr(rollup, "rollup_keys_count_column", None)
        upstream_run_id_col = getattr(rollup, "upstream_run_id_column", None)
        upstream_run_ids_col = getattr(rollup, "upstream_run_ids_column", None)
        distinct = bool(getattr(rollup, "distinct", True))

        select_parts: List[str] = []
        group_exprs = [self._quote_ident(col) for col in group_by]
        select_parts.extend(group_exprs)

        for output_name, expr in aggregations.items():
            if not expr:
                continue
            select_parts.append(f"{expr} AS {self._quote_ident(output_name)}")

        if not key_expr:
            if isinstance(keys, str):
                keys = [keys]
            if keys:
                key_cols = [self._quote_ident(k) for k in keys]
                if len(key_cols) == 1:
                    key_expr = key_cols[0]
                else:
                    key_expr = f"CONCAT_WS('||', {', '.join(key_cols)})"

        distinct_sql = "DISTINCT " if distinct else ""

        if key_expr and rollup_keys_col:
            select_parts.append(f"ARRAY_AGG({distinct_sql}{key_expr}) AS {self._quote_ident(rollup_keys_col)}")
            if rollup_keys_count_col:
                select_parts.append(f"COUNT({distinct_sql}{key_expr}) AS {self._quote_ident(rollup_keys_count_col)}")

        # A source that was not written by an upstream contract has no run id column. Naming it
        # anyway made the whole rollup fail on DuckDB and Spark (and be skipped with a warning).
        if source_columns is not None and upstream_run_id_col not in set(source_columns):
            upstream_run_id_col = None
        if upstream_run_id_col and upstream_run_ids_col:
            uid_q = self._quote_ident(upstream_run_id_col)
            uids_q = self._quote_ident(upstream_run_ids_col)
            select_parts.append(f"ARRAY_AGG({distinct_sql}{uid_q}) AS {uids_q}")

        if not select_parts:
            select_parts = ["*"]

        sql = f"SELECT {', '.join(select_parts)} FROM {source_table}"
        if group_exprs:
            sql += f" GROUP BY {', '.join(group_exprs)}"
        return sql

    def _pivot_agg_expr(self, agg: str, expr: str) -> str:
        """
        Build an aggregate expression for pivot operations.

        Args:
            agg: Aggregate function name.
            expr: SQL expression to aggregate.

        Returns:
            SQL aggregate expression.
        """
        agg_norm = (agg or "first").lower().strip()
        engine = self._normalize_engine()

        # A pivot aggregates CASE WHEN <pivot value> THEN <value> END, which is empty for every
        # row of another pivot value. A plain FIRST took whichever row came first, so a value
        # that existed came back empty. First and last must skip the blanks. (Polars SQL has no
        # way to say so; that engine builds the pivot itself, see PolarsEngine._pivot_first_last.)
        if agg_norm in {"first", "any_value", "last"}:
            func = "LAST" if agg_norm == "last" else "FIRST"
            if engine in {"bigquery", "snowflake"}:
                return f"ANY_VALUE({expr})"
            if engine == "spark":
                return f"{func}({expr}, TRUE)"
            if engine == "duckdb":
                return f"{func}({expr}) FILTER (WHERE ({expr}) IS NOT NULL)"
            return f"{func}({expr})"
        if agg_norm in {"count_distinct", "distinct_count"}:
            return f"COUNT(DISTINCT {expr})"
        if agg_norm == "count":
            return f"COUNT({expr})"
        if agg_norm == "sum":
            return f"SUM({expr})"
        if agg_norm in {"avg", "mean"}:
            return f"AVG({expr})"
        if agg_norm == "min":
            return f"MIN({expr})"
        if agg_norm == "max":
            return f"MAX({expr})"

        func = "ANY_VALUE" if engine in {"bigquery", "snowflake"} else "FIRST"
        return f"{func}({expr})"

    def _build_pivot_sql(
        self, pivot: Any, source_table: str = "source", plan: Optional[Dict[str, Any]] = None
    ) -> Optional[str]:
        """
        Build SQL for a pivot transformation using conditional aggregation.

        Args:
            pivot: TransformationPivot config.
            source_table: Source table/view name.

        Returns:
            SQL query string or None.
        """
        if not pivot:
            return None

        pivot_col = getattr(pivot, "pivot_col", None)
        pivot_cols = getattr(pivot, "pivot_cols", None) or []
        if not pivot_col and pivot_cols:
            if len(pivot_cols) == 1:
                pivot_col = pivot_cols[0]
        if not pivot_col:
            logger.warning("Pivot transformation skipped; pivot_col is required.")
            return None

        value_cols = getattr(pivot, "value_cols", None) or []
        if not value_cols and getattr(pivot, "value_col", None):
            value_cols = [pivot.value_col]
        if not value_cols:
            logger.warning("Pivot transformation skipped; value_cols is required.")
            return None

        values = list(getattr(pivot, "values", None) or [])
        if not values and getattr(pivot, "pivot_values", None):
            values = list(pivot.pivot_values)
        if not values:
            logger.warning("Pivot transformation skipped; values list is required for portable SQL pivot.")
            return None

        id_vars = list(getattr(pivot, "id_vars", None) or [])
        value_aliases = dict(getattr(pivot, "value_aliases", None) or {})
        aggs = dict(getattr(pivot, "aggs", None) or {})
        default_agg = getattr(pivot, "agg", None) or "first"
        separator = getattr(pivot, "separator", None) or "_"
        name_template = getattr(pivot, "name_template", None)
        fill_value = getattr(pivot, "fill_value", None)

        pivot_qcol = self._quote_ident(pivot_col)
        select_parts: List[str] = [self._quote_ident(col) for col in id_vars]
        if plan is not None:  # the same pivot as its parts, for an engine that builds it natively
            plan.update({"pivot_col": pivot_col, "id_vars": id_vars, "fill_value": fill_value, "columns": []})

        for value_col in value_cols:
            agg_name = aggs.get(value_col, default_agg)
            value_expr = self._quote_ident(value_col)
            for value in values:
                alias_key = value
                alias = value_aliases.get(value) or value_aliases.get(str(value)) or value
                case_expr = f"CASE WHEN {pivot_qcol} = {self._format_literal(value)} THEN {value_expr} END"
                agg_expr = self._pivot_agg_expr(agg_name, case_expr)
                if fill_value is not None:
                    agg_expr = f"COALESCE({agg_expr}, {self._format_literal(fill_value)})"
                if name_template:
                    alias_text = str(name_template).format(
                        value_col=value_col,
                        pivot_value=alias_key,
                        pivot_alias=alias,
                    )
                else:
                    alias_text = f"{value_col}{separator}{alias}"
                if plan is not None:
                    plan["columns"].append((alias_text, value_col, value, str(agg_name or "first").lower().strip()))
                select_parts.append(f"{agg_expr} AS {self._quote_ident(alias_text)}")

        if not select_parts:
            return None

        sql = f"SELECT {', '.join(select_parts)} FROM {source_table}"
        if id_vars:
            group_by = ", ".join(self._quote_ident(col) for col in id_vars)
            sql += f" GROUP BY {group_by}"
        return sql

    def _build_unpivot_sql(self, unpivot: Any, source_table: str = "source") -> Optional[str]:
        """
        Build SQL for an unpivot transformation using UNION ALL.

        Args:
            unpivot: TransformationUnpivot config.
            source_table: Source table/view name.

        Returns:
            SQL query string or None.
        """
        if not unpivot:
            return None

        id_vars = list(getattr(unpivot, "id_vars", None) or [])
        value_vars = list(getattr(unpivot, "value_vars", None) or [])
        if not value_vars and getattr(unpivot, "value_cols", None):
            value_vars = list(unpivot.value_cols)
        if not value_vars:
            logger.warning("Unpivot transformation skipped; value_vars is required.")
            return None

        key_field = getattr(unpivot, "key_field", None) or "key"
        value_field = getattr(unpivot, "value_field", None) or "value"
        include_nulls = bool(getattr(unpivot, "include_nulls", False))
        value_aliases = dict(getattr(unpivot, "value_aliases", None) or {})

        select_rows: List[str] = []
        for col in value_vars:
            alias = value_aliases.get(col) or value_aliases.get(str(col)) or col
            id_exprs = [self._quote_ident(c) for c in id_vars]
            select_exprs = id_exprs + [
                f"{self._format_literal(alias)} AS {self._quote_ident(key_field)}",
                f"{self._quote_ident(col)} AS {self._quote_ident(value_field)}",
            ]
            sql = f"SELECT {', '.join(select_exprs)} FROM {source_table}"
            if not include_nulls:
                sql += f" WHERE {self._quote_ident(col)} IS NOT NULL"
            select_rows.append(sql)

        return " UNION ALL ".join(select_rows) if select_rows else None

    def _build_bucket_sql(self, bucket: Any, source_table: str = "source") -> Optional[str]:
        """
        Build a CASE expression for bucket/bin transformations.

        Uses only CASE/WHEN/THEN/ELSE -- valid on Polars, DuckDB, Spark, Snowflake, BigQuery.
        """
        if not bucket:
            return None
        field = getattr(bucket, "field", None)
        source = getattr(bucket, "source", None)
        bins = list(getattr(bucket, "bins", None) or [])
        default = getattr(bucket, "default", None)
        if not field or not source:
            logger.warning("bucket transform skipped: 'field' and 'source' are required.")
            return None
        qsource = self._quote_ident(source)
        when_clauses: List[str] = []
        for b in bins:
            conditions: List[str] = []
            if getattr(b, "eq", None) is not None:
                conditions.append(f"{qsource} = {self._format_literal(b.eq)}")
            if getattr(b, "gte", None) is not None:
                conditions.append(f"{qsource} >= {self._format_literal(b.gte)}")
            if getattr(b, "gt", None) is not None:
                conditions.append(f"{qsource} > {self._format_literal(b.gt)}")
            if getattr(b, "lte", None) is not None:
                conditions.append(f"{qsource} <= {self._format_literal(b.lte)}")
            if getattr(b, "lt", None) is not None:
                conditions.append(f"{qsource} < {self._format_literal(b.lt)}")
            if not conditions:
                continue
            when_clauses.append(f"WHEN {' AND '.join(conditions)} THEN {self._format_literal(b.label)}")
        if not when_clauses:
            logger.warning(f"bucket '{field}': no valid bins defined.")
            return None
        else_clause = f"ELSE {self._format_literal(default)}" if default is not None else "ELSE NULL"
        case_expr = f"CASE {' '.join(when_clauses)} {else_clause} END"
        return f"SELECT *, ({case_expr}) AS {self._quote_ident(field)} FROM {source_table}"

    def _build_date_diff_sql(self, date_diff: Any, source_table: str = "source") -> Optional[str]:
        """
        Build an engine-specific date-difference expression.

        Dispatches on self.engine_name:
          polars    -> integer division of duration (STRPTIME subtraction)
          spark     -> DATEDIFF(to, from)              (reversed args, days only)
          duckdb / snowflake / bigquery -> DATEDIFF('day', from, to)
        """
        if not date_diff:
            return None
        field = getattr(date_diff, "field", None)
        from_col = getattr(date_diff, "from_col", None)
        to_col = getattr(date_diff, "to_col", None)
        unit = (getattr(date_diff, "unit", None) or "days").lower().rstrip("s")
        if not field or not from_col or not to_col:
            logger.warning("date_diff transform skipped: 'field', 'from_col', and 'to_col' are required.")
            return None
        qfrom = self._quote_ident(from_col)
        qto = self._quote_ident(to_col)
        engine = self._normalize_engine()
        if engine == "spark":
            # Tolerant of ISO (YYYY-MM-DD) and compact (YYYYMMDD, e.g. GA4): normalise
            # a compact date to ISO first, then to_date (Spark ANSI to_date throws on
            # a bare YYYYMMDD string).
            def _sp_date(c: str) -> str:
                iso = f"CONCAT_WS('-', SUBSTR({c},1,4), SUBSTR({c},5,2), SUBSTR({c},7,2))"
                return f"to_date(CASE WHEN {c} RLIKE '^[0-9]{{8}}$' THEN {iso} ELSE {c} END)"

            diff_expr = f"DATEDIFF({_sp_date(qto)}, {_sp_date(qfrom)})"
        elif engine == "polars":
            # Polars SQL: subtracting two STRPTIME values yields duration[μs]
            # but neither DATE_PART nor EXTRACT(EPOCH FROM ...) work on
            # durations.  Instead, extract epoch seconds from each timestamp
            # *individually* (which works) and subtract the two integers.
            fmt = "%Y-%m-%d"
            epoch_to = f"EXTRACT(EPOCH FROM STRPTIME(SUBSTR({qto}, 1, 10), '{fmt}'))"
            epoch_from = f"EXTRACT(EPOCH FROM STRPTIME(SUBSTR({qfrom}, 1, 10), '{fmt}'))"
            seconds_expr = f"({epoch_to} - {epoch_from})"
            if unit == "day":
                diff_expr = f"CAST({seconds_expr} / 86400 AS INTEGER)"
            elif unit == "hour":
                diff_expr = f"CAST({seconds_expr} / 3600 AS INTEGER)"
            elif unit == "minute":
                diff_expr = f"CAST({seconds_expr} / 60 AS INTEGER)"
            elif unit == "second":
                diff_expr = f"CAST({seconds_expr} AS INTEGER)"
            else:
                diff_expr = f"CAST({seconds_expr} / 86400 AS INTEGER)"
        else:
            # DATEDIFF needs DATE/TIMESTAMP, not the raw string columns; cast so it
            # works on string dates and matches the Polars branch's date granularity.
            diff_expr = f"DATEDIFF('{unit}', CAST({qfrom} AS DATE), CAST({qto} AS DATE))"
        return f"SELECT *, ({diff_expr}) AS {self._quote_ident(field)} FROM {source_table}"

    def _reference_rules(self) -> Dict[str, Dict[str, Any]]:
        """Rules that check a row against reference data, by rule name, as their PARTS.

        Their SQL is a subquery inside a row expression. Polars SQL cannot run one there, so
        that engine evaluates these rules from the parts instead (``_reference_rule_columns``).
        """
        if not hasattr(self, "_reference_rule_parts"):
            self._reference_rule_parts = {}
        return self._reference_rule_parts

    def _expand_row_rule(self, spec: Any) -> Optional[Any]:
        """
        Expand structured row rule specs into QualityRule objects.

        Args:
            spec: Rule spec or QualityRule.

        Returns:
            QualityRule, list of QualityRule, or None.
        """
        if isinstance(spec, QualityRule):
            return spec

        def _parse_payload(payload: Any) -> Tuple[Optional[str], Dict[str, Any]]:
            if isinstance(payload, str):
                return payload, {}
            if isinstance(payload, dict):
                return payload.get("field") or payload.get("column"), payload
            return None, {}

        def _build_not_null_rule(field: str, cfg: Dict[str, Any]) -> QualityRule:
            name = cfg.get("name") or f"{field}_not_null"
            qfield = self._quote_ident(field)
            return QualityRule(
                name=name,
                sql=f"{qfield} IS NOT NULL",
                category=cfg.get("category", "completeness"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )

        if isinstance(spec, RowRuleNotNull):
            payload = spec.not_null
            rules: List[QualityRule] = []

            if isinstance(payload, list):
                for item in payload:
                    field, cfg = _parse_payload(item)
                    if not field:
                        continue
                    rules.append(_build_not_null_rule(field, cfg))
                return rules or None

            if isinstance(payload, dict):
                fields = payload.get("fields") or payload.get("columns")
                if isinstance(fields, list):
                    base_cfg = {k: v for k, v in payload.items() if k not in {"fields", "columns", "field", "column"}}
                    for item in fields:
                        if isinstance(item, dict):
                            field, cfg = _parse_payload(item)
                            if not field:
                                continue
                            merged = {**base_cfg, **cfg}
                            rules.append(_build_not_null_rule(field, merged))
                        else:
                            field = str(item)
                            rules.append(_build_not_null_rule(field, base_cfg))
                    return rules or None

            field, cfg = _parse_payload(payload)
            if not field:
                return None
            return _build_not_null_rule(field, cfg)

        if isinstance(spec, RowRuleAcceptedValues):
            cfg = spec.accepted_values or {}
            field = cfg.get("field") or cfg.get("column")
            values = cfg.get("values")
            if not field or not values:
                return None
            value_sql = ", ".join(self._rule_literal(v) for v in values)
            name = cfg.get("name") or f"{field}_accepted_values"
            qfield = self._quote_ident(field)
            return QualityRule(
                name=name,
                sql=f"{qfield} IN ({value_sql})",
                category=cfg.get("category", "validity"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )

        if isinstance(spec, RowRuleRegexMatch):
            cfg = spec.regex_match or {}
            field = cfg.get("field") or cfg.get("column")
            pattern = cfg.get("pattern")
            if not field or pattern is None:
                return None
            name = cfg.get("name") or f"{field}_regex_match"
            return QualityRule(
                name=name,
                sql=self._regex_sql(field, pattern),
                category=cfg.get("category", "validity"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )

        if isinstance(spec, RowRuleRange):
            cfg = spec.range or {}
            field = cfg.get("field") or cfg.get("column")
            if not field:
                return None
            minimum = cfg.get("min")
            maximum = cfg.get("max")
            inclusive = cfg.get("inclusive", True)
            clauses = []
            qfield = self._quote_ident(field)
            if minimum is not None:
                op = ">=" if inclusive else ">"
                clauses.append(f"{qfield} {op} {self._rule_literal(minimum)}")
            if maximum is not None:
                op = "<=" if inclusive else "<"
                clauses.append(f"{qfield} {op} {self._rule_literal(maximum)}")
            if not clauses:
                return None
            name = cfg.get("name") or f"{field}_range"
            sql = " AND ".join(clauses)
            return QualityRule(
                name=name,
                sql=sql,
                category=cfg.get("category", "validity"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )

        if isinstance(spec, RowRuleReferentialIntegrity):
            cfg = spec.referential_integrity or {}
            field = cfg.get("field") or cfg.get("column")
            reference = cfg.get("reference")
            key = cfg.get("key")
            if not field or not reference or not key:
                # Loudly, because the failure mode is a CONTRACT THAT APPEARS TO ENFORCE
                # REFERENTIAL INTEGRITY AND ENFORCES NOTHING. Returning None here drops
                # the rule; the caller skips empty expansions without comment, and static
                # validation passes, so the only signal a user ever gets is this line.
                #
                # The common cause is spelling: `reference` is the name of a `links:`
                # entry (a loaded reference dataset), and `key` is the column in it. A
                # contract name is NOT a reference — nothing resolves one to a table
                # here — so `contract:`/`column:` silently yields no rule.
                missing = [k for k, v in (("field", field), ("reference", reference), ("key", key)) if not v]
                logger.warning(
                    "referential_integrity rule DROPPED — no check will run. Missing: "
                    f"{', '.join(missing)}. Got keys: {sorted(cfg)}. "
                    "`reference` must name a `links:` entry and `key` its column; "
                    "`contract:`/`column:` are not read here."
                )
                return None
            name = cfg.get("name") or f"{field}_referential_integrity"
            qfield = self._quote_ident(field)
            qkey = self._quote_ident(key)
            self._reference_rules()[name] = {
                "kind": "referential_integrity",
                "field": field,
                "reference": reference,
                "key": key,
            }
            return QualityRule(
                name=name,
                # An empty value names no record, so it is not a broken link (as in SQL foreign
                # keys, dbt and OLC's conformance suite). ``not_null`` is the rule for "must have one".
                sql=f"({qfield} IS NULL OR {qfield} IN (SELECT {qkey} FROM {reference} WHERE {qkey} IS NOT NULL))",
                category=cfg.get("category", "consistency"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )

        if isinstance(spec, RowRuleLifecycleWindow):
            cfg = spec.lifecycle_window or {}
            event_ts = cfg.get("event_ts") or cfg.get("timestamp_field")
            event_key = cfg.get("event_key") or cfg.get("field")
            reference = cfg.get("reference") or cfg.get("dim_table")
            reference_key = cfg.get("reference_key") or cfg.get("dim_key")
            start_field = cfg.get("start_field") or "start_date"
            end_field = cfg.get("end_field") or "end_date"
            end_default = cfg.get("end_default") or "9999-12-31"
            if not event_ts or not event_key or not reference or not reference_key:
                return None
            name = cfg.get("name") or f"{event_key}_lifecycle_window"
            q_event_ts = self._quote_ident(event_ts)
            q_event_key = self._quote_ident(event_key)
            q_ref_key = self._quote_ident(reference_key)
            q_start = self._quote_ident(start_field)
            q_end = self._quote_ident(end_field)
            end_literal = self._format_literal(end_default)
            # The reference's columns are renamed inside the subquery: when both sides call the
            # key the same thing (driver_id = driver_id), an unrenamed lookup compared the
            # reference with ITSELF and returned every row. MAX makes it one value per key,
            # which Spark requires of a correlated subquery and which a duplicated key needs.
            ref = (
                f"(SELECT {q_ref_key} AS __ll_k, {q_start} AS __ll_s, {q_end} AS __ll_e FROM {reference}) r "
                f"WHERE r.__ll_k = {q_event_key}"
            )
            sql = (
                f"{q_event_ts} >= (SELECT MAX(r.__ll_s) FROM {ref}) AND "
                f"COALESCE((SELECT MAX(r.__ll_e) FROM {ref}), {end_literal}) >= {q_event_ts}"
            )
            self._reference_rules()[name] = {
                "kind": "lifecycle_window",
                "event_ts": event_ts,
                "event_key": event_key,
                "reference": reference,
                "reference_key": reference_key,
                "start_field": start_field,
                "end_field": end_field,
                "end_default": end_default,
            }
            return QualityRule(
                name=name,
                sql=sql,
                category=cfg.get("category", "consistency"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )

        return None

    def _resolve_deduplicate(self, trans: Any) -> Any:
        """Return the effective deduplicate config for a transformation.

        Accepts either the ``deduplicate`` op or the DEPRECATED
        ``deduplicate_by_latest`` shorthand, and returns a
        ``TransformationDeduplicate`` both engines already know how to apply.
        Returns ``None`` when neither is configured.

        ``deduplicate_by_latest`` is deprecated because it adds no expressiveness:
        every deduplicate is "partition by keys, order by a column", and the
        shorthand is just that with ``order`` pinned to ``desc``. What it *did* add
        was a second spelling of the ordering field — ``timestamp_column`` here vs
        ``sort_by`` there — which is a genuine hazard now that an unordered dedup is
        refused: authors reach for the wrong key on the wrong op, and the field is
        silently dropped at parse time. One op, one spelling.

        Still parsed, and will stay parsed: published contracts use it. It is no
        longer suggested anywhere, and warns so estates can migrate.
        """
        dd = getattr(trans, "deduplicate", None)
        if dd and getattr(dd, "on", None):
            return dd
        dbl = getattr(trans, "deduplicate_by_latest", None)
        if dbl and getattr(dbl, "key_columns", None) and getattr(dbl, "timestamp_column", None):
            from lakelogic.core.models import TransformationDeduplicate

            logger.warning(
                f"`deduplicate_by_latest` is deprecated — replace it with the equivalent "
                f"`deduplicate: {{on: {list(dbl.key_columns)}, sort_by: [{dbl.timestamp_column}], "
                f"order: desc}}`. Behaviour is identical; the shorthand is kept only for "
                f"contracts already in the wild."
            )
            return TransformationDeduplicate(
                on=list(dbl.key_columns),
                sort_by=[dbl.timestamp_column],
                order="desc",
            )
        return None

    def _dedup_order(self, dedupe_cfg: Any, columns: Any) -> tuple:
        """Return ``(sort_by, order)`` for a deduplicate, or refuse to run.

        A deduplicate without a declared ``sort_by``/``timestamp_column`` has no
        answer to the only question that matters: *which* of the duplicate rows
        survives. Any answer the framework invents on the author's behalf — first
        row the reader emitted, lexicographically smallest, newest file — is a
        silent, load-bearing business decision embedded in a contract that never
        states it. So we refuse: an unordered deduplicate is an incomplete
        contract, not a contract with a default.

        This is deliberately a hard error and not a warning. Dedup discards rows;
        a warning would be noticed only after the wrong ones were already gone.
        """
        declared = list(getattr(dedupe_cfg, "sort_by", None) or [])
        if declared:
            return declared, (getattr(dedupe_cfg, "order", None) or "desc")

        on = list(getattr(dedupe_cfg, "on", None) or [])
        raise ValueError(
            f"Deduplicate on {on or '(no keys)'} declares no `timestamp_column`/`sort_by`, "
            f"so which duplicate row survives is undefined — LakeLogic will not guess, "
            f"because dedup discards rows and the wrong survivor is silent data loss.\n"
            f"Declare the winner:\n"
            f"  transformations:\n"
            f"    - deduplicate:\n"
            f"        on: {on or ['<key>']}\n"
            f"        sort_by: [<updated_at>]\n"
            f"        order: desc"
        )

    def _expand_dataset_rule(self, spec: Any) -> Optional[QualityRule]:
        """
        Expand structured dataset rule specs into QualityRule objects.

        Args:
            spec: Rule spec or QualityRule.

        Returns:
            QualityRule or None.
        """
        if isinstance(spec, QualityRule):
            return spec

        dataset = self.contract.dataset or "source"

        if isinstance(spec, DatasetRuleUnique):
            # One reading of every accepted form (str / list / {field|columns, labels}) — the
            # OLC model rejects anything else, so no form can quietly expand to nothing.
            columns = unique_rule_columns(spec)
            if not columns:
                return None
            name = unique_rule_label(spec, "name") or ("_".join(columns) + "_unique")
            if len(columns) == 1:
                distinct_expr = self._quote_ident(columns[0])
            else:
                # Composite key: distinct over the concatenated tuple. CONCAT_WS with a
                # literal separator works on both DuckDB and Polars SQL (tuple-distinct
                # and chr() do not).
                # CAST AS STRING (not VARCHAR) — works on DuckDB, Polars AND Spark
                # (Spark rejects a bare VARCHAR).
                # An empty part is marked: CONCAT_WS skips it, so (k, empty) and (empty, k) were
                # read as the same pair and reported as a duplicate.
                parts = ", ".join(
                    f"CASE WHEN {q} IS NULL THEN '0' ELSE CONCAT('1', CAST({q} AS STRING)) END"
                    for q in map(self._quote_ident, columns)
                )
                distinct_expr = f"CONCAT_WS('|#|', {parts})"
            return QualityRule(
                name=name,
                sql=f"SELECT COUNT(*) - COUNT(DISTINCT {distinct_expr}) FROM {dataset}",
                category=unique_rule_label(spec, "category") or "uniqueness",
                description=unique_rule_label(spec, "description"),
                severity=unique_rule_label(spec, "severity") or "high",
                must_be_less_than=1,
            )

        if isinstance(spec, DatasetRuleNullRatio):
            cfg = spec.null_ratio or {}
            field = cfg.get("field") or cfg.get("column")
            # ``max: 0`` ("never empty") is a bound, not a missing one — ``or`` dropped the rule.
            threshold = cfg.get("max") if cfg.get("max") is not None else cfg.get("threshold")
            if not field or threshold is None:
                return None
            threshold_val = float(threshold)
            if threshold_val > 1:
                threshold_val = threshold_val / 100.0
            name = cfg.get("name") or f"{field}_null_ratio"
            qfield = self._quote_ident(field)
            # 1.0, not 1: integer / integer is whole-number division on Polars (2 / 4 = 0), so the
            # ratio was always 0 there and the rule could not fail.
            # No rows, no empty values: 0. As NULL it failed every batch with nothing in it;
            # ``row_count_between`` is the rule for "there must be rows".
            sql = (
                f"SELECT COALESCE(SUM(CASE WHEN {qfield} IS NULL THEN 1.0 ELSE 0.0 END) / NULLIF(COUNT(*), 0), 0.0) "
                f"FROM {dataset}"
            )
            return QualityRule(
                name=name,
                sql=sql,
                category=cfg.get("category", "completeness"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
                # Inclusive: "at most max". Strictly-less made ``max: 0`` impossible to pass.
                must_be_between=[0, threshold_val],
            )

        if isinstance(spec, DatasetRuleRowCountBetween):
            cfg = spec.row_count_between or {}
            minimum = cfg.get("min")
            maximum = cfg.get("max")
            if minimum is None and maximum is None:
                return None
            name = cfg.get("name") or "row_count_between"
            rule = QualityRule(
                name=name,
                sql=f"SELECT COUNT(*) FROM {dataset}",
                category=cfg.get("category", "completeness"),
                description=cfg.get("description"),
                severity=cfg.get("severity", "high"),
            )
            if minimum is not None and maximum is not None:
                rule.must_be_between = [minimum, maximum]
            elif minimum is not None:
                rule.must_be_greater_than = minimum - 1  # inclusive, as when both are given
            elif maximum is not None:
                rule.must_be_less_than = maximum + 1
            return rule

        return None
