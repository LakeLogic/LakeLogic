import re
from pathlib import Path
from typing import Any, List, Tuple

from loguru import logger

from lakelogic.core.markers import CARRIED_MARKERS
from lakelogic.core.models import runtime_category
from lakelogic.core.plain_values import plain_text
from lakelogic.core.sql_source import replace_source_table
from lakelogic.engines.base import EngineAdapter, dataset_rule_verdict, null_means_no_rows, spark_literal

from ..core import types as _types


def _is_extraction_lineage(column: str) -> bool:
    """A column the extraction engine writes about HOW a row was read (``engines.llm``)."""
    return column.startswith("_lakelogic_llm_") or column == "_lakelogic_extraction_confidence"


def _whole_text_end(pattern: str) -> str:
    """``pattern`` with each ``$`` meaning the end of the text. Java's ``$`` also matches before a
    final line break, so ``^[A-Z]$`` accepted "A" plus a line break on Spark and nowhere else."""
    if re.search(r"\(\?[a-z]*m", pattern):  # (?m): the author asked for line ends
        return pattern
    out, i, in_class = [], 0, False
    while i < len(pattern):
        c = pattern[i]
        if c == "\\":
            out.append(pattern[i : i + 2])
            i += 2
            continue
        in_class = c == "[" or (in_class and c != "]")
        out.append("\\z" if c == "$" and not in_class else c)
        i += 1
    return "".join(out)


def _not_true(column: str):
    """A rule failed: its result is false or unknown.

    Written as ``NOT coalesce(rule, false)`` and never ``rule IS NULL OR NOT rule``. Spark turns the
    second into ``x NOT IN (SELECT ...)`` when the rule reads another table, and one empty key in that
    table then makes every missing value "unknown", so rows that break the rule passed as good.
    """
    from pyspark.sql import functions as F

    return ~F.coalesce(F.col(column), F.lit(False))


class SparkAdapter(EngineAdapter):
    """
    Spark execution engine for LakeLogic.
    Uses Spark SQL and Column Expressions for evaluation.
    """

    engine_name: str = "spark"

    def _quote_ident(self, name: str) -> str:
        """
        Quote an identifier for Spark SQL (backticks).
        """
        text = str(name)
        if text.startswith("`") and text.endswith("`"):
            return text
        return f"`{text.replace('`', '``')}`"

    def _regex_sql(self, field: str, pattern: str) -> str:
        """Spark SQL regex predicate — Spark has no ``REGEXP_MATCHES``; use RLIKE."""
        return f"{self._quote_ident(field)} RLIKE {spark_literal(_whole_text_end(str(pattern)))}"

    def _format_literal(self, value: Any) -> str:
        """Text as Spark reads it: ``'O''Brien'`` is ``OBrien`` to Spark."""
        return spark_literal(value) if isinstance(value, str) else super()._format_literal(value)

    def execute(self, df: Any) -> Tuple[Any, Any]:
        """
        Executes the contract using PySpark.

        Args:
            df: Spark DataFrame to validate.

        Returns:
            Tuple of (good_df, bad_df).
        """
        self.dataset_rule_results = []
        self.schema_drift = {}
        try:
            from pyspark.sql import DataFrame
            from pyspark.sql import functions as F
        except ImportError:  # pragma: no cover - defensive: pyspark is a soft dep
            raise ImportError("pyspark is required for SparkAdapter")

        # Databricks Serverless / Spark Connect returns a different DataFrame class.
        # Build a tuple of all available DataFrame types so isinstance works on both
        # classic and Serverless runtimes.
        _df_types = [DataFrame]
        try:  # pragma: no cover - Spark Connect only present on Databricks Serverless
            from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame

            _df_types.append(ConnectDataFrame)
        except ImportError:
            pass
        _df_types = tuple(_df_types)

        # Auto-convert a Python list/tuple of dicts to a Spark DataFrame.
        # This lets callers pass in-memory records (e.g. rows fetched from SQLite,
        # a list of dicts, Pandas-style .to_dict("records")) without having to
        # manually create a SparkSession first.
        if isinstance(df, (list, tuple)):  # pragma: no cover - requires live SparkSession
            from pyspark.sql import SparkSession

            _spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            df = _spark.createDataFrame(df)

        # Auto-convert Polars DataFrames to Spark DataFrames via Pandas
        elif (
            type(df).__name__ == "DataFrame" and "polars" in type(df).__module__
        ):  # pragma: no cover - requires Spark+Polars+Pandas
            from pyspark.sql import SparkSession

            # NOT via pandas: to_pandas() turns None into NaN, Spark then stores the STRING
            # "NaN" — a null error column became a non-null error and every valid row was
            # quarantined, and a null id failed its cast (found streaming to Spark, 2026-10-07).
            from lakelogic.core.processor import _polars_to_spark

            _spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            df = _polars_to_spark(_spark, df)

        elif not isinstance(df, _df_types):
            raise TypeError(f"Expected Spark DataFrame, got {type(df)}")

        # 1. Register Source and Links in Spark Session
        spark = df.sparkSession
        self._temp_src = f"lakelogic_src_{id(self)}"
        tbl_name = self.contract.dataset or self._temp_src
        df.createOrReplaceTempView(tbl_name)
        df.createOrReplaceTempView(self._temp_src)
        self._register_links(spark)

        # 0. Apply pre-processing (renames, filters, deduplication)
        df = self._apply_pre_transformations(df)

        # 0.5 Apply schema enforcement
        df, schema_errors = self._apply_schema(df)
        df.createOrReplaceTempView(tbl_name)

        # 2. Evaluate Row-Level Rules (pre-phase — before transforms)
        row_rules = self.get_row_rules()
        pre_rules = [r for r in row_rules if getattr(r, "phase", "pre").lower() != "post"]
        post_rules = [r for r in row_rules if getattr(r, "phase", "pre").lower() == "post"]

        error_exprs = []
        category_exprs = []

        if schema_errors:
            error_exprs.extend([F.lit(err) for err in schema_errors])
            category_exprs.extend([F.lit("schema") for _ in schema_errors])

        for type_err_col in getattr(self, "_type_err_cols", []):
            error_exprs.append(F.col(type_err_col))
            category_exprs.append(F.when(F.col(type_err_col).isNotNull(), F.lit("schema")).otherwise(F.lit(None)))

        df_eval = df
        internal_cols = []
        if pre_rules:
            rule_exprs = ["*"]
            for i, rule in enumerate(pre_rules):
                rule_exprs.append(f"CAST(({self._with_link_views(rule.sql)}) AS BOOLEAN) as _rule_{i}")
                internal_cols.append(f"_rule_{i}")

            df_eval = df.selectExpr(*rule_exprs)

            for i, rule in enumerate(pre_rules):
                col_name = f"_rule_{i}"
                error_msg = f"[pre] Rule failed: {plain_text(rule.name)} ({rule.sql})"
                cond = _not_true(col_name)
                error_exprs.append(F.when(cond, F.lit(error_msg)).otherwise(None))
                category_exprs.append(F.when(cond, F.lit(runtime_category(rule))).otherwise(None))

        error_array = F.array(*error_exprs) if error_exprs else F.array().cast("array<string>")
        category_array = F.array(*category_exprs) if category_exprs else F.array().cast("array<string>")

        # Ensure arrays are non-null to avoid NULL comparisons dropping all rows.
        # Use SQL expression instead of Python lambda to avoid UDF worker crash on Windows.
        df_with_errors = df_eval.withColumn(self.ERROR_COLUMN, error_array).withColumn(
            self.CATEGORY_COLUMN, category_array
        )
        df_with_errors = df_with_errors.withColumn(
            self.ERROR_COLUMN,
            F.expr(f"filter({self.ERROR_COLUMN}, x -> x IS NOT NULL)"),
        ).withColumn(
            self.CATEGORY_COLUMN,
            F.expr(f"filter({self.CATEGORY_COLUMN}, x -> x IS NOT NULL)"),
        )

        # 3. Split Good and Bad
        has_errors = F.size(F.col(self.ERROR_COLUMN)) > 0

        bad_df = (
            df_with_errors.filter(has_errors)
            .withColumn("quarantine_state", F.lit("active"))
            .withColumn("quarantine_reprocessed", F.lit(False))
        )

        type_errs = getattr(self, "_type_err_cols", [])
        drop_cols = [self.ERROR_COLUMN, self.CATEGORY_COLUMN] + internal_cols + type_errs
        good_df = df_with_errors.filter(~has_errors).drop(*drop_cols)
        bad_df = bad_df.drop(*internal_cols).drop(*type_errs)

        # 4. Apply Dataset-Level (Aggregate) Checks
        self._run_dataset_rules(good_df)

        # 5. Apply Transformations to Good Data
        if self.contract.transformations:
            good_df = self._apply_post_transformations(good_df)

        # 6. Evaluate post-phase rules (after transforms — can reference derived columns)
        if post_rules:
            post_rule_exprs = ["*"]
            post_internal = []
            for i, rule in enumerate(post_rules):
                col_id = f"_post_rule_{i}"
                post_rule_exprs.append(f"CAST(({self._with_link_views(rule.sql)}) AS BOOLEAN) as {col_id}")
                post_internal.append(col_id)

            good_eval = good_df.selectExpr(*post_rule_exprs)

            post_error_exprs = []
            post_cat_exprs = []
            for i, rule in enumerate(post_rules):
                col_id = f"_post_rule_{i}"
                error_msg = f"[post] Rule failed: {plain_text(rule.name)} ({rule.sql})"
                cond = _not_true(col_id)
                post_error_exprs.append(F.when(cond, F.lit(error_msg)).otherwise(None))
                post_cat_exprs.append(F.when(cond, F.lit(runtime_category(rule))).otherwise(None))

            post_err_array = F.array(*post_error_exprs)
            post_cat_array = F.array(*post_cat_exprs)
            good_eval = good_eval.withColumn(self.ERROR_COLUMN, post_err_array).withColumn(
                self.CATEGORY_COLUMN, post_cat_array
            )
            good_eval = good_eval.withColumn(
                self.ERROR_COLUMN,
                F.expr(f"filter({self.ERROR_COLUMN}, x -> x IS NOT NULL)"),
            ).withColumn(
                self.CATEGORY_COLUMN,
                F.expr(f"filter({self.CATEGORY_COLUMN}, x -> x IS NOT NULL)"),
            )

            post_has_errors = F.size(F.col(self.ERROR_COLUMN)) > 0

            post_bad = (
                good_eval.filter(post_has_errors)
                .withColumn("quarantine_state", F.lit("active"))
                .withColumn("quarantine_reprocessed", F.lit(False))
            )
            # Union new bad rows with existing bad_df
            if bad_df is not None:
                # Use native unionByName which natively handles missing columns in Spark 3.1+
                # This avoids building a deeply nested Catalyst projection plan.
                bad_df = bad_df.unionByName(post_bad, allowMissingColumns=True)
            else:
                bad_df = post_bad

            good_df = good_eval.filter(~post_has_errors).drop(
                *([self.ERROR_COLUMN, self.CATEGORY_COLUMN] + post_internal)
            )

        include_errors = True
        if self.contract.quarantine:
            include_errors = self.contract.quarantine.include_error_reason

        if not include_errors:
            bad_df = bad_df.drop(self.ERROR_COLUMN, self.CATEGORY_COLUMN)

        return good_df, bad_df

    def _run_dataset_rules(self, df: Any):
        """
        Execute dataset-level quality rules.

        Args:
            df: Spark DataFrame of good records.
        """
        rules = self.get_dataset_rules()
        if not rules:
            return

        tbl_name = self.contract.dataset or getattr(self, "_temp_src", "source")
        df.createOrReplaceTempView(tbl_name)
        spark = df.sparkSession

        # SCD2 columns (surrogate key, effective_from/to, is_current, version) are written by
        # the materializer AFTER this runs. Polars and DuckDB defer a rule over one of them;
        # Spark evaluated it against a frame that does not have the column yet and recorded
        # a failure, so the same contract was healthy locally and Degraded on Databricks.
        deferred_cols = self._scd2_injected_columns()

        for rule in rules:
            target = self._rule_targets_deferred_column(rule, deferred_cols)
            if target:
                logger.info(
                    f"Quality Check (Spark): {rule.name} | DEFERRED — '{target}' is injected by the "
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
                # Same placeholders as the Polars and DuckDB engines: `{dataset}` / `{source}`
                # were sent to Spark verbatim (PARSE_SYNTAX_ERROR at '{'), then bare `source`.
                sql_str = rule.sql.replace("{dataset}", tbl_name).replace("{source}", tbl_name)
                sql_str = replace_source_table(sql_str, tbl_name)
                res = spark.sql(sql_str).collect()
                val = res[0][0]

                passed, expected = dataset_rule_verdict(
                    rule,
                    val,
                    lambda: null_means_no_rows(sql_str, lambda q: spark.sql(q).collect()[0][0], dialect="spark"),
                )

                status = "PASS" if passed else "FAIL"
                logger.info(f"Quality Check (Spark): {rule.name} | Result: {val} {expected} | Status: {status}")
                self.dataset_rule_results.append(
                    {
                        "name": rule.name,
                        "value": f"{val} {expected}".strip(),
                        "passed": passed,
                        "description": rule.description,
                    }
                )
            except Exception as e:
                # Recorded as a FAILED result, not only logged: a rule that could not run was
                # missing from the results and read as "passed" downstream.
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

    # OLC cast name -> Spark SQL type. Previously inline and missing decimal, date,
    # timestamp and datetime — and an unmapped cast silently fell back to "string",
    # so a column declared `cast: decimal` arrived as text and nothing said so.
    _SPARK_CAST_TYPES = _types.as_cast_map("spark")

    @staticmethod
    def _json_path_for_spark(path: str) -> str:
        """Rewrite a quoted JSON path key into the bracket form Spark understands.

        ``get_json_object`` does not accept ``$."my key"``: it returns NULL and
        reports nothing, so a key containing a space was indistinguishable from a
        key that was absent — silently empty data, the worst of the three engines'
        behaviours. Spark does accept ``$['my key']``, so translate rather than
        leaving the user with a column that is quietly always NULL.
        """
        import re as _re

        return _re.sub(r"\.\"([^\"]+)\"", lambda m: f"['{m.group(1)}']", str(path))

    def _apply_json_extract(self, current_df: Any, cfg: Any) -> Any:
        """Project a JSON path into a column. Shared by the pre and post passes.

        This lived only in the post pass, so a ``phase: pre`` json_extract was
        dropped in silence — the column arrived NULL and pre-phase rules then failed
        on data that was never extracted.

        ``try_cast`` rather than ``cast``: Spark's ANSI cast ABORTS the whole run on
        one value that does not fit the declared type. For a document source landing
        into bronze, one bad field in a million records would destroy the batch.
        """
        from pyspark.sql import functions as F

        extracted = F.get_json_object(F.col(cfg.source), self._json_path_for_spark(cfg.path))

        if cfg.cast:
            key = str(cfg.cast).lower()
            spark_type = self._SPARK_CAST_TYPES.get(key)
            if spark_type is None:
                # Never silently downgrade to string — say which cast was not applied.
                raise NotImplementedError(
                    f"json_extract cast '{cfg.cast}' is not supported on the Spark engine. "
                    f"Supported: {sorted(set(self._SPARK_CAST_TYPES))}. Refusing rather "
                    "than storing the raw string under a column declared as "
                    f"'{cfg.cast}'."
                )
            # The SQL try_cast (Spark >= 3.2), not Column.try_cast (Spark >= 4.0 only). On Spark 3
            # `extracted.try_cast` does not raise AttributeError — Column.__getattr__ returns a
            # struct-field Column — so the old try/except called a Column and every json_extract
            # with a cast failed with "'Column' object is not callable" (found 2026-10-07).
            # The path stays in the column API (never inside SQL text: a quoted key such as
            # `$."my key"` broke the SQL string); only a temporary column name is cast in SQL.
            tmp = "__lakelogic_json_extract"
            return (
                current_df.withColumn(tmp, extracted)
                .withColumn(cfg.field, F.expr(f"try_cast(`{tmp}` as {spark_type})"))
                .drop(tmp)
            )

        return current_df.withColumn(cfg.field, extracted)

    @staticmethod
    def _one_column_per_name(df: Any) -> Any:
        """A SQL step that computed a column its input already had leaves two columns with one
        name, and the next reference fails AMBIGUOUS_REFERENCE. Keep the last (the computed
        one), with a warning: the rule every engine follows (core.sql_source)."""
        cols = list(df.columns)
        if len(cols) == len(set(cols)):
            return df
        from pyspark.sql import functions as F

        from lakelogic.core.sql_source import last_wins_order, warn_shadowed

        warn_shadowed({c for c in cols if cols.count(c) > 1})
        tmp = [f"__ll_col_{i}" for i in range(len(cols))]
        positional = df.toDF(*tmp)
        return positional.select(*[F.col(tmp[i]).alias(cols[i]) for i in last_wins_order(cols)])

    def _step_view(self, df: Any) -> str:
        """A view name for ``df`` that NO later step overwrites.

        Spark Connect (Databricks serverless) resolves a view by NAME when the plan is analysed,
        which is after the loop has re-registered ``source`` as the step's own OUTPUT. A step that
        read ``lakelogic_src_<id>`` therefore read itself: a gold fact's `FROM source r` saw its
        own result columns (`r.driver_sk`, `r.cancellation_fee_amount`) and failed (live,
        2026-09-29). Each step reads a name used once.
        """
        self._step_n = getattr(self, "_step_n", 0) + 1
        name = f"{self._temp_src}_s{self._step_n}"
        df.createOrReplaceTempView(name)
        return name

    def _apply_pre_transformations(self, df: Any) -> Any:
        """
        Apply pre-processing transformations (rename, filter, deduplicate, and cleanup helpers).

        Args:
            df: Spark DataFrame.

        Returns:
            Transformed Spark DataFrame.
        """
        from pyspark.sql import Window
        from pyspark.sql import functions as F
        from pyspark.sql import types as T

        current_df = df
        existing = set(current_df.columns)
        self.dedup_blank_keys = None
        self.dedup_superseded = []
        for trans in self.contract.transformations:
            trans_phase = (trans.phase or "post").lower()

            # ── Execute Transformation ────────────────────────────────────────
            if trans.sql and trans_phase == "pre":
                logger.debug(f"Pre-Transform [SQL]: {trans.sql}")
                current_df.createOrReplaceTempView(self._temp_src)

                sql_str = self._with_link_views(replace_source_table(trans.sql, self._step_view(current_df)))
                current_df = self._one_column_per_name(current_df.sparkSession.sql(sql_str))
                existing = set(current_df.columns)

            elif trans.derive and trans_phase == "pre":
                logger.debug(f"Pre-Transform [Derive]: {trans.derive.field}")
                _derive_expr = self._transpile_derive_sql(trans.derive)
                current_df = current_df.withColumn(trans.derive.field, F.expr(_derive_expr))
                existing = set(current_df.columns)

            elif trans.pivot and trans_phase == "pre":
                pivot_sql = self._build_pivot_sql(trans.pivot, source_table=self._step_view(current_df))
                if pivot_sql:
                    logger.debug(f"Pre-Transform [Pivot]: {pivot_sql}")
                    current_df.createOrReplaceTempView(self._temp_src)
                    if self.contract.dataset:
                        current_df.createOrReplaceTempView(self.contract.dataset)
                    current_df = current_df.sparkSession.sql(pivot_sql)
                    existing = set(current_df.columns)
                continue

            if getattr(trans, "rollup", None) and trans_phase == "pre":
                rollup_sql = self._build_rollup_sql(
                    trans.rollup, source_table=self._step_view(current_df), source_columns=current_df.columns
                )
                logger.debug(f"Pre-Transform [Rollup]: {rollup_sql}")
                current_df = current_df.sparkSession.sql(rollup_sql)
                existing = set(current_df.columns)
                continue

            if trans.unpivot and trans_phase == "pre":
                unpivot_sql = self._build_unpivot_sql(trans.unpivot, source_table=self._step_view(current_df))
                if unpivot_sql:
                    logger.debug(f"Pre-Transform [Unpivot]: {unpivot_sql}")
                    current_df.createOrReplaceTempView(self._temp_src)
                    if self.contract.dataset:
                        current_df.createOrReplaceTempView(self.contract.dataset)
                    current_df = current_df.sparkSession.sql(unpivot_sql)
                    existing = set(current_df.columns)
                continue

            # JSON extract in the PRE phase. This branch did not exist, so a
            # `phase: pre` json_extract was dropped silently: the declared column
            # arrived NULL and pre-phase rules quarantined rows for failing a check
            # on data that had never been extracted.
            if getattr(trans, "json_extract", None) and trans_phase == "pre":
                cfg = trans.json_extract
                logger.debug(f"Pre-Transform [JSONExtract]: {cfg.source} {cfg.path} -> {cfg.field}")
                current_df = self._apply_json_extract(current_df, cfg)
                existing = set(current_df.columns)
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
                    current_df = current_df.withColumnRenamed(from_col, to_col)
                    existing.remove(from_col)
                    existing.add(to_col)
            elif trans.select:
                logger.debug(f"Pre-Transform [Select]: {trans.select.columns}")
                current_df = current_df.select(*trans.select.columns)
                existing = set(current_df.columns)
            elif trans.drop:
                logger.debug(f"Pre-Transform [Drop]: {trans.drop.columns}")
                current_df = current_df.drop(*trans.drop.columns)
                existing = set(current_df.columns)
            elif trans.cast:
                logger.debug(f"Pre-Transform [Cast]: {list(trans.cast.columns.keys())}")
                for col, dtype_name in trans.cast.columns.items():
                    if col not in current_df.columns:
                        continue
                    spark_type = self._to_spark_type(dtype_name) or dtype_name
                    current_df = current_df.withColumn(col, F.col(col).cast(spark_type))
                existing = set(current_df.columns)
            elif trans.trim:
                logger.debug(f"Pre-Transform [Trim]: {trans.trim.fields}")
                for col in trans.trim.fields:
                    if col not in current_df.columns:
                        continue
                    if trans.trim.side == "left":
                        current_df = current_df.withColumn(col, F.ltrim(F.col(col)))
                    elif trans.trim.side == "right":
                        current_df = current_df.withColumn(col, F.rtrim(F.col(col)))
                    else:
                        current_df = current_df.withColumn(col, F.trim(F.col(col)))
                existing = set(current_df.columns)
            elif trans.lower:
                logger.debug(f"Pre-Transform [Lower]: {trans.lower.fields}")
                for col in trans.lower.fields:
                    if col not in current_df.columns:
                        continue
                    current_df = current_df.withColumn(col, F.lower(F.col(col)))
                existing = set(current_df.columns)
            elif trans.upper:
                logger.debug(f"Pre-Transform [Upper]: {trans.upper.fields}")
                for col in trans.upper.fields:
                    if col not in current_df.columns:
                        continue
                    current_df = current_df.withColumn(col, F.upper(F.col(col)))
                existing = set(current_df.columns)
            elif trans.coalesce:
                sources = trans.coalesce.sources or []
                if not sources:
                    sources = [trans.coalesce.field]
                exprs = [F.col(col) for col in sources if col in current_df.columns]
                if trans.coalesce.default is not None:
                    exprs.append(F.lit(trans.coalesce.default))
                if exprs:
                    output = trans.coalesce.output or trans.coalesce.field
                    logger.debug(f"Pre-Transform [Coalesce]: {output}")
                    current_df = current_df.withColumn(output, F.coalesce(*exprs))
                    existing = set(current_df.columns)
            elif trans.split:
                output = trans.split.output or trans.split.field
                if trans.split.field in current_df.columns:
                    logger.debug(f"Pre-Transform [Split]: {trans.split.field} -> {output}")
                    # to_json gives a compact JSON array string, matching the DuckDB
                    # (to_json) and Polars (compact json.dumps) engines.
                    current_df = current_df.withColumn(
                        output, F.to_json(F.split(F.col(trans.split.field), re.escape(trans.split.delimiter)))
                    )
                    existing = set(current_df.columns)
            elif trans.explode:
                output = trans.explode.output or trans.explode.field
                if trans.explode.field in current_df.columns:
                    logger.debug(f"Pre-Transform [Explode]: {trans.explode.field} -> {output}")
                    src = F.col(trans.explode.field)
                    if dict(getattr(current_df, "dtypes", None) or []).get(trans.explode.field) == "string":
                        # A JSON-text array (nested JSON/XML/Avro after flatten_nested, or `split`
                        # output): one row per element — objects stay JSON text, as on Polars/DuckDB.
                        src = F.from_json(src, "array<string>")
                    # explode_OUTER: an empty or null list keeps its row (one null element), as on
                    # Polars and DuckDB. Plain explode dropped it — an order with no items vanished
                    # instead of being quarantined (found 2026-10-07).
                    current_df = current_df.withColumn(output, F.explode_outer(src))
                    existing = set(current_df.columns)
            elif trans.map_values:
                field = trans.map_values.field
                mapping = trans.map_values.mapping or {}
                if field in current_df.columns and mapping:
                    logger.debug(f"Pre-Transform [Map Values]: {field}")
                    expr = None
                    for key, value in mapping.items():
                        cond = F.col(field) == F.lit(key)
                        expr = F.when(cond, F.lit(value)) if expr is None else expr.when(cond, F.lit(value))
                    if expr is not None:
                        default_val = trans.map_values.default
                        expr = expr.otherwise(F.lit(default_val) if default_val is not None else F.col(field))
                        output = trans.map_values.output or field
                        current_df = current_df.withColumn(output, expr)
                        existing = set(current_df.columns)
            elif trans.filter:
                logger.debug(f"Pre-Transform [Filter]: {trans.filter.sql}")
                current_df = current_df.filter(trans.filter.sql)
            elif trans.deduplicate or getattr(trans, "deduplicate_by_latest", None):
                dd = self._resolve_deduplicate(trans)  # handles `deduplicate` + `deduplicate_by_latest`
                if dd:
                    logger.debug(f"Pre-Transform [Deduplicate]: {dd.on}")
                    # Nested/binary columns are not orderable in Spark, so they sit
                    # out the tie-break; the scalar columns still make it stable.
                    try:
                        _sortable = [
                            f.name
                            for f in current_df.schema.fields
                            if not isinstance(f.dataType, (T.ArrayType, T.StructType, T.MapType, T.BinaryType))
                        ]
                    except AttributeError:
                        _sortable = list(getattr(current_df, "columns", []) or [])
                    sort_by, order = self._dedup_order(dd, _sortable)
                    # A blank key (any key column null) is never a duplicate of another
                    # blank key: those rows skip the grouping and pass through.
                    # `blank_keys` decides their fate as a row rule
                    # (base._blank_dedup_key_rules). One extra count() so the run
                    # report can say how many there were.
                    _blank = None
                    for _k in dd.on:
                        _c = F.col(_k).isNull()
                        _blank = _c if _blank is None else (_blank | _c)
                    _blank_df = current_df.filter(_blank)
                    _keyed_df = current_df.filter(~_blank)
                    try:
                        _n_blank = _blank_df.count()
                    except Exception:
                        _n_blank = None
                    self._record_blank_dedup_keys(_n_blank, dd)
                    if sort_by:
                        w = Window.partitionBy(*dd.on)
                        order_cols = [F.col(col).desc() if order == "desc" else F.col(col).asc() for col in sort_by]
                        w = w.orderBy(*order_cols)
                        if self._keeps_superseded(dd):
                            _by = [
                                F.concat(
                                    F.lit(f"{c}="),
                                    F.coalesce(F.first(F.col(c)).over(w).cast("string"), F.lit("null")),
                                )
                                for c in (dd.sort_by or [])
                            ]
                            self._record_superseded(
                                _keyed_df.withColumn(self.SUPERSEDED_RANK_COLUMN, F.row_number().over(w))
                                .withColumn(
                                    self.SUPERSEDED_BY_COLUMN,
                                    F.concat_ws("; ", *_by) if _by else F.lit(None).cast("string"),
                                )
                                .filter(F.col(self.SUPERSEDED_RANK_COLUMN) > 1)
                                .withColumn(self.SUPERSEDED_AT_COLUMN, F.current_timestamp())
                            )
                        _keyed_df = (
                            _keyed_df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
                        )
                    else:
                        _keyed_df = _keyed_df.dropDuplicates(dd.on)
                    current_df = _keyed_df.unionByName(_blank_df)

            # ── Post-Step Sync ──────────────────────────────────────────────
            # Re-register the updated DataFrame as 'source' so that the NEXT
            # transformation phase (especially SQL-based ones) sees the new columns.
            current_df.createOrReplaceTempView(self._temp_src)
            if self.contract.dataset:
                current_df.createOrReplaceTempView(self.contract.dataset)

        return current_df

    # Contract type → Spark SQL cast type
    _CONTRACT_TO_SPARK_TYPE = _types.as_cast_map("spark")

    def _cast_to_contract_types(self, df: Any) -> Any:
        """Cast string columns to their contract-declared types.

        When the source is CSV (all columns arrive as StringType), Spark SQL
        functions like ``timestamp_micros()`` fail because they expect a
        typed input (e.g. LongType) rather than a string.

        This method inspects the DataFrame schema: if **every** column is
        ``StringType``, it casts each column whose contract type has a known
        Spark mapping (integer → INT, long → BIGINT, etc.).

        For typed sources (Parquet, Delta, JSON-with-schema) some columns
        will already be non-string, so this method becomes a no-op — existing
        typed DataFrames are never modified.
        """
        from pyspark.sql import functions as F
        from pyspark.sql.types import StringType

        if not self.contract.model or not self.contract.model.fields:
            return df

        # Quick check: is this an all-strings DataFrame?
        all_string = all(isinstance(f.dataType, StringType) for f in df.schema.fields)
        if not all_string:
            return df

        # Build a lookup: column_name → contract type
        field_types = {f.name: (f.type or "string").lower() for f in self.contract.model.fields}

        cast_count = 0
        current_df = df
        for col_name in current_df.columns:
            contract_type = field_types.get(col_name, "string")
            spark_type = self._CONTRACT_TO_SPARK_TYPE.get(contract_type)
            # This branch only runs when EVERY column is already StringType, so a
            # cast to STRING is a no-op that costs a withColumn per field. The map
            # used to omit string types entirely, which skipped them by accident;
            # now the registry knows every type, so skip them on purpose.
            if spark_type and _types.kind_of(contract_type) != _types.STRING:
                current_df = current_df.withColumn(col_name, F.col(col_name).cast(spark_type))
                cast_count += 1

        if cast_count:
            logger.debug(f"Auto-cast {cast_count} columns from StringType to contract types")

        return current_df

    def _apply_post_transformations(self, df: Any) -> Any:
        """
        Apply post-processing transformations (derive, lookup, join, SQL).

        Args:
            df: Spark DataFrame.

        Returns:
            Transformed Spark DataFrame.
        """
        # Auto-cast string columns to contract types before transforms
        current_df = self._cast_to_contract_types(df)

        for trans in self.contract.transformations:
            trans_phase = (trans.phase or "post").lower()
            if trans.sql and trans_phase != "pre":
                logger.debug(f"Post-Transform [SQL]: {trans.sql}")
                current_df.createOrReplaceTempView(self._temp_src)
                if self.contract.dataset:
                    current_df.createOrReplaceTempView(self.contract.dataset)
                import re

                sql_str = self._with_link_views(replace_source_table(trans.sql, self._step_view(current_df)))
                current_df = self._one_column_per_name(current_df.sparkSession.sql(sql_str))
                continue
            if trans.rollup and trans_phase != "pre":
                rollup_sql = self._build_rollup_sql(
                    trans.rollup, source_table=self._step_view(current_df), source_columns=current_df.columns
                )
                logger.debug(f"Post-Transform [Rollup]: {rollup_sql}")
                current_df.createOrReplaceTempView(self._temp_src)
                if self.contract.dataset:
                    current_df.createOrReplaceTempView(self.contract.dataset)
                current_df = current_df.sparkSession.sql(rollup_sql)
                continue

            if trans.pivot and trans_phase != "pre":
                pivot_sql = self._build_pivot_sql(trans.pivot, source_table=self._step_view(current_df))
                if pivot_sql:
                    logger.debug(f"Post-Transform [Pivot]: {pivot_sql}")
                    current_df.createOrReplaceTempView(self._temp_src)
                    if self.contract.dataset:
                        current_df.createOrReplaceTempView(self.contract.dataset)
                    current_df = current_df.sparkSession.sql(pivot_sql)
                continue

            if trans.unpivot and trans_phase != "pre":
                unpivot_sql = self._build_unpivot_sql(trans.unpivot, source_table=self._step_view(current_df))
                if unpivot_sql:
                    logger.debug(f"Post-Transform [Unpivot]: {unpivot_sql}")
                    current_df.createOrReplaceTempView(self._temp_src)
                    if self.contract.dataset:
                        current_df.createOrReplaceTempView(self.contract.dataset)
                    current_df = current_df.sparkSession.sql(unpivot_sql)
                continue

            if trans.derive:
                logger.debug(f"Post-Transform [Derive]: {trans.derive.field}")
                from pyspark.sql import functions as F

                _derive_expr = self._transpile_derive_sql(trans.derive)
                current_df = current_df.withColumn(trans.derive.field, F.expr(_derive_expr))
            elif trans.bucket:
                logger.debug(f"Post-Transform [Bucket]: {trans.bucket.field}")
                # For bucket, we use the existing _build_bucket_sql but extract the expression
                # Or just use the SQL approach if it's simpler, but Spark SQL doesn't have EXCLUDE.
                # Let's use withColumn + expr for safety.
                sql = self._build_bucket_sql(trans.bucket, source_table="temp_src")
                # Extract the CASE WHEN part from "SELECT *, (CASE...) AS field FROM temp_src"
                import re

                match = re.search(r"SELECT \*, \((.*)\) AS", sql, re.DOTALL)
                if match:
                    expr_str = match.group(1)
                    from pyspark.sql import functions as F

                    current_df = current_df.withColumn(trans.bucket.field, F.expr(expr_str))
            elif trans.date_diff:
                logger.debug(f"Post-Transform [DateDiff]: {trans.date_diff.field}")
                # Spark's DATEDIFF function is already handled in _build_date_diff_sql
                sql = self._build_date_diff_sql(trans.date_diff, source_table="temp_src")
                import re

                match = re.search(r"SELECT \*, \((.*)\) AS", sql, re.DOTALL)
                if match:
                    expr_str = match.group(1)
                    from pyspark.sql import functions as F

                    current_df = current_df.withColumn(trans.date_diff.field, F.expr(expr_str))
            elif trans.lookup:
                logger.debug(f"Post-Transform [Lookup]: {trans.lookup.field}")
                from pyspark.sql import functions as F

                ref_name = f"{trans.lookup.reference}_{id(self)}"
                ref_df = current_df.sparkSession.table(ref_name)
                if self._should_broadcast(trans.lookup.reference):
                    ref_df = F.broadcast(ref_df)

                # Alias DataFrames to avoid ambiguous columns
                src_df = current_df.alias("src")
                ref_df = ref_df.alias("ref")

                joined = src_df.join(
                    ref_df, F.col(f"src.{trans.lookup.on}") == F.col(f"ref.{trans.lookup.key}"), "left"
                )

                if getattr(trans.lookup, "default_value", None) is not None:
                    value_col = F.coalesce(F.col(f"ref.{trans.lookup.value}"), F.lit(trans.lookup.default_value))
                else:
                    value_col = F.col(f"ref.{trans.lookup.value}")

                current_df = joined.select("src.*", value_col.alias(trans.lookup.field))
            elif trans.join:
                logger.debug(f"Post-Transform [Join]: {trans.join.reference}")
                from pyspark.sql import functions as F

                ref_name = f"{trans.join.reference}_{id(self)}"
                ref_df = current_df.sparkSession.table(ref_name)
                if self._should_broadcast(trans.join.reference):
                    ref_df = F.broadcast(ref_df)

                src_df = current_df.alias("src")
                ref_df = ref_df.alias("ref")

                join_type = (trans.join.type or "left").lower()
                if join_type == "full":
                    join_type = "outer"

                joined = src_df.join(ref_df, F.col(f"src.{trans.join.on}") == F.col(f"ref.{trans.join.key}"), join_type)

                select_exprs = [F.col("src.*")]
                for field in trans.join.fields:
                    alias = f"{trans.join.prefix}{field}" if trans.join.prefix else field
                    default = trans.join.defaults.get(field) if trans.join.defaults else None
                    if default is not None:
                        col_expr = F.coalesce(F.col(f"ref.{field}"), F.lit(default))
                    else:
                        col_expr = F.col(f"ref.{field}")
                    select_exprs.append(col_expr.alias(alias))

                current_df = joined.select(*select_exprs)
            elif getattr(trans, "json_extract", None):
                cfg = trans.json_extract
                logger.debug(f"Post-Transform [JsonExtract]: {cfg.source} -> {cfg.field}")
                from pyspark.sql import functions as F

                current_df = self._apply_json_extract(current_df, cfg)
            elif getattr(trans, "date_range_explode", None):
                cfg = trans.date_range_explode
                logger.debug(f"Post-Transform [DateRangeExplode]: {cfg.start_col}..{cfg.end_col} => {cfg.output}")
                import re as _re

                from pyspark.sql import functions as F

                def _dp(c):  # tolerant of ISO + compact YYYYMMDD
                    iso = F.concat_ws(
                        "-", F.substring(F.col(c), 1, 4), F.substring(F.col(c), 5, 2), F.substring(F.col(c), 7, 2)
                    )
                    return F.to_date(F.when(F.col(c).rlike(r"^[0-9]{8}$"), iso).otherwise(F.col(c)))

                start_e = _dp(cfg.start_col)
                end_e = (
                    F.least(F.coalesce(_dp(cfg.end_col), F.current_date()), F.current_date())
                    if getattr(cfg, "end_col", None)
                    else F.current_date()
                )
                _intv = str(getattr(cfg, "interval", None) or "1d").strip().lower()
                _m = _re.match(r"(\d+)\s*([a-z]+)", _intv)
                _num = _m.group(1) if _m else "1"
                _unit = {
                    "d": "day",
                    "day": "day",
                    "days": "day",
                    "w": "week",
                    "week": "week",
                    "mo": "month",
                    "month": "month",
                }.get(_m.group(2) if _m else "d", "day")
                seq = F.sequence(start_e, end_e, F.expr(f"interval {_num} {_unit}"))
                current_df = current_df.withColumn(cfg.output, F.explode(seq))
            elif trans.filter and trans_phase != "pre":
                logger.debug(f"Post-Transform [Filter]: {trans.filter.sql}")
                current_df = current_df.filter(trans.filter.sql)
        return current_df

    def _should_broadcast(self, reference: str) -> bool:
        """
        Determine whether a lookup reference should be broadcast.

        Args:
            reference: Link name used in the transformation.

        Returns:
            True if the link is marked for broadcast.
        """
        for link in self.contract.links:
            if link.name == reference and getattr(link, "broadcast", False):
                return True
        return False

    def _with_link_views(self, sql: str) -> str:
        """``sql`` with each ``links:`` name replaced by the view this run registered it as.

        Reference data is registered per run (``<name>_<id>``) so two runs in one session cannot
        read each other's. SQL transforms were rewritten to those names; row rules were not, so
        a referential-integrity or lifecycle rule failed with TABLE_OR_VIEW_NOT_FOUND.
        """
        from lakelogic.core.sql_source import replace_table_name

        for link in self.contract.links or []:
            sql = replace_table_name(sql, link.name, f"{link.name}_{id(self)}")
        return sql

    def _register_links(self, spark) -> None:
        """
        Register linked reference datasets into Spark.

        Args:
            spark: SparkSession.
        """
        for link in self.contract.links:
            try:
                # A `table:` path IS a table link. Without this a link written as
                # `path: table:{catalog}.silver_x` (no `type`) went down the FILE branch, found no
                # file named `table:...`, and was skipped with a warning — its view never existed
                # and the query joining it failed with TABLE_OR_VIEW_NOT_FOUND (live, 2026-09-29).
                if (
                    link.table
                    or (link.type and link.type.lower() == "table")
                    or (link.path and str(link.path).startswith("table:"))
                ):
                    table_name = link.table or (
                        link.path[6:] if link.path and link.path.startswith("table:") else link.path
                    )
                    if not table_name:
                        logger.warning(f"Link '{link.name}' missing table name.")
                        continue
                    ref_df = spark.table(table_name)
                    if link.columns and not (getattr(link, "filter", None) or getattr(link, "query", None)):
                        available = set(ref_df.columns)
                        select_cols = [c for c in link.columns if c in available]
                        if select_cols:
                            ref_df = ref_df.select(*select_cols)
                    safe_link_name = f"{link.name}_{id(self)}"
                    ref_df.createOrReplaceTempView(safe_link_name)
                    continue

                if not link.path:
                    continue

                is_remote = link.path.startswith(("s3://", "gs://", "abfss://", "adl://", "https://"))
                if is_remote:
                    load_path = link.path
                    link_type = (link.type or "delta").lower()
                else:
                    # Link paths are STORAGE references — resolved by the
                    # registry, not anchored on the contract YAML directory.
                    # Same rule as materialization.py / quarantine.py.
                    path = Path(link.path)
                    if not path.exists():
                        logger.warning(f"Link file not found: {path}")
                        continue
                    load_path = path.as_posix()
                    link_type = (link.type or "").lower()
                    if not link_type:  # pragma: no cover
                        if path.suffix.lower() == ".parquet":
                            link_type = "parquet"
                        elif path.suffix.lower() == ".csv":
                            link_type = "csv"
                        elif path.is_dir() and (path / "_delta_log").exists():
                            link_type = "delta"
                        else:
                            link_type = "parquet"

                if link_type == "delta":
                    ref_df = spark.read.format("delta").load(load_path)
                elif link_type == "parquet":
                    ref_df = spark.read.parquet(load_path)
                elif link_type == "csv":
                    ref_df = spark.read.option("header", "true").csv(load_path)
                else:
                    logger.warning(f"Unsupported or unknown link format for {link.name}: {link_type}")
                    continue

                # Column projection — only keep specified columns. Deferred to the
                # post-pass when filter/query is present (predicate may reference
                # not-yet-projected columns).
                if link.columns and not (getattr(link, "filter", None) or getattr(link, "query", None)):
                    available = set(ref_df.columns)
                    select_cols = [c for c in link.columns if c in available]
                    if select_cols:
                        ref_df = ref_df.select(*select_cols)
                        logger.debug(f"Link '{link.name}' projected to {len(select_cols)} columns")

                safe_link_name = f"{link.name}_{id(self)}"
                ref_df.createOrReplaceTempView(safe_link_name)
            except Exception as e:
                logger.warning(f"Could not register link {link.name}: {e}")

        # Post-pass: load-time row subsetting for links declaring a portable
        # `filter` (WHERE) or an engine-specific `query` escape hatch. Applies
        # after every registration branch. ``{link}`` in a query refers to the
        # just-registered dataset.
        for link in self.contract.links:
            _flt = getattr(link, "filter", None)
            _qry = getattr(link, "query", None)
            if not (_flt or _qry):
                continue
            safe_link_name = f"{link.name}_{id(self)}"
            try:
                _sql = (
                    _qry.replace("{link}", safe_link_name) if _qry else f"SELECT * FROM {safe_link_name} WHERE {_flt}"
                )
                _sub = spark.sql(_sql)
                # Apply the deferred column projection now (after the predicate).
                if link.columns:
                    _keep = [c for c in link.columns if c in set(_sub.columns)]
                    if _keep:
                        _sub = _sub.select(*_keep)
                _sub.createOrReplaceTempView(safe_link_name)
                logger.debug(f"Link '{link.name}' subset via {'query' if _qry else 'filter'}")
            except Exception as e:
                logger.warning(f"Could not apply link subset for '{link.name}': {e}")

    def _to_spark_type(self, type_name: str) -> str:
        """
        Map contract type names to Spark SQL types.

        Args:
            type_name: Logical type name from contract.

        Returns:
            Spark SQL type string.
        """
        type_name = (type_name or "").lower().strip()

        # If the type looks like a complex DDL string (struct<...>, array<...>, etc.),
        # return it as-is so Spark can parse it natively.
        if type_name.startswith(("struct<", "array<", "map<")):
            return type_name

        # One registry, shared with core/ddl — so the type this casts to and the
        # type the column was CREATEd as cannot disagree. Returns None for an
        # unknown type, which callers already handle by falling back to the raw
        # name; the registry itself raises for unknown types, so swallow that here
        # rather than change this helper's contract.
        # `decimal(p,s)` casts to its own width (try_cast -> NULL -> row quarantine on
        # overflow), as the Polars and DuckDB engines do; it used to be left uncast.
        import re as _re

        _dec = _re.match(r"^(?:decimal|numeric)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)$", type_name)
        if _dec:
            return f"decimal({int(_dec.group(1))},{int(_dec.group(2) or 0)})"
        if not _types.is_known(type_name):
            return None
        return _types.cast_type(type_name, "spark").lower()

    def _apply_schema(self, df: Any) -> Tuple[Any, List[str]]:
        """
        Apply schema casts, missing columns, and unknown field handling.

        Args:
            df: Spark DataFrame.

        Returns:
            Tuple of (Spark DataFrame, schema_errors).
        """
        from pyspark.sql import functions as F

        if not self.contract.model or not self.contract.model.fields:
            if self.contract.server and self.contract.server.cast_to_string:
                for col in df.columns:
                    if not self._keeps_its_type(col):
                        df = df.withColumn(col, F.col(col).cast("string"))
            return df, []

        expected_fields = [f.name for f in self.contract.model.fields]
        existing = set(df.columns)
        expected = set(expected_fields)
        missing = expected - existing
        unknown = existing - expected - {"__type_err__record"}  # reader scratch, see below
        system_cols = {c for c in unknown if c.startswith("_lakelogic_") or c in CARRIED_MARKERS}
        unknown = unknown - system_cols - self._lineage_columns()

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

        select_exprs = []
        self._type_err_cols = []
        # A record the READER rejected (fixed-width record length) quarantines like a failed cast.
        if "__type_err__record" in existing:
            self._type_err_cols.append("__type_err__record")
            select_exprs.append(F.col("__type_err__record"))
        for field in self.contract.model.fields:
            if field.name in existing:
                col_expr = F.col(field.name)
            else:
                col_expr = F.lit(None)

            spark_type = "string" if cast_to_string else self._to_spark_type(field.type)

            # Nested (struct/array/map) -> string must serialise to JSON, not to
            # Spark's display form. A plain cast renders a struct POSITIONALLY
            # ('{1, x}') — field names discarded, string members unquoted — which is
            # neither valid JSON nor round-trippable. to_json() preserves the keys.
            if spark_type == "string" and field.name in existing:
                _dtype = dict(df.dtypes).get(field.name, "")
                if _dtype.startswith(("struct<", "array<", "map<")):
                    select_exprs.append(F.to_json(F.col(field.name)).alias(field.name))
                    continue

            if spark_type:
                if field.name in existing and not cast_to_string:
                    err_col = f"__type_err_{field.name}"
                    self._type_err_cols.append(err_col)
                    # Same words as the Polars and DuckDB engines for a decimal that overflows.
                    msg = (
                        f"Type Mismatch: {field.name} exceeds {field.type} or is not a number"
                        if str(field.type or "").strip().lower().startswith(("decimal(", "numeric("))
                        else f"Type Mismatch: {field.name} cannot be cast to {field.type}"
                    )
                    # Use try_cast to return NULL on failure instead of crashing under ANSI strict mode
                    cast_expr = F.expr(f"try_cast(`{field.name}` as {spark_type})")
                    select_exprs.append(
                        F.when(col_expr.isNotNull() & cast_expr.isNull(), F.lit(msg))
                        .otherwise(F.lit(None))
                        .alias(err_col)
                    )
                # Apply the safe cast to the final column as well
                col_expr = (
                    F.expr(f"try_cast(`{field.name}` as {spark_type})")
                    if field.name in existing
                    else col_expr.cast(spark_type)
                )

            select_exprs.append(col_expr.alias(field.name))

        if policy in ["allow", "quarantine"] and unknown:
            if cast_to_string:
                select_exprs.extend([F.col(c).cast("string") for c in sorted(unknown)])
            else:
                select_exprs.extend([F.col(c) for c in sorted(unknown)])
        # Spark rebuilds the frame from the model, so a carried marker is selected explicitly.
        select_exprs.extend([F.col(c) for c in CARRIED_MARKERS if c in existing])
        # So is the extraction's lineage — model, provider, tokens, cost, latency, prompt hash,
        # confidence. Polars keeps these on every row; this select dropped them, so a Spark
        # bronze table could not say what reading its documents cost (2026-11-04).
        select_exprs.extend([F.col(c) for c in sorted(system_cols) if _is_extraction_lineage(c)])

        df = df.select(*select_exprs)

        # ── Detect downstream reshaping so we don't false-positive here ──────
        # When a contract's model describes the OUTPUT of a later step (a post-
        # phase transform, or a materialization strategy that injects columns),
        # the model fields are legitimately absent from the raw source at THIS
        # stage (post-transforms + materialization run AFTER schema enforcement).
        # Enforcing missing/unknown here would quarantine every row. Covers:
        #   • post-phase transforms: sql, rollup, pivot, unpivot, derive
        #   • SCD2 materialization (injects surrogate key / effective_from-to /
        #     is_current / version columns after this stage)
        _has_post_sql = False
        if self.contract.transformations:
            for _t in self.contract.transformations:
                _phase = (getattr(_t, "phase", None) or "post").lower()
                if _phase == "post" and (
                    getattr(_t, "sql", None)
                    or getattr(_t, "rollup", None)
                    or getattr(_t, "pivot", None)
                    or getattr(_t, "unpivot", None)
                    or getattr(_t, "derive", None)
                ):
                    _has_post_sql = True
                    break
        if not _has_post_sql:
            _mat = getattr(self.contract, "materialization", None)
            if str(getattr(_mat, "strategy", "") or "").lower() == "scd2":
                _has_post_sql = True

        schema_errors = []
        # Materializer-injected columns (SCD2 mechanics, SCD1 surrogate key) are not missing.
        missing = set(missing) - self._scd2_injected_columns()
        if evolution == "strict" and missing and not _has_post_sql:
            schema_errors.append(f"Missing fields: {', '.join(sorted(missing))}")
        if policy == "quarantine" and unknown and not _has_post_sql:
            schema_errors.append(f"Unknown fields present: {', '.join(sorted(unknown))}")

        self.schema_drift = {
            "missing_fields": sorted(missing),
            "unknown_fields": sorted(unknown),
            "policy": policy,
            "evolution": evolution or "",
        }

        return df, schema_errors
