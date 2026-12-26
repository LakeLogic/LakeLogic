"""Check a table against its contract's rules, without running a pipeline (#570).

A scheduled check of the agreed rules — from the platform on a schedule, or from the client's
own orchestrator — that answers "does the data meet the rules right now?" and reports it in
the SAME per-rule record a pipeline run sends (``run_log.build_rule_results``), so one history
holds both.

How a row rule is judged: a row FAILS a rule when the rule's SQL is not true for it — false OR
null — exactly as the pipeline's rule filter keeps only rows where it is true. All row rules
run in ONE aggregate query; if that query fails (one bad rule breaks it), each rule is retried
alone, and a rule that still cannot run reads ``not_evaluated`` (never passed).

Dataset rules are whole-table queries written for the pipeline's engine; they are reported
``not_evaluated`` here rather than guessed at.

Counts only: no value leaves the table.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional

from lakelogic.core import changes, quality_standard, shared_definitions
from lakelogic.core.changes import FULL_EVERY_DAYS
from lakelogic.core.run_log import MEASUREMENT_VERSION, build_rule_results, rules_fingerprint
from lakelogic.engines.duckdb_version import first_row

#: What a check row is tagged as when it reaches the platform: a check, not a pipeline run.
RECORD_TYPE = "quality_check"
ENGINE = "quality_check"


def _once(rules: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """An IDENTICAL repeat of a rule (same name and definition, e.g. a not-null rule written out
    beside the field's own ``required``) is one rule: checked and reported once, not twice."""
    seen, out = set(), []
    for r in rules:
        key = json.dumps(r, sort_keys=True, default=str)  # the WHOLE rule: shorthand forms have no sql
        if key not in seen:
            seen.add(key)
            out.append(r)
    return out


def _row_rules(contract: Dict[str, Any]) -> List[Dict[str, Any]]:
    q = (contract or {}).get("quality") or {}
    return _once([r for r in (q.get("row_rules") or []) if isinstance(r, dict) and r.get("name") and r.get("sql")])


def _dataset_rules(contract: Dict[str, Any]) -> List[Dict[str, Any]]:
    q = (contract or {}).get("quality") or {}
    return _once([r for r in (q.get("dataset_rules") or []) if isinstance(r, dict)])


_TABLE = "__lakelogic_checked_table__"


def _expand_dataset(rule: Dict[str, Any]) -> Any:
    """One dataset rule as the engines run it (``QualityRule``: one scalar SQL + its bound),
    through the SAME expansion the pipeline uses (``EngineAdapter._expand_dataset_rule``), so
    ``unique`` / ``null_ratio`` / ``row_count_between`` mean here what they mean in a run.
    None: a form the expansion does not know (left not evaluated, never passed)."""
    from types import SimpleNamespace

    from lakelogic.core.models import Quality
    from lakelogic.engines.base import EngineAdapter

    try:
        spec = Quality(dataset_rules=[rule]).dataset_rules[0]
        shim = SimpleNamespace(contract=SimpleNamespace(dataset=_TABLE), _quote_ident=lambda n: n)
        return EngineAdapter._expand_dataset_rule(shim, spec)
    except Exception:  # noqa: BLE001
        return None


def _on_table(sql: str, contract: Dict[str, Any], table: str) -> str:
    """A whole-table rule's SQL on the table being checked. A written rule says ``FROM repairs``, the
    contract's own name for its table; the checked one is ``catalog.schema.repairs``, or a folder's view."""
    sql = sql.replace(_TABLE, table)
    # ``source`` is every contract's name for the rows being checked, as in a run.
    for own in (*shared_definitions.own_names(contract), "source"):
        sql = re.sub(
            rf"\b(FROM|JOIN)(\s+)([`\"]?){re.escape(own)}\3(?![\w.`\"])",
            lambda m: m.group(1) + m.group(2) + table,
            sql,
            flags=re.IGNORECASE,
        )
    return sql


def _bound_passed(rule: Any, value: Any) -> Optional[bool]:
    if value is None:
        return None
    from lakelogic.engines.base import dataset_rule_verdict

    if not isinstance(value, (bool, int, float)):
        value = value.item() if hasattr(value, "item") else float(value)
    if not isinstance(value, bool) and not any(
        getattr(rule, k, None) is not None for k in ("must_be_less_than", "must_be_greater_than", "must_be_between")
    ):
        return None  # a number and no limit: nothing was judged
    return dataset_rule_verdict(rule, value)[0]


def _check_dataset_rules(
    executor: Any,
    table: str,
    contract: Dict[str, Any],
    rows_checked: Optional[int],
    errors: List[Dict[str, str]],
    skip: Any = (),
) -> List[Dict[str, Any]]:
    """Each dataset rule's own verdict. A rule that cannot be expanded or run is
    ``not_evaluated`` (with its error), never passed."""
    out = []
    for i, raw in enumerate(_dataset_rules(contract)):
        rule = _expand_dataset(raw)
        name = getattr(rule, "name", None) or raw.get("name") or f"dataset_rule_{i + 1}"
        entry = {
            "name": name,
            "kind": "dataset",
            "category": getattr(rule, "category", None) or raw.get("category"),
            "status": "not_evaluated",
            "failed_rows": None,
            "rows_evaluated": None,
        }
        if rule is not None and rule.sql and name not in skip:
            try:
                row = executor.aggregate_row(_on_table(rule.sql, contract, table)) or {}
                value = next(iter(row.values()), None)
                passed = _bound_passed(rule, value)
                if passed is not None:
                    entry.update(
                        status="passed" if passed else "failed",
                        rows_evaluated=rows_checked,
                        value=float(value),
                        # unique: the value IS the duplicate rows; other bounds are not row counts
                        failed_rows=int(value) if name.endswith("_unique") or "unique" in raw else None,
                    )
            except Exception as exc:  # noqa: BLE001
                errors.append({"rule": name, "error": f"{type(exc).__name__}: {str(exc)[:200]}"})
        out.append(entry)
    return out


def _fails(sql: str) -> str:
    """1 for a row the rule does not keep (false or null), else 0."""
    return f"CASE WHEN ({sql}) THEN 0 ELSE 1 END"


def _int(v: Any) -> Optional[int]:
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def _measure(
    executor: Any, relation: Any, rules: List[Dict[str, Any]], every: List[Dict[str, Any]], errors: List[Dict[str, str]]
) -> Dict[str, Any]:
    """How many ROWS break a rule, overall and per level of the domain's standard. A row that breaks
    three rules is one row, which the per-rule counts cannot say. ``every`` is the contract's rules,
    ``rules`` those that ran: a group with one missing is not ``complete``."""
    ran = {r["name"] for r in rules}
    groups = {None: every, **quality_standard.rules_by_band(every)}
    runnable = {level: [r for r in of if r["name"] in ran] for level, of in groups.items()}
    cols = ", ".join(
        f"SUM({_fails(') AND ('.join(r['sql'] for r in of))}) AS b{i}" for i, of in enumerate(runnable.values()) if of
    )
    row: Dict[str, Any] = {}
    if cols:
        try:
            row = executor.aggregate_row(f"SELECT COUNT(*) AS rows_checked, {cols} FROM {relation(rules)}") or {}
        except Exception as exc:  # noqa: BLE001 - the rules keep their own results
            errors.append({"rule": "quality standard", "error": f"{type(exc).__name__}: {str(exc)[:200]}"})
    rows = _int(row.get("rows_checked"))
    out: Dict[str, Any] = {"rows": rows, "by_severity": {}}
    for i, (level, of) in enumerate(groups.items()):
        got = {
            "failed_rows": (_int(row.get(f"b{i}")) or 0) if rows is not None and runnable[level] else None,
            "complete": len(runnable[level]) == len(of),
        }
        if level is None:
            out.update(got)
        else:
            out["by_severity"][level] = {"rules": len(of), **got}
    return out


def check_rules(
    executor: Any,
    table: str,
    contract: Dict[str, Any],
    *,
    dataset_table: Optional[str] = None,
    domain: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Evaluate ``contract``'s row rules on ``table`` through ``executor`` (``aggregate_row(sql)``
    returns one row as a dict). Returns the per-rule record plus ``rows_checked``.

    Dataset rules (unique, null ratio, row count) judge the WHOLE table — ``dataset_table``
    when ``table`` is only the changed rows of an incremental check; a subset cannot say
    whether a key is unique across the table.

    ``domain``: the parsed ``_domain.yaml``, for rules that use a shared definition
    (``shared_definitions``). A definition that is missing leaves ITS rule not evaluated, with why.
    When it sets a quality standard (``quality_standard``), the result says whether this table meets it."""
    standard = quality_standard.standard_of(domain)
    contract, lookups, problems = shared_definitions.for_check(contract, domain)
    all_rules = _row_rules(contract)
    rules = [r for r in all_rules if r["name"] not in problems]
    home = dataset_table or table

    def relation(of: List[Dict[str, Any]]) -> str:
        needed = {m: d for m, d in lookups.items() if any(m in r["sql"] for r in of)}
        return shared_definitions.with_lookups(table, needed, home)

    rows_checked: Optional[int] = None
    failed: Dict[str, int] = {}
    unrun: List[str] = [r["name"] for r in all_rules if r["name"] in problems]
    errors: List[Dict[str, str]] = [{"rule": name, "error": why} for name, why in problems.items()]
    if rules:
        cols = ", ".join(f"SUM({_fails(r['sql'])}) AS r{i}" for i, r in enumerate(rules))
        try:
            row = executor.aggregate_row(f"SELECT COUNT(*) AS rows_checked, {cols} FROM {relation(rules)}") or {}
            rows_checked = _int(row.get("rows_checked"))
            for i, r in enumerate(rules):
                failed[r["name"]] = _int(row.get(f"r{i}")) or 0
        except Exception:  # noqa: BLE001 — one bad rule must not hide the others
            for r in rules:
                try:
                    row = (
                        executor.aggregate_row(
                            f"SELECT COUNT(*) AS rows_checked, SUM({_fails(r['sql'])}) AS f FROM {relation([r])}"
                        )
                        or {}
                    )
                    rows_checked = _int(row.get("rows_checked")) if rows_checked is None else rows_checked
                    failed[r["name"]] = _int(row.get("f")) or 0
                except Exception as exc:  # noqa: BLE001
                    unrun.append(r["name"])
                    errors.append({"rule": r["name"], "error": f"{type(exc).__name__}: {str(exc)[:200]}"})
    failures = [{"name": n, "count": c} for n, c in failed.items() if c > 0]
    results = build_rule_results(all_rules, [], [], failures, rows_checked)
    for e in results:
        if e["name"] in unrun:
            e.update(status="not_evaluated", failed_rows=None, rows_evaluated=None)
    results += _check_dataset_rules(
        executor, home, contract, rows_checked if dataset_table is None else None, errors, skip=problems
    )
    measured = None
    if standard and all_rules:
        ran = [r for r in rules if r["name"] not in unrun]
        measured = _measure(executor, relation, ran, all_rules, errors)
    return {
        "rule_results": results,
        "rows_checked": rows_checked,
        "standard": quality_standard.judge(measured, standard),
        "rules_fingerprint": rules_fingerprint(all_rules, _dataset_rules(contract)),
        "measurement_version": MEASUREMENT_VERSION,
        "errors": errors,
    }


def run_log_payload(
    dataset: str,
    result: Dict[str, Any],
    *,
    started_at: str,
    finished_at: str,
    environment: Optional[str] = None,
    source: str = "client",
    contract_version: Optional[str] = None,
) -> Dict[str, Any]:
    """The ``RunLogIngest`` body for one check, as the pipeline sends a run.

    ``status`` is ``failed`` only when nothing could be evaluated (the check itself broke); a
    rule failing is a RESULT of a successful check, carried per rule."""
    evaluated = [r for r in result["rule_results"] if r["status"] != "not_evaluated"]
    broke = bool(result["rule_results"]) and not evaluated and bool(result.get("errors"))
    n_failed = sum(1 for r in result["rule_results"] if r["status"] == "failed")
    return {
        "contract_name": dataset,
        "dataset": dataset,
        "status": "failed" if broke else "success",
        "engine": ENGINE,
        "started_at": started_at,
        "finished_at": finished_at,
        "rows_input": result.get("rows_checked"),
        "rules_evaluated": len(evaluated),
        "rules_passed": len(evaluated) - n_failed,
        "rules_failed": n_failed,
        "error_message": "; ".join(e["error"] for e in result.get("errors") or [])[:1000] or None,
        "metadata": {
            "record_type": RECORD_TYPE,
            "engine": ENGINE,
            "source": source,
            "dataset": dataset,
            "environment": environment,
            "contract_version": contract_version,
            "rule_results": result["rule_results"],
            "rules_fingerprint": result.get("rules_fingerprint"),
            "measurement_version": result.get("measurement_version"),
            # Whether the table meets its domain's quality standard; None when the domain sets none.
            "standard": result.get("standard"),
        },
    }


# ─────────────────────────────────────────────────────────────────────────────
# The client path: run the check where the data is, and report it (#570)
# ─────────────────────────────────────────────────────────────────────────────


class SparkExecutor:
    """``aggregate_row`` over a Spark session — Databricks and Fabric notebooks / jobs."""

    def __init__(self, spark: Any):
        self.spark = spark

    def aggregate_row(self, sql: str) -> Dict[str, Any]:
        row = self.spark.sql(sql).first()
        return row.asDict() if row is not None else {}


class DuckDBExecutor:
    """``aggregate_row`` over a DuckDB connection — local files and tests."""

    def __init__(self, con: Any):
        self.con = con

    def aggregate_row(self, sql: str) -> Dict[str, Any]:
        if " RLIKE " in sql.upper():  # a format rule: DuckDB spells it REGEXP_MATCHES
            from lakelogic.core.pattern_sql import read_rule

            sql = read_rule(sql).sql(dialect="duckdb")
        from lakelogic.core.pattern_sql import for_duckdb

        cur = self.con.execute(for_duckdb(sql))
        names = [d[0] for d in cur.description]
        row = first_row(cur)
        return dict(zip(names, row)) if row is not None else {}


class SnowflakeExecutor:
    """``aggregate_row`` over a Snowflake connection (``snowflake.connector``).

    Rules are written once and read here: a pattern matches anywhere in the value (Snowflake's own
    RLIKE wants the whole value), and a value that is not a date or number is NULL, not an error."""

    dialect = "snowflake"

    def __init__(self, conn: Any):
        self.conn = conn

    @staticmethod
    def translate(sql: str) -> str:
        from sqlglot import exp

        from lakelogic.core.pattern_sql import read_rule

        def fix(node: Any) -> Any:
            if isinstance(node, exp.RegexpLike):
                return exp.GT(
                    this=exp.Anonymous(this="REGEXP_INSTR", expressions=[node.this, node.expression]),
                    expression=exp.Literal.number(0),
                )
            if isinstance(node, exp.TryCast) and not isinstance(node.this, exp.Cast):
                text = exp.Cast(this=node.this, to=exp.DataType.build("VARCHAR"))
                return exp.TryCast(this=text, to=node.args["to"])
            return node

        return read_rule(sql).transform(fix).sql(dialect="snowflake")

    def _real_names(self, sql: str) -> Optional[str]:
        """The query with each column named as its table spells it: a rule says ``id``, which
        Snowflake reads as ``ID``, and a table made with quoted names has ``"id"``. None when that
        changes nothing."""
        import sqlglot
        from sqlglot import exp

        tree = sqlglot.parse_one(sql, read="snowflake")
        real: Dict[str, set] = {}
        for table in tree.find_all(exp.Table):
            if not table.name:
                continue
            name = ".".join(part.sql(dialect="snowflake") for part in table.parts)
            cur = self.conn.cursor()
            try:
                cur.execute(f"SELECT * FROM {name} LIMIT 0")
                for d in cur.description:
                    real.setdefault(str(d[0]).upper(), set()).add(str(d[0]))
            except Exception:  # noqa: BLE001 - a name inside the query, not a table
                continue
            finally:
                cur.close()
        changed = False
        for column in tree.find_all(exp.Column):
            ident = column.this
            if not isinstance(ident, exp.Identifier):
                continue
            said = ident.name if ident.args.get("quoted") else ident.name.upper()
            known = real.get(said.upper()) or set()
            if said not in known and len(known) == 1:
                ident.replace(exp.to_identifier(next(iter(known)), quoted=True))
                changed = True
        return tree.sql(dialect="snowflake") if changed else None

    def aggregate_row(self, sql: str) -> Dict[str, Any]:
        cur = self.conn.cursor()
        try:
            text = self.translate(sql)
            try:
                cur.execute(text)
            except Exception as exc:  # noqa: BLE001 - only a name Snowflake does not know is tried again
                again = self._real_names(text) if "invalid identifier" in str(exc) else None
                if again is None:
                    raise
                cur.execute(again)
            names = [str(d[0]).lower() for d in cur.description]
            row = cur.fetchone()
        finally:
            cur.close()
        return dict(zip(names, row)) if row is not None else {}


def load_contract_doc(contract: Any) -> Dict[str, Any]:
    """A contract as a dict: a mapping, a YAML path, or YAML text."""
    import os

    import yaml

    if isinstance(contract, dict):
        return contract
    text = str(contract)
    if os.path.exists(text):
        with open(text, encoding="utf-8") as fh:
            text = fh.read()
    doc = yaml.safe_load(text)
    if not isinstance(doc, dict):
        raise ValueError("The contract is not a YAML mapping.")
    return doc


def dataset_name(doc: Dict[str, Any]) -> str:
    """The dataset name telemetry reports — the SAME name a pipeline run sends (``dataset``, then
    ``info.table_name``), so a check and a run of one table land in one history."""
    info = doc.get("info") or {}
    return str(doc.get("dataset") or info.get("table_name") or info.get("title") or "unknown")


def send(
    payload: Dict[str, Any],
    endpoint: str,
    api_key: Optional[str],
    *,
    timeout: float = 10.0,
    spool: Optional[Dict[str, Any]] = None,
) -> bool:
    """POST the check to the platform's run-log ingest, as a pipeline run is sent: the same
    ``X-API-Key`` header, and buffered for retry on a transient failure. Never raises."""
    import requests

    from lakelogic.core.observatory_spool import flush_spool, spool_payload

    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["X-API-Key"] = api_key
    cfg = {"spool": spool or {}}
    try:
        resp = requests.post(endpoint, json=payload, headers=headers, timeout=timeout)
    except Exception:  # noqa: BLE001 — unreachable: buffer, never fail the caller's job
        spool_payload(cfg, payload)
        return False
    if resp.status_code < 300:
        flush_spool(cfg, endpoint, headers)
        return True
    if resp.status_code in (408, 429) or resp.status_code >= 500:
        spool_payload(cfg, payload)
    return False


#: Columns of the local results table (``lakelogic_quality_checks``; name from
#: ``metadata_names``, see ``results_table_name``): ONE ROW PER RULE PER CHECK, so a
#: team can query "which rules failed this week" in its own lakehouse without LakeLogic.
RESULT_COLUMNS = (
    ("check_id", "string"),
    ("checked_at", "string"),
    ("dataset", "string"),
    ("table_name", "string"),
    ("environment", "string"),
    ("source", "string"),
    ("rule_name", "string"),
    ("rule_kind", "string"),
    ("category", "string"),
    ("status", "string"),
    ("failed_rows", "bigint"),
    ("rows_evaluated", "bigint"),
    ("rows_checked", "bigint"),
    ("rules_fingerprint", "string"),
    ("contract_version", "string"),
    ("measurement_version", "bigint"),
    ("lakelogic_version", "string"),
    ("error", "string"),
    # What the check covered: "full" (every row) or "changed" (rows written since `from_version`).
    ("scope", "string"),
    ("from_version", "bigint"),
    ("to_version", "bigint"),
    ("table_id", "string"),
    # Where the data stood when this check read it, for the next one to start from (JSON).
    ("change_state", "string"),
    # Whether the table met its domain's quality standard in this check, and what was counted (JSON).
    ("standard", "string"),
)


def results_table_name(schema: str, *, backend: Optional[str] = None) -> str:
    """``<schema>.lakelogic_quality_checks``: the results table's name from the ONE naming
    module (``metadata_names``), the same on every platform."""
    from lakelogic.core.metadata_names import metadata_table_name

    return f"{schema}.{metadata_table_name('quality_checks', backend=backend)}"


def result_rows(payload: Dict[str, Any], *, table: str, check_id: str) -> List[Dict[str, Any]]:
    """The ``lakelogic_quality_checks`` rows for one check: the SAME per-rule record sent to LakeLogic."""
    try:
        from lakelogic import __version__ as ll_version
    except Exception:  # noqa: BLE001
        ll_version = None
    meta = payload.get("metadata") or {}
    return [
        {
            "check_id": check_id,
            "checked_at": payload.get("finished_at"),
            "dataset": payload.get("dataset"),
            "table_name": table,
            "environment": meta.get("environment"),
            "source": meta.get("source"),
            "rule_name": r.get("name"),
            "rule_kind": r.get("kind"),
            "category": r.get("category"),
            "status": r.get("status"),
            "failed_rows": r.get("failed_rows"),
            "rows_evaluated": r.get("rows_evaluated"),
            "rows_checked": payload.get("rows_input"),
            "rules_fingerprint": meta.get("rules_fingerprint"),
            "contract_version": meta.get("contract_version"),
            "measurement_version": meta.get("measurement_version"),
            "lakelogic_version": ll_version,
            "error": payload.get("error_message"),
            "scope": meta.get("scope"),
            "from_version": meta.get("from_version"),
            "to_version": meta.get("to_version"),
            "table_id": meta.get("table_id"),
            "change_state": json.dumps(meta["change_state"]) if meta.get("change_state") else None,
            "standard": json.dumps(meta["standard"]) if meta.get("standard") else None,
        }
        for r in meta.get("rule_results") or []
    ]


def write_results(
    rows: List[Dict[str, Any]], results_table: str, *, spark: Any = None, duckdb_con: Any = None
) -> Optional[str]:
    """Append ``rows`` to ``results_table`` (created on first write). Returns an error sentence,
    or None when written. Never raises: a results table never fails the check it records."""
    if not rows:
        return None
    try:
        if spark is not None:
            from pyspark.sql.types import LongType, StringType, StructField, StructType

            schema = StructType(
                [StructField(n, LongType() if t == "bigint" else StringType(), True) for n, t in RESULT_COLUMNS]
            )
            cols = [n for n, _ in RESULT_COLUMNS]
            data = [tuple(r.get(c) for c in cols) for r in rows]
            (
                spark.createDataFrame(data, schema)
                .write.mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(results_table)
            )
            return None
        if duckdb_con is not None:
            cols_sql = ", ".join(f'"{n}" {"BIGINT" if t == "bigint" else "VARCHAR"}' for n, t in RESULT_COLUMNS)
            duckdb_con.execute(f"CREATE TABLE IF NOT EXISTS {results_table} ({cols_sql})")
            for n, t in RESULT_COLUMNS:
                duckdb_con.execute(
                    f'ALTER TABLE {results_table} ADD COLUMN IF NOT EXISTS "{n}" '
                    f"{'BIGINT' if t == 'bigint' else 'VARCHAR'}"
                )
            marks = ", ".join("?" for _ in RESULT_COLUMNS)
            duckdb_con.executemany(
                f"INSERT INTO {results_table} VALUES ({marks})", [[r.get(n) for n, _ in RESULT_COLUMNS] for r in rows]
            )
            return None
        return "no Spark session or DuckDB connection to write with"
    except Exception as exc:  # noqa: BLE001
        return f"{type(exc).__name__}: {str(exc)[:300]}"


def _last_check(spark: Any, results_table: str, dataset: str) -> Optional[Dict[str, Any]]:
    """The newest check of ``dataset`` recorded in ``results_table``, and its newest full check."""
    safe = dataset.replace("'", "''")
    rows = []
    # A results table from before a column existed gets it on the next write: ask for less.
    for extra, known in (
        (", table_id, change_state, standard", "(to_version IS NOT NULL OR change_state IS NOT NULL)"),
        (", table_id, change_state", "(to_version IS NOT NULL OR change_state IS NOT NULL)"),
        (", table_id", "to_version IS NOT NULL"),
        ("", "to_version IS NOT NULL"),
    ):
        try:
            rows = spark.sql(
                f"SELECT to_version, rules_fingerprint, scope, checked_at{extra} FROM {results_table} "
                f"WHERE dataset = '{safe}' AND {known} ORDER BY checked_at DESC LIMIT 200"
            ).collect()
            break
        except Exception:  # noqa: BLE001 - no table yet, or no history: a full check
            continue
    if not rows:
        return None
    last = rows[0].asDict()
    last["change_state"] = json.loads(last["change_state"]) if last.get("change_state") else None
    last["standard"] = json.loads(last["standard"]) if last.get("standard") else None
    full = next((r.asDict() for r in rows if r["scope"] == "full"), None)
    try:
        verdicts = [
            r.asDict()
            for r in spark.sql(
                f"SELECT rule_name, rule_kind, category, status, failed_rows, rows_evaluated FROM {results_table} "
                f"WHERE dataset = '{safe}' AND checked_at = '{last['checked_at']}'"
            ).collect()
        ]
    except Exception:  # noqa: BLE001
        verdicts = []
    return {**last, "last_full_at": (full or {}).get("checked_at"), "verdicts": verdicts}


class ResultsTableMemory:
    """Where an incremental check REMEMBERS the last check (the version it ended at, the rules it
    ran, each rule's verdict): the client's own ``lakelogic_quality_checks`` table. The platform
    passes its own memory (its database), so both paths make the SAME decision (``plan_scope``)
    from one ``check_contract`` — a memory needs only ``last(dataset)`` and ``record(...)``."""

    def __init__(self, results_table: str, *, spark: Any = None, duckdb_con: Any = None):
        self.results_table, self.spark, self.duckdb_con = results_table, spark, duckdb_con

    def last(self, dataset: str) -> Optional[Dict[str, Any]]:
        return _last_check(self.spark, self.results_table, dataset) if self.spark is not None else None

    def record(self, payload: Dict[str, Any], *, table: str) -> Optional[str]:
        """Append the check's rows; returns an error text, or None when written."""
        import uuid

        return write_results(
            result_rows(payload, table=table, check_id=str(uuid.uuid4())),
            self.results_table,
            spark=self.spark,
            duckdb_con=self.duckdb_con,
        )


def memory_from_payload(payload: Dict[str, Any], previous: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """A check's memory as a plain dict (``last()``'s shape), for a store that keeps one record
    per table — the platform's schedule. ``previous`` carries ``last_full_at`` across checks."""
    meta = payload.get("metadata") or {}
    checked_at = payload.get("started_at") or payload.get("timestamp")
    full = meta.get("scope") == "full"
    return {
        "to_version": meta.get("to_version"),
        "table_id": meta.get("table_id"),
        "change_state": meta.get("change_state"),
        "rules_fingerprint": meta.get("rules_fingerprint"),
        "scope": meta.get("scope"),
        "standard": meta.get("standard"),
        "checked_at": checked_at,
        "last_full_at": checked_at if full else (previous or {}).get("last_full_at"),
        "verdicts": [
            {
                "rule_name": r.get("name"),
                "rule_kind": r.get("kind"),
                "category": r.get("category"),
                "status": r.get("status"),
                "failed_rows": r.get("failed_rows"),
                "rows_evaluated": r.get("rows_evaluated"),
            }
            for r in meta.get("rule_results") or []
        ],
    }


def plan_scope(
    *,
    last: Optional[Dict[str, Any]],
    current_version: Optional[int],
    fingerprint: Optional[str],
    now_iso: str,
    full_every_days: int = FULL_EVERY_DAYS,
    table_id: Optional[str] = None,
    operation: Optional[str] = None,
) -> Dict[str, Any]:
    """:func:`lakelogic.core.changes.plan` for a Delta table, from its version. Pure."""
    way = changes.DeltaChanges(None, "")
    now = None
    if current_version is not None:
        now = {"kind": way.kind, "to_version": current_version, "table_id": table_id, "operation": operation}
    return changes.plan(
        last=last,
        way=way,
        now=now,
        fingerprint=fingerprint,
        now_iso=now_iso,
        full_every_days=full_every_days,
        cannot=way.unknown,
    )


def _unread(result: Dict[str, Any], last: Optional[Dict[str, Any]] = None) -> bool:
    """The changed rows could not be read: no row rule could be judged, or one the last check did
    judge could not be (the new files alone may lack a column an older file has)."""
    rows = [r for r in result["rule_results"] if r["kind"] == "row"]
    lost = {r["name"] for r in rows if r["status"] == "not_evaluated"}
    judged = {v.get("rule_name") for v in (last or {}).get("verdicts") or [] if v.get("status") in ("passed", "failed")}
    return bool(lost) and (len(lost) == len(rows) or bool(lost & judged))


def check_contract(
    contract: Any,
    *,
    table: Optional[str] = None,
    spark: Any = None,
    duckdb_con: Any = None,
    executor: Any = None,
    endpoint: Optional[str] = None,
    api_key: Optional[str] = None,
    environment: Optional[str] = None,
    dataset: Optional[str] = None,
    results_table: Optional[str] = None,
    incremental: bool = True,
    memory: Any = None,
    source: str = "client",
    changed_column: Optional[str] = None,
    ways: Optional[List[changes.Changes]] = None,
    domain: Any = None,
) -> Dict[str, Any]:
    """Check one table against its contract's rules where the data lives, and report it.

    ``table`` is the table to read (``catalog.schema.table``; on Fabric ``schema.table``);
    default: the contract's ``info.table_name``. Pass a Spark session, a DuckDB connection or
    any ``executor``. With ``endpoint`` (or env ``LAKELOGIC_CLOUD_ENDPOINT``) the result is
    sent to LakeLogic as ``source: client``; nothing but counts leaves the table.

    With ``results_table`` (or env ``LAKELOGIC_QUALITY_CHECKS_TABLE``) the same per-rule rows are
    appended to that table in the client's lakehouse — named by ``results_table_name``, e.g.
    ``<catalog>.lakelogic.lakelogic_quality_checks``.

    ``memory``: where the last check is remembered (``ResultsTableMemory``, or the platform's
    own store). Default: the results table, when one is named. With a memory, and a source that
    can say what changed, the check is INCREMENTAL (``lakelogic.core.changes``); otherwise every
    row is checked.

    ``changed_column``: the column that says when a row last changed, for a source that keeps no
    record of its own (Denodo, a view). ``ways``: how this source knows what changed, when the
    caller reads it itself (a folder of files).

    ``domain``: the domain file's contents, for rules that use a shared definition and for the
    quality standard its tables must meet (``slo.quality``). Default, for a contract named by its
    path: the nearest ``_domain.yaml`` above it.

    Returns ``{"result", "payload", "sent", "results_table", "results_table_error", "scope"}``;
    ``result``/``payload`` are None only when nothing changed and nothing was remembered."""
    import os
    from datetime import datetime, timezone

    doc = load_contract_doc(contract)
    if domain is None and not isinstance(contract, dict) and os.path.exists(str(contract)):
        domain = shared_definitions.domain_for(contract)
    # What the rules SAY today, definitions included: a changed definition is a changed rule.
    said, lookups, _problems = shared_definitions.for_check(doc, domain)
    if executor is None:
        if spark is not None:
            executor = SparkExecutor(spark)
        elif duckdb_con is not None:
            executor = DuckDBExecutor(duckdb_con)
        else:
            raise ValueError("Pass a Spark session, a DuckDB connection or an executor.")
    target = table or str((doc.get("info") or {}).get("table_name") or "")
    if not target:
        raise ValueError("Name the table to check (the contract has no info.table_name).")
    started = datetime.now(timezone.utc).isoformat()
    name = dataset or dataset_name(doc)
    if "{" in name and not isinstance(contract, dict) and os.path.exists(str(contract)):
        import re as _re

        name = _re.sub(r"_v\d+(\.\d+)*$", "", os.path.splitext(os.path.basename(str(contract)))[0])
    results_table = results_table or os.environ.get("LAKELOGIC_QUALITY_CHECKS_TABLE")

    if memory is None and results_table:
        memory = ResultsTableMemory(results_table, spark=spark, duckdb_con=duckdb_con)

    # INCREMENTAL: a source that says what changed + a memory of the last check.
    fingerprint = rules_fingerprint(_row_rules(said), _dataset_rules(said))
    way, state, cannot = changes.current(changes.for_table(executor, target, changed_column) if ways is None else ways)
    last = memory.last(name) if (incremental and memory is not None) else None
    scope: Dict[str, Any] = {"scope": "full", "reason": "nothing remembers the last check"}
    if incremental and memory is not None:
        scope = changes.plan(last=last, way=way, now=state, fingerprint=fingerprint, now_iso=started, cannot=cannot)
        if lookups and scope["scope"] != "full":
            # Its rows may be the same and the answer not: the other dataset can have changed.
            others = " and ".join(sorted({str(d["dataset"]) for d in lookups.values()}))
            scope = {"scope": "full", "reason": f"a rule also reads {others}"}
    standard = quality_standard.standard_of(domain) if _row_rules(said) else None
    counted = ((last or {}).get("standard") or {}).get("measured")
    if standard and not counted and scope["scope"] != "full":
        # The last check did not count rows for a standard: read them all once, so that there is one.
        scope = {"scope": "full", "reason": "the domain's quality standard has not been checked yet"}
    version = (state or {}).get("to_version")
    step = scope
    carried = None
    if scope["scope"] == "skip":
        # NOTHING WAS WRITTEN, SO THE LAST VERDICT STILL HOLDS. Sending nothing would read as a
        # missed check (Stale) on a quiet, healthy table; this says "unchanged" and carries each
        # rule's verdict forward from the version it was judged at, with 0 rows read.
        last = last or {}
        carried = [
            {
                "name": v["rule_name"],
                "kind": v.get("rule_kind"),
                "category": v.get("category"),
                "status": v.get("status"),
                "failed_rows": v.get("failed_rows"),
                "rows_evaluated": v.get("rows_evaluated"),
            }
            for v in last.get("verdicts") or []
        ]
        if not carried:
            return {
                "result": None,
                "payload": None,
                "sent": False,
                "results_table": None,
                "results_table_error": None,
                "scope": scope,
            }
        scope = {"scope": "unchanged", "reason": scope["reason"], "from_version": version}
    if scope["scope"] == "unchanged":
        result = {
            "rule_results": carried,
            "rows_checked": 0,
            "errors": [],
            "rules_fingerprint": fingerprint,
            "measurement_version": MEASUREMENT_VERSION,
            # The same rows, judged by the standard as it is today.
            "standard": quality_standard.judge(counted, standard),
        }
    else:
        reader = way or (ways[-1] if ways else None)
        read_from = (reader.relation(scope) if reader else None) or target
        # A folder's own relation is the whole of it: a rule over the folder is never "changed" only.
        result = check_rules(executor, read_from, doc, dataset_table=target if ways is None else None, domain=domain)
        if scope["scope"] == "changed" and _unread(result, last):
            # The changed rows could not be read (a change feed or change tracking that is off, or
            # kept for less time than since the last check): say so and check every row instead.
            why = {
                "delta": "change data feed is not enabled on the table",
                "snowflake": "change tracking is off for the table, or does not reach back to the last check",
                "bigquery": "change history is off for the table, or does not reach back to the last check",
            }.get(way.kind, "the changed rows could not be read")
            scope = step = {"scope": "full", "reason": why}
            read_from = way.relation(scope) or target
            result = check_rules(executor, read_from, doc, domain=domain)
    if counted and scope["scope"] == "changed" and result["rows_checked"] == 0:
        result["standard"] = quality_standard.judge(counted, standard)  # no new row: the last count holds
    remembered = {"kind": way.kind, **way.remember(step, state)} if way and state else None
    payload = run_log_payload(
        name,
        result,
        started_at=started,
        finished_at=datetime.now(timezone.utc).isoformat(),
        environment=environment,
        source=source,
        contract_version=str(doc.get("version") or "") or None,
    )
    payload["metadata"].update(
        scope=scope["scope"],
        scope_reason=scope.get("reason"),
        from_version=scope.get("from_version") if scope["scope"] in ("changed", "unchanged") else None,
        to_version=version,
        table_id=(state or {}).get("table_id"),
        changes_from=way.kind if way and state else None,
    )
    from lakelogic.core.observatory_spool import ENV_API_KEY, ENV_ENDPOINT, cloud_env

    endpoint = endpoint or cloud_env(ENV_ENDPOINT)
    api_key = api_key or cloud_env(ENV_API_KEY)
    sent = send(payload, endpoint, api_key) if endpoint else False
    # Remember this check (the client's ``lakelogic_quality_checks``, or the platform's store).
    written, write_error = None, None
    if memory is not None:
        # The state (every file's mark, for a folder) is for the memory, never for the wire.
        kept = {**payload, "metadata": {**payload["metadata"], "change_state": remembered}}
        write_error = memory.record(kept, table=target)
        written = getattr(memory, "results_table", None) if not write_error else None
    return {
        "result": result,
        "payload": payload,
        "sent": sent,
        "results_table": written,
        "results_table_error": write_error,
        "scope": scope,
    }
