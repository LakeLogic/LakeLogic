"""Late-arriving dimension members on a gold fact: a row loaded with the unknown key (-1) gets
its real key on a later run once the customer arrives, by re-running the fact's own SQL for that
row only."""

from datetime import date, timedelta

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core import late_members as lm

SQL = """
SELECT o.order_id, o.order_date, o.customer_id, o.amount,
       COALESCE(d.customer_sk, '-1') AS customer_sk
FROM source o
LEFT JOIN dim_customer d ON o.customer_id = d.customer_id
"""


def _contract(tmp_path, dim_path, fmt="parquet", late=None):
    c = {
        "version": "1.0.0",
        "dataset": "gold_fact_orders",
        "info": {"title": "orders"},
        "primary_key": ["order_id"],
        "source": {"type": "landing", "path": str(tmp_path / "landing" / "*.parquet"), "format": "parquet"},
        "links": [{"name": "dim_customer", "type": "parquet", "path": str(dim_path)}],
        "transformations": [{"phase": "pre", "sql": SQL}],
        "model": {
            "fields": [
                {"name": "order_id", "type": "long", "required": True},
                {"name": "order_date", "type": "date"},
                {"name": "customer_id", "type": "string"},
                {"name": "amount", "type": "double"},
                {"name": "customer_sk", "type": "string"},
            ]
        },
        "materialization": {
            "strategy": "merge",
            "format": fmt,
            "target_path": str(tmp_path / "fact"),
            "reprocess_date_column": "order_date",
        },
        "metadata": {"data_layer": "gold"},
    }
    if late is not None:
        c["materialization"]["late_members"] = late
    return c


def _setup(tmp_path, old_days=1):
    (tmp_path / "landing").mkdir()
    today = date.today()
    pl.DataFrame(
        {
            "order_id": [1, 2, 3],
            "customer_id": ["A", "B", "C"],
            "order_date": [today - timedelta(days=1), today - timedelta(days=old_days), today - timedelta(days=90)],
            "amount": [10.0, 20.0, 30.0],
        }
    ).write_parquet(tmp_path / "landing" / "orders.parquet")
    dim = tmp_path / "dim_customer.parquet"
    pl.DataFrame({"customer_id": ["A"], "customer_sk": ["101"]}).write_parquet(dim)
    return dim


def _run(c, engine, new_rows=True):
    """One run. ``new_rows=False`` is a later incremental run with nothing new in the source."""
    proc = DataProcessor(engine=engine, contract=c)
    good = proc.run_source()[0]
    if not new_rows:
        good = good.head(0) if hasattr(good, "head") else good.limit(0)
    proc.materialize(good, None)
    return proc


def _fact(tmp_path):
    return {r["order_id"]: r["customer_sk"] for r in pl.read_parquet(tmp_path / "fact" / "**" / "*.parquet").to_dicts()}


def test_keys_come_from_the_sql():
    keys, passthrough = lm.orphan_keys(
        type("C", (), {"transformations": [{"sql": SQL}], "primary_key": ["order_id"]})()
    )
    assert keys == [{"column": "customer_sk", "unknown": "-1", "dimension": "dim_customer"}]
    assert passthrough == {"order_id": "order_id"}


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_late_customer_gets_its_real_key_and_older_rows_wait(tmp_path, engine):
    dim = _setup(tmp_path)
    c = _contract(tmp_path, dim)
    _run(c, engine)
    assert _fact(tmp_path) == {1: "101", 2: "-1", 3: "-1"}
    # B and C arrive in the dimension.
    pl.DataFrame({"customer_id": ["A", "B", "C"], "customer_sk": ["101", "102", "103"]}).write_parquet(dim)
    proc = _run(c, engine, new_rows=False)
    facts = _fact(tmp_path)
    assert facts[2] == "102"  # within 30 days: repaired on this run
    assert facts[3] == "-1"  # 90 days old: waits for a person to approve
    assert facts[1] == "101" and len(facts) == 3
    s = proc.late_members
    assert s["repaired"] == 1 and s["older"] == 1 and s["older_keys"] == ["3"]
    assert s["key"] == "order_id" and s["older_from"] == str(date.today() - timedelta(days=90))
    assert s["checks"] == {"rows_before": 3, "rows_after": 3, "unknown_before": 2, "unknown_after": 1}


def test_all_repairs_every_match_and_false_turns_it_off(tmp_path):
    dim = _setup(tmp_path)
    c = _contract(tmp_path, dim, late={"auto_days": "all"})
    _run(c, "duckdb")
    pl.DataFrame({"customer_id": ["A", "B", "C"], "customer_sk": ["101", "102", "103"]}).write_parquet(dim)
    _run(c, "duckdb", new_rows=False)
    assert _fact(tmp_path) == {1: "101", 2: "102", 3: "103"}


def test_off_and_not_gold_do_nothing(tmp_path):
    assert (
        lm.settings(
            type(
                "C",
                (),
                {
                    "materialization": type("M", (), {"late_members": False})(),
                    "metadata": {"data_layer": "gold"},
                    "info": None,
                    "dataset": "x",
                },
            )()
        )
        is None
    )
    silver = type(
        "C",
        (),
        {
            "materialization": type("M", (), {"late_members": None})(),
            "metadata": {"data_layer": "silver"},
            "info": None,
            "dataset": "silver_x",
        },
    )()
    assert lm.settings(silver) is None


def test_a_table_reading_the_fact_follows_the_repair_once(tmp_path):
    from lakelogic.core.run_log import write_run_log

    dim = _setup(tmp_path)
    log = {
        "run_log_table": "run_log",
        "run_log_backend": "duckdb",
        "run_log_database": str(tmp_path / "log.duckdb"),
        "data_layer": "gold",
    }
    fact = _contract(tmp_path, dim)
    fact["metadata"].update(log)
    wide = {
        "version": "1.0.0",
        "dataset": "gold_orders_wide",
        "info": {"title": "orders wide"},
        "primary_key": ["order_id"],
        "source": {"type": "landing", "path": str(tmp_path / "fact" / "**" / "*.parquet"), "format": "parquet"},
        "model": {
            "fields": [
                {"name": "order_id", "type": "long", "required": True},
                {"name": "order_date", "type": "date"},
                {"name": "customer_sk", "type": "string"},
            ]
        },
        "materialization": {
            "strategy": "merge",
            "format": "parquet",
            "target_path": str(tmp_path / "wide"),
            "reprocess_date_column": "order_date",
            "late_members": False,
        },
        "metadata": dict(log),
    }

    def run(c, new_rows=True):
        proc = DataProcessor(engine="duckdb", contract=c)
        good = proc.run_source()[0]
        if not new_rows and not getattr(proc, "_is_reprocess", False):
            good = good.limit(0) if hasattr(good, "limit") else good.head(0)
        proc.materialize(good, None)
        write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
        return proc

    def wide_rows():
        return {
            r["order_id"]: r["customer_sk"] for r in pl.read_parquet(tmp_path / "wide" / "**" / "*.parquet").to_dicts()
        }

    run(fact)
    run(wide)
    assert wide_rows()[2] == "-1"
    pl.DataFrame({"customer_id": ["A", "B", "C"], "customer_sk": ["101", "102", "103"]}).write_parquet(dim)
    run(fact, new_rows=False)  # repairs order 2 in the fact
    p = run(wide, new_rows=False)  # follows: reprocesses the repaired day
    assert p._reprocess_request is not None and p._reprocess_request.id.startswith("late-gold_fact_orders-")
    assert wide_rows()[2] == "102" and wide_rows()[3] == "-1"
    again = DataProcessor(engine="duckdb", contract=wide)
    again.run_source()
    assert again._reprocess_request is None  # carried on once, never again


def _c(sql):
    from types import SimpleNamespace

    return SimpleNamespace(transformations=[SimpleNamespace(sql=sql)])


@pytest.mark.parametrize(
    "sql,grain",
    [
        ("select date_trunc('month', d) m, sum(x) s from t group by 1", "month"),
        ("select year(d) y, month(d) m, sum(x) from t group by year(d), month(d)", "month"),
        ("select date_trunc('quarter', d), date_trunc('week', d), sum(x) from t group by 1, 2", "week"),
        ("select customer_id, sum(x) from t group by customer_id", None),
        ("select a, b from t", None),
    ],
)
def test_period_of_reads_the_grain_from_group_by(sql, grain):
    from lakelogic.core.late_members import period_of

    assert period_of(_c(sql)) == grain


@pytest.mark.parametrize(
    "grain,out",
    [
        ("month", ("2026-11-01", "2026-12-31")),
        ("quarter", ("2026-10-01", "2026-12-31")),
        ("year", ("2026-01-01", "2026-12-31")),
        ("week", ("2026-11-16", "2026-12-06")),
        (None, ("2026-11-20", "2026-12-02")),
    ],
)
def test_widen_stretches_to_whole_periods(grain, out):
    from lakelogic.core.late_members import widen

    assert widen("2026-11-20", "2026-12-02", grain) == out


@pytest.mark.parametrize("fmt", ["parquet", "delta"])
def test_monthly_totals_recompute_whole_months_after_a_repair(tmp_path, fmt):
    from lakelogic.core.delta_compat import read_delta
    from lakelogic.core.run_log import write_run_log

    dim = _setup(tmp_path)
    log = {
        "run_log_table": "run_log",
        "run_log_backend": "duckdb",
        "run_log_database": str(tmp_path / "log.duckdb"),
        "data_layer": "gold",
    }
    fact = _contract(tmp_path, dim)
    fact["metadata"].update(log)
    monthly = {
        "version": "1.0.0",
        "dataset": "gold_sales_by_customer_month",
        "info": {"title": "monthly"},
        "primary_key": ["month", "customer_sk"],
        "source": {"type": "landing", "path": str(tmp_path / "fact" / "**" / "*.parquet"), "format": "parquet"},
        "transformations": [
            {
                "phase": "pre",
                "sql": "SELECT date_trunc('month', order_date) AS month, customer_sk, SUM(amount) AS amount "
                "FROM source GROUP BY 1, 2",
            }
        ],
        "model": {
            "fields": [
                {"name": "month", "type": "date", "required": True},
                {"name": "customer_sk", "type": "string", "required": True},
                {"name": "amount", "type": "double"},
            ]
        },
        "materialization": {
            "strategy": "merge",
            "format": fmt,
            "target_path": str(tmp_path / "monthly"),
            "reprocess_date_column": "order_date",
            "late_members": False,
        },
        "metadata": dict(log),
    }

    def run(c, new_rows=True):
        proc = DataProcessor(engine="duckdb", contract=c)
        good = proc.run_source()[0]
        if not new_rows and not getattr(proc, "_is_reprocess", False):
            good = good.limit(0) if hasattr(good, "limit") else good.head(0)
        proc.materialize(good, None)
        write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
        return proc

    def totals():
        frame = (
            read_delta(str(tmp_path / "monthly"))
            if fmt == "delta"
            else pl.read_parquet(tmp_path / "monthly" / "**" / "*.parquet")
        )
        return sorted((str(r["month"])[:7], r["customer_sk"], r["amount"]) for r in frame.to_dicts())

    run(fact)
    run(monthly)
    before = totals()
    assert any(sk == "-1" for _, sk, _ in before)
    pl.DataFrame({"customer_id": ["A", "B", "C"], "customer_sk": ["101", "102", "103"]}).write_parquet(dim)
    run(fact, new_rows=False)
    p = run(monthly, new_rows=False)
    assert p._period_column == "month"
    lo, hi = p._reprocess_from, p._reprocess_to
    assert lo.endswith("-01")  # widened to the start of the month
    after = totals()
    month_of_b = str(date.today() - timedelta(days=1))[:7]  # order 2, repaired
    # The repaired order moved from Unknown to customer 102 within its month, and no stale group stays.
    assert (month_of_b, "102", 20.0) in after
    assert sum(a for *_, a in after) == sum(a for *_, a in before)
    assert len({(m, sk) for m, sk, _ in after}) == len(after)


def test_a_table_in_another_domain_follows_the_repair(tmp_path):
    """Each domain keeps its own run log. A finance table reading a payments fact looked only in
    finance's log, so it never carried the repair on."""
    from lakelogic.core.run_log import write_run_log

    pay, fin = tmp_path / "lake_payments", tmp_path / "lake_finance"
    pay.mkdir()
    fin.mkdir()
    dim = _setup(tmp_path)

    def log(folder, domain):
        return {
            "run_log_table": "run_log",
            "run_log_backend": "duckdb",
            "run_log_database": str(folder / "log.duckdb"),
            "data_layer": "gold",
            "domain": domain,
        }

    fact = _contract(tmp_path, dim)
    fact["materialization"]["target_path"] = str(pay / "fact")
    fact["metadata"] = log(pay, "payments")
    ledger = {
        "version": "1.0.0",
        "dataset": "gold_ledger",
        "info": {"title": "ledger"},
        "primary_key": ["order_id"],
        "source": {"type": "landing", "path": str(pay / "fact" / "**" / "*.parquet"), "format": "parquet"},
        "model": {
            "fields": [
                {"name": "order_id", "type": "long", "required": True},
                {"name": "order_date", "type": "date"},
                {"name": "customer_sk", "type": "string"},
            ]
        },
        "materialization": {
            "strategy": "merge",
            "format": "parquet",
            "target_path": str(fin / "ledger"),
            "reprocess_date_column": "order_date",
            "late_members": False,
        },
        "metadata": log(fin, "finance"),
    }

    def run(c, new_rows=True):
        proc = DataProcessor(engine="duckdb", contract=c)
        good = proc.run_source()[0]
        if not new_rows and not getattr(proc, "_is_reprocess", False):
            good = good.limit(0) if hasattr(good, "limit") else good.head(0)
        proc.materialize(good, None)
        write_run_log(proc.last_report, proc.contract, engine_name="duckdb")
        return proc

    run(fact)
    run(ledger)
    pl.DataFrame({"customer_id": ["A", "B", "C"], "customer_sk": ["101", "102", "103"]}).write_parquet(dim)
    run(fact, new_rows=False)
    p = run(ledger, new_rows=False)
    assert p._reprocess_request is not None and p._reprocess_request.id.startswith("late-gold_fact_orders-")
    got = {r["order_id"]: r["customer_sk"] for r in pl.read_parquet(fin / "ledger" / "**" / "*.parquet").to_dicts()}
    assert got[2] == "102"
    again = DataProcessor(engine="duckdb", contract=ledger)
    again.run_source()
    assert again._reprocess_request is None  # its own log says it is done


@pytest.mark.parametrize(
    "path,log,out",
    [
        ("table:`proof_payments`.silver.silver_payouts", "`proof_finance`.lakelogic.log", ["payments"]),
        ("table:main.payments.silver_payouts", "main.finance.lakelogic_run_log", ["payments"]),
        ("table:other.payments.silver_payouts", "main.finance.lakelogic_run_log", []),
        ("table:`proof_finance`.silver.silver_payouts", "`proof_finance`.lakelogic.log", []),
        ("table:`proof_payments`.silver.silver_payouts", "ops.lakelogic.log", []),  # one log for all
    ],
)
def test_source_domains(path, log, out):
    from types import SimpleNamespace

    c = SimpleNamespace(source=SimpleNamespace(path=path), links=[])
    assert lm.source_domains(c, "finance", log) == out
