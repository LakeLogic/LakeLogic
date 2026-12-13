"""A business definition agreed once in ``_domain.yaml`` and used by name: ``meets('Tenancy.active')``."""

import duckdb
import pytest
import yaml

from lakelogic.core import shared_definitions as sd
from lakelogic.core.rule_check import DuckDBExecutor, check_contract, check_rules

ACTIVE = "start_date <= CURRENT_DATE AND end_date IS NULL AND status <> 'former'"


def domain(sql=ACTIVE, **extra):
    return {
        "domain": "housing",
        "concepts": {
            "Tenancy": {
                "identifier": "tenancy_ref",
                "conditions": {"active": {"description": "Lived in now", "dataset": "tenancies", "sql": sql, **extra}},
            }
        },
    }


def contract(dataset, columns, rules, dataset_rules=None):
    return {
        "dataset": dataset,
        "version": "1.0.0",
        "info": {"title": dataset, "table_name": dataset},
        "model": {"fields": [{"name": c, "type": "string"} for c in columns]},
        "quality": {"row_rules": rules, "dataset_rules": dataset_rules or []},
    }


OPEN_REPAIR = {"name": "open_repair_active_tenancy", "sql": "status <> 'open' OR meets('Tenancy.active')"}
REPAIRS = contract("repairs", ["job_ref", "tenancy_ref", "status"], [OPEN_REPAIR])


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("CREATE SCHEMA housing")
    c.execute(
        "CREATE TABLE housing.tenancies AS SELECT * FROM (VALUES "
        "('T1', DATE '2020-01-01', NULL, 'current'), ('T1', DATE '2020-01-01', NULL, 'current'), "
        "('T2', DATE '2020-01-01', NULL, 'notice'), ('T3', DATE '2020-01-01', DATE '2021-01-01', 'former')"
        ") t(tenancy_ref, start_date, end_date, status)"
    )
    c.execute(
        "CREATE TABLE housing.repairs AS SELECT * FROM (VALUES "
        "('J1','T1','open'), ('J2','T2','open'), ('J3','T3','open'), ('J4','T3','complete'), ('J5',NULL,'open')"
        ") t(job_ref, tenancy_ref, status)"
    )
    return c


def result(out, name="open_repair_active_tenancy"):
    return next(r for r in out["rule_results"] if r["name"] == name)


def test_a_rule_on_another_dataset_is_matched_by_the_reference(con):
    out = check_rules(DuckDBExecutor(con), "housing.repairs", REPAIRS, domain=domain())
    # J3 is open for a former tenancy, J5 names none. J4 is complete. T1 is listed twice, counted once.
    assert out["errors"] == []
    assert result(out)["failed_rows"] == 2 and out["rows_checked"] == 5


def test_changing_the_definition_changes_every_rule_that_uses_it(con):
    changed = domain(ACTIVE + " AND status <> 'notice'")
    before = check_rules(DuckDBExecutor(con), "housing.repairs", REPAIRS, domain=domain())
    after = check_rules(DuckDBExecutor(con), "housing.repairs", REPAIRS, domain=changed)
    assert (result(before)["failed_rows"], result(after)["failed_rows"]) == (2, 3)
    assert before["rules_fingerprint"] != after["rules_fingerprint"]


def test_the_definitions_own_dataset_reads_its_own_row(con):
    own = contract(
        "tenancies",
        ["tenancy_ref", "start_date", "end_date", "status"],
        [{"name": "active", "sql": "meets('Tenancy.active')"}],
        [
            {
                "name": "mostly",
                "must_be_greater_than": 0.5,
                "sql": "SELECT AVG(CASE WHEN meets('tenancy.ACTIVE') THEN 1.0 ELSE 0 END) FROM housing.tenancies",
            }
        ],
    )
    out = check_rules(DuckDBExecutor(con), "housing.tenancies", own, domain=domain())
    assert result(out, "active")["failed_rows"] == 1
    assert result(out, "mostly")["status"] == "passed" and result(out, "mostly")["value"] == 0.75


def test_an_unknown_definition_stops_its_rule_only_and_says_why(con):
    doc = contract(
        "repairs",
        ["job_ref", "tenancy_ref"],
        [{"name": "job", "sql": "job_ref IS NOT NULL"}, {"name": "typo", "sql": "meets('Tenancy.actve')"}],
    )
    out = check_rules(DuckDBExecutor(con), "housing.repairs", doc, domain=domain())
    assert result(out, "job")["status"] == "passed"
    assert result(out, "typo")["status"] == "not_evaluated"
    assert out["errors"] == [
        {"rule": "typo", "error": "The shared definition 'Tenancy.actve' is not in the domain file."}
    ]
    assert result(check_rules(DuckDBExecutor(con), "housing.repairs", doc), "typo")["status"] == "not_evaluated"


def test_the_other_dataset_missing_leaves_the_other_rules_alone(con):
    con.execute("DROP TABLE housing.tenancies")
    doc = {**REPAIRS, "quality": {"row_rules": [OPEN_REPAIR, {"name": "job", "sql": "job_ref IS NOT NULL"}]}}
    out = check_rules(DuckDBExecutor(con), "housing.repairs", doc, domain=domain())
    assert result(out, "job")["status"] == "passed" and result(out)["status"] == "not_evaluated"


def test_a_reference_column_with_another_name(con):
    con.execute("ALTER TABLE housing.repairs RENAME tenancy_ref TO tenant")
    doc = contract("repairs", ["job_ref", "tenant", "status"], [OPEN_REPAIR])
    assert (
        "has no such column"
        in check_rules(DuckDBExecutor(con), "housing.repairs", doc, domain=domain())["errors"][0]["error"]
    )
    doc["quality"]["row_rules"] = [
        {"name": OPEN_REPAIR["name"], "sql": "status <> 'open' OR meets('Tenancy.active', 'tenant')"}
    ]
    assert result(check_rules(DuckDBExecutor(con), "housing.repairs", doc, domain=domain()))["failed_rows"] == 2


def test_a_whole_table_rule_cannot_look_elsewhere():
    doc = contract(
        "repairs",
        ["tenancy_ref"],
        [],
        [{"name": "x", "sql": "SELECT COUNT(*) FROM repairs WHERE meets('Tenancy.active')"}],
    )
    _, _, problems = sd.for_check(doc, domain())
    assert "own dataset" in problems["x"]


class Memory:
    def __init__(self):
        self.kept = None

    def last(self, dataset):
        return self.kept

    def record(self, payload, *, table):
        from lakelogic.core.rule_check import memory_from_payload

        self.kept = memory_from_payload(payload, self.kept)


def test_a_check_that_reads_another_dataset_is_never_skipped(con):
    """Nothing changed in repairs, and a tenancy ended: the verdict is different."""
    con.execute("ALTER TABLE housing.repairs ADD COLUMN changed TIMESTAMP DEFAULT TIMESTAMP '2026-01-01'")
    memory = Memory()

    def run():
        return check_contract(
            REPAIRS, table="housing.repairs", duckdb_con=con, memory=memory, changed_column="changed", domain=domain()
        )

    run()
    con.execute("UPDATE housing.tenancies SET end_date = DATE '2026-01-02' WHERE tenancy_ref = 'T1'")
    out = run()
    assert out["scope"]["scope"] == "full"
    assert result(out["result"])["failed_rows"] == 3


@pytest.mark.parametrize(
    "table, expected",
    [
        ("housing.repairs", "housing.tenancies"),
        ("repairs", "tenancies"),
        ('"DB"."HOUSING"."REPAIRS"', '"DB"."HOUSING"."TENANCIES"'),
        ('"my-proj"."housing"."repairs"', '"my-proj"."housing"."tenancies"'),
        ("`c`.`s`.`repairs`", "`c`.`s`.`tenancies`"),
    ],
)
def test_the_other_dataset_is_found_beside(table, expected):
    assert sd.beside(table, "tenancies") == expected


@pytest.mark.parametrize(
    "sql, says",
    [
        ("", "Say what"),
        ("status = 'x'", None),
        ("status ~ 'A[0-9]'", None),
        ("1 = 1", "any column"),
        ("COUNT(*) > 1", "count or add"),
        ("status = (SELECT 1)", "SELECT"),
        ("status = 'x'); DROP TABLE t; --", ""),
        ("a = 1) OR (b = 2", "SQL"),
        ("a = 1 -- note", "comments"),
        ("a = 1 /* note */", "comments"),
        ("a = 1; b = 2", "SQL"),
        ("a = '--;'", None),
        ("meets('A.b')", "another definition"),
        ("status =", "SQL"),
    ],
)
def test_what_can_be_a_definition(sql, says):
    found = sd.condition_problem(sql)
    assert (found is None) if says is None else (found and says in found)


def write(tmp_path, links):
    (tmp_path / "housing" / "denodo").mkdir(parents=True)
    (tmp_path / "housing" / "_domain.yaml").write_text(yaml.safe_dump(domain()), encoding="utf-8")
    path = tmp_path / "housing" / "denodo" / "repairs.yaml"
    path.write_text(yaml.safe_dump({**REPAIRS, **({"links": links} if links else {})}), encoding="utf-8")
    return path


def test_a_contract_file_finds_its_domain_file(tmp_path, con):
    out = check_contract(str(write(tmp_path, None)), table="housing.repairs", duckdb_con=con)
    assert result(out["result"])["failed_rows"] == 2


def test_a_run_writes_the_definition_out_and_refuses_without_the_link(tmp_path):
    from lakelogic import DataProcessor

    with pytest.raises(ValueError, match="links"):
        DataProcessor(contract=str(write(tmp_path / "a", None)), engine="duckdb")
    made = DataProcessor(contract=str(write(tmp_path / "b", [{"name": "tenancies", "path": "x.csv"}])), engine="duckdb")
    sql = made.contract.quality.row_rules[0].sql
    assert "SELECT tenancy_ref FROM tenancies" in sql and "meets" not in sql


def test_a_run_on_the_definitions_own_dataset(tmp_path):
    import pandas as pd

    from lakelogic import DataProcessor

    (tmp_path / "_domain.yaml").write_text(yaml.safe_dump(domain("status <> 'former'")), encoding="utf-8")
    path = tmp_path / "tenancies.yaml"
    path.write_text(
        yaml.safe_dump(
            contract("tenancies", ["tenancy_ref", "status"], [{"name": "active", "sql": "meets('Tenancy.active')"}])
        ),
        encoding="utf-8",
    )
    out = DataProcessor(contract=str(path), engine="duckdb").run(
        pd.DataFrame({"tenancy_ref": ["T1", "T2"], "status": ["current", "former"]})
    )
    assert len(out.good) == 1 and len(out.bad) == 1


def test_a_contract_with_no_definition_is_left_as_it_is():
    doc = contract("repairs", ["a"], [{"name": "a", "sql": "a IS NOT NULL"}])
    assert sd.for_check(doc, None)[0] is doc and sd.for_run(doc) is doc


def test_vql_and_other_dialects_read_the_join():
    from lakelogic.core.denodo import to_vql

    _, lookups, _ = sd.for_check(REPAIRS, domain())
    vql = to_vql(f"SELECT COUNT(*) AS n FROM {sd.with_lookups('housing.repairs', lookups, 'housing.repairs')}")
    assert "housing.tenancies" in vql and "LEFT JOIN" in vql
