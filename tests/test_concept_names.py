"""A concept name nothing defines gives one warning with both ways to fix it, and stops nothing."""

import polars as pl
import pytest
import yaml
from typer.testing import CliRunner

from lakelogic import DataProcessor
from lakelogic.cli.main import app
from lakelogic.core.concept_names import undefined_concepts, warnings_for

SALES = {
    "domain": "sales",
    "concepts": {"Order": {"definition": "A sale", "also_called": ["Purchase"]}, "City": {"definition": "A place"}},
    "relationships": [{"from": "Order", "verb": "includes", "to": "Order line", "cardinality": "one_to_many"}],
}
FINANCE = {"domain": "finance", "concepts": {"Invoice": {"definition": "A bill"}}}


def contract(*metrics, **more):
    return {
        "version": "1.0.0",
        "dataset": "orders",
        "info": {"title": "Orders", "table_name": "orders", "target_layer": "gold", "owner": "a", "version": "1.0.0"},
        "model": {"fields": [{"name": "id", "type": "string"}]},
        "metrics": [{"name": n, "expression": "COUNT(id)", "of": of} for n, of in metrics],
        **more,
    }


@pytest.fixture
def estate(tmp_path):
    def write(doc, sales=SALES):
        for name, domain in (("sales", sales), ("finance", FINANCE)):
            (tmp_path / name).mkdir(exist_ok=True)
            if domain is not None:
                (tmp_path / name / "_domain.yaml").write_text(yaml.safe_dump(domain), encoding="utf-8")
        path = tmp_path / "sales" / "shop" / "gold" / "orders.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(doc), encoding="utf-8")
        return path

    return write


def test_one_warning_per_name_says_who_uses_it_and_both_fixes(estate):
    doc = contract(("Sales", "City day"), ("Trips", "City day"), ("Orders", "Order"))
    (only,) = warnings_for(doc, estate(doc))
    assert '"City day" is not a defined concept' in only
    assert "metric 'Sales', metric 'Trips'" in only
    assert "Add it under concepts in _domain.yaml, or choose another concept." in only


@pytest.mark.parametrize("name", ["Order", "order", "Purchase", "Invoice", None, ""])
def test_a_defined_name_gives_none(name, estate):
    doc = contract(("Total", name))
    assert warnings_for(doc, estate(doc)) == [], "own name, any case, another name, or a neighbouring domain's"


def test_a_plural_suggests_the_concept():
    (found,) = undefined_concepts(contract(("Total", "orders")), [SALES])
    assert found["did_you_mean"] == "Order"


def test_entity_and_identifies_are_names_too():
    doc = contract(entity="Basket", model={"fields": [{"name": "till_id", "type": "string", "identifies": "Till"}]})
    assert {f["name"]: f["used_by"] for f in undefined_concepts(doc, [SALES])} == {
        "Basket": ["entity"],
        "Till": ["field 'till_id'"],
    }


def test_an_estate_with_no_concepts_is_not_told_about_every_name(estate):
    assert undefined_concepts(contract(("Total", "Order")), [{"domain": "sales"}]) == []


def test_no_domain_file_or_a_broken_one_says_nothing(tmp_path, estate):
    doc = contract(("Total", "City day"))
    assert warnings_for(doc, tmp_path / "alone.yaml") == []
    path = estate(doc)
    (tmp_path / "sales" / "_domain.yaml").write_text("concepts: [unclosed", encoding="utf-8")
    assert warnings_for(doc, path) == []


@pytest.mark.parametrize("mode", ["fail", "warn", "strict"])
def test_a_run_finishes_and_keeps_the_warning(mode, estate, monkeypatch):
    monkeypatch.setenv("LAKELOGIC_ON_CONTRACT_MISTAKE", mode)
    processor = DataProcessor(contract=str(estate(contract(("Sales", "City day")))), engine="polars")
    result = processor.run(pl.DataFrame({"id": ["1"]}))
    assert len(result.good) == 1
    assert [w for w in processor._contract_warnings if "City day" in w]


def test_validate_warns_and_still_passes(estate, tmp_path):
    done = CliRunner().invoke(app, ["validate", "-c", str(estate(contract(("Sales", "City day"))))])
    assert done.exit_code == 0, done.output
    assert "City day" in done.output
    done = CliRunner().invoke(app, ["validate", "-c", str(tmp_path / "sales" / "_domain.yaml")])
    assert done.exit_code == 0 and '"Order line" is not a defined concept' in done.output
