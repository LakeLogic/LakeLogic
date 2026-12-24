"""The data catalogue built from contracts (``lakelogic catalogue``)."""

import json
import re

import pytest
from typer.testing import CliRunner

from lakelogic.cli.main import app
from lakelogic.core.catalogue import MARKER, CatalogueError, build_catalogue, load_folder, render_html, write_catalogue

DOMAIN = """
domain: sales
ownership:
  business_owner: {name: Sales Director}
  data_steward: {name: Ada Byte, email: ada@example.com}
retention: {gold: P7Y, silver: P1Y}
products:
- id: orders
  name: Orders
  description: Every order.
  lifecycle: active
  expected_outputs:
  - {id: gold_fact_order, name: Gold Fact Order}
  - {id: gold_missing, name: Gold Missing}
concepts:
  Order: {definition: A customer purchase., identifier: order_id, also_called: [Purchase]}
  Order line: {definition: One product on an order.}
relationships:
- {from: Order, verb: contains, to: Order line}
- {from: Order, verb: is placed by, to: Customer}
"""
SILVER = """
info: {title: Silver — Order, table_name: '{silver_layer}_shop_order', target_layer: silver, system: shop}
model:
  fields:
  - {name: order_id, type: string, description: The order.}
  - {name: email, type: string, pii: true}
primary_key: [order_id]
quality:
  row_rules:
  - not_null: order_id
"""
GOLD = """
version: 1.2.0
info:
  title: Gold — Fact Order
  table_name: '{gold_layer}_fact_order'
  target_layer: gold
  system: shop
  description: 'grain: one row per order | day'
source: {type: table, path: 'table:{silver_root}.{silver_layer}_shop_order'}
model:
  fields:
  - {name: order_id, type: string, description: The order.}
  - {name: amount, type: decimal, description: '<script>alert(1)</script>'}
primary_key: order_id
quality:
  on_dataset_failure: stop
  dataset_rules:
  - {name: amount_known, sql: SELECT 1, description: Every amount is there.}
metrics:
- {name: Order value, expression: SUM(amount), description: Value of order lines.}
downstream:
- {type: dashboard, name: Sales board, platform: powerbi}
"""


@pytest.fixture
def estate(tmp_path):
    root = tmp_path / "contracts"
    for rel, text in {
        "sales/_domain.yaml": DOMAIN,
        "sales/shop/contracts/silver/silver_shop_order.yaml": SILVER,
        "sales/shop/contracts/gold/gold_fact_order.yaml": GOLD,
    }.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


def build(root):
    return build_catalogue(**load_folder(str(root)))


def pick(cat, kind, name):
    return next(i for i in cat["items"] if (i["kind"], i["name"]) == (kind, name))


def test_a_metric_page_says_what_the_contract_says(estate):
    cat = build(estate)
    metric, gold, silver = (
        pick(cat, "metric", "Order value"),
        pick(cat, "dataset", "Fact Order"),
        pick(cat, "dataset", "Order"),
    )
    assert metric["expression"] == "SUM(amount)"
    # "Order line" is what the text says; "Order" still appears on its own in the name.
    assert [t for t in metric["terms"]] == [pick(cat, "term", "Order line")["id"], pick(cat, "term", "Order")["id"]]
    assert metric["dataset"] == gold["id"]
    assert gold["reads"] == [silver["id"]] and silver["used_by"] == [gold["id"]]
    assert gold["rules"] == [
        {"name": "Amount known", "description": "Every amount is there.", "effect": "Nothing is written"}
    ]
    assert (gold["retention"], gold["version"], gold["key"]) == ("7 years", "1.2.0", ["order_id"])
    assert silver["rules"][0] == {
        "name": "Not null: order_id",
        "description": None,
        "effect": "Failing rows are set aside",
    }
    assert [f["personal"] for f in silver["fields"]] == [False, True]


def test_unknown_is_said_and_never_filled_in(estate):
    cat = build(estate)
    gaps = {g["title"]: (g["count"], g["total"]) for g in cat["gaps"]}
    assert gaps["Fields without a description"] == (1, 4)
    assert gaps["Business owners with no contact given"] == (1, 1)
    assert gaps["Data products naming an output that does not exist"] == (1, 1)
    assert pick(cat, "product", "Orders")["missing_outputs"] == ["Gold Missing"]
    links = pick(cat, "term", "Order")["links"]
    assert links[1]["to"] == "Customer" and links[1]["to_id"] is None


def test_no_domain_file_still_gives_a_catalogue(tmp_path):
    (tmp_path / "orders.yaml").write_text(
        "dataset: orders\nmodel: {fields: [{name: id, type: string}]}\n", encoding="utf-8"
    )
    cat = build(tmp_path)
    assert [(i["name"], i["domain"], i["owner"]) for i in cat["items"]] == [("Orders", "general", None)]
    assert cat["domains"][0]["owner"] is None


def test_the_same_table_name_in_two_places_is_not_guessed(estate):
    for domain in ("east", "west"):
        path = estate / domain / "silver_shared.yaml"
        path.parent.mkdir()
        path.write_text("dataset: silver_shared\nmodel: {fields: [{name: id}]}\n", encoding="utf-8")
    gold = estate / "sales/shop/contracts/gold/gold_fact_order.yaml"
    gold.write_text(GOLD.replace("{silver_layer}_shop_order", "silver_shared"), encoding="utf-8")
    assert pick(build(estate), "dataset", "Fact Order")["reads"] == []


def test_same_names_get_their_own_files(estate):
    copy = estate / "sales/shop/contracts/gold/gold_fact_order_2.yaml"
    copy.write_text(GOLD.replace("fact_order'", "fact_order_2'"), encoding="utf-8")
    items = build(estate)["items"]
    assert len({i["id"] for i in items}) == len({i["path"] for i in items}) == len(items)


def test_an_unreadable_contract_stops_and_is_named(estate):
    (estate / "sales/broken.yaml").write_text("model: [unclosed", encoding="utf-8")
    with pytest.raises(CatalogueError, match="broken.yaml"):
        load_folder(str(estate))


def test_input_order_changes_nothing(estate):
    loaded = load_folder(str(estate))
    a = build_catalogue(**loaded)
    loaded["contracts"].reverse()
    assert json.dumps(a) == json.dumps(build_catalogue(**loaded))


def test_writing_again_changes_nothing_then_only_what_changed(estate, tmp_path):
    out = tmp_path / "out"
    first = write_catalogue(build(estate), str(out))
    assert first["written"] and write_catalogue(build(estate), str(out)) == {
        "written": 0,
        "unchanged": first["written"],
        "removed": 0,
    }
    before = {p: p.read_text(encoding="utf-8") for p in out.rglob("*.md")}
    silver = estate / "sales/shop/contracts/silver/silver_shop_order.yaml"
    silver.write_text(SILVER.replace("description: The order.", "description: The order number."), encoding="utf-8")
    write_catalogue(build(estate), str(out))
    changed = [p.name for p, text in before.items() if p.read_text(encoding="utf-8") != text]
    assert changed == ["order.md"]


def test_a_removed_metric_takes_its_page_and_leaves_other_files(estate, tmp_path):
    out = tmp_path / "out"
    write_catalogue(build(estate), str(out))
    page, mine = out / "sales/metrics/order-value.md", out / "sales/notes.md"
    mine.write_text("# My notes\n", encoding="utf-8")
    assert page.exists()
    gold = estate / "sales/shop/contracts/gold/gold_fact_order.yaml"
    gold.write_text(GOLD.split("metrics:")[0], encoding="utf-8")
    assert write_catalogue(build(estate), str(out))["removed"] == 1
    assert not page.exists() and mine.exists()


def test_a_file_someone_else_wrote_is_never_overwritten(estate, tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    (out / "README.md").write_text("# Ours\n", encoding="utf-8")
    with pytest.raises(CatalogueError, match="README.md"):
        write_catalogue(build(estate), str(out))
    assert [p.name for p in out.iterdir()] == ["README.md"]


def test_markdown_links_resolve_and_text_cannot_break_the_page(estate, tmp_path):
    out = tmp_path / "out"
    write_catalogue(build(estate), str(out))
    for page in out.rglob("*.md"):
        text = page.read_text(encoding="utf-8")
        assert text.startswith(MARKER) and "<script" not in text
        for href in re.findall(r"\]\(([^)]+)\)", text):
            assert (page.parent / href).resolve().is_file(), (page, href)
    assert "One row per order \\| day" in (out / "sales/datasets/fact-order.md").read_text(encoding="utf-8")


def test_the_website_loads_nothing_and_holds_contract_text_safely(estate):
    page = render_html(build(estate))
    assert "<script>alert(1)" not in page
    assert not re.search(r"(src|href)=[\"']https?:|@import|url\(", page)
    data = re.search(r'id="data">(.*?)</script>', page, re.S).group(1)
    assert json.loads(data)["title"] == "Data catalogue"


def test_the_command(estate, tmp_path):
    out = tmp_path / "site"
    result = CliRunner().invoke(
        app, ["catalogue", str(estate), "--out", str(out), "--format", "html", "--title", "Shop"]
    )
    assert result.exit_code == 0, result.output
    assert [p.name for p in out.iterdir()] == ["index.html"] and "<title>Shop</title>" in (
        out / "index.html"
    ).read_text(encoding="utf-8")
    empty = tmp_path / "empty"
    empty.mkdir()
    assert CliRunner().invoke(app, ["catalogue", str(empty)]).exit_code == 1


def test_json_holds_the_same_catalogue_and_can_be_written_again(estate, tmp_path):
    out, cat = tmp_path / "out", build(estate)
    write_catalogue(cat, str(out), ("json",))
    data = json.loads((out / "catalogue.json").read_text(encoding="utf-8"))
    assert data.pop("generated_by") and data == cat
    write_catalogue({**cat, "title": "New"}, str(out), ("json",))
    (out / "catalogue.json").write_text("{}", encoding="utf-8")
    with pytest.raises(CatalogueError):
        write_catalogue(cat, str(out), ("json",))
