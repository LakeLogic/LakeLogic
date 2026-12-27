"""The exported ontology never says a rate adds up."""

import pytest

from lakelogic.core.business_map import metric_additivity

RATIO = {"name": "On time rate", "type": "ratio", "numerator": "On time", "denominator": "Decided"}


def test_a_ratio_never_adds_up_whatever_it_declares():
    assert metric_additivity(RATIO, "COUNT(a) / NULLIF(COUNT(b), 0)") == "non_additive"
    assert metric_additivity({**RATIO, "additivity": "additive"}, "COUNT(a) / COUNT(b)") == "non_additive"


def test_a_declared_balance_stays_a_balance():
    assert metric_additivity({"additivity": "semi_additive"}, "SUM(balance)") == "semi_additive"


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("SUM(amount)", "additive"),
        ("COUNT(*)", "additive"),
        ("SUM(pence) / 100", "additive"),
        ("COUNT(DISTINCT claim_id)", "additive"),
        ("COUNT(DISTINCT customer_id)", "non_additive"),
        ("AVG(days)", "non_additive"),
        ("100.0 * SUM(a) / NULLIF(SUM(b), 0)", "non_additive"),
        ("not ( sql", "non_additive"),
    ],
)
def test_an_expression_is_read_by_its_aggregates(expression, expected):
    assert metric_additivity({}, expression, ["claim_id"]) == expected
