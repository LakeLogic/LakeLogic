"""A Polars run computes each stage once, however many rules and counts read it.

Each row count, each dataset rule and each side of the result used to run the whole plan again:
50,000 rows took 3 seconds, and every extra dataset rule added another pass (2026-12-20).
"""

import polars as pl
import pytest

from lakelogic import DataProcessor


def _run(dataset_rules, steps):
    passes = []

    def seen(frame):
        if frame.height:  # planning may call this with an empty frame
            passes.append(frame.height)
        return frame

    rows = pl.DataFrame({"id": ["1", "2", "3", "x"], "amt": ["1.50", "-2.00", "3.25", "4.00"]})
    contract = {
        "version": "1.0",
        "info": {"title": "t", "version": "1.0"},
        "dataset": "orders",
        "model": {"fields": [{"name": "id", "type": "integer"}, {"name": "amt", "type": "decimal(18,2)"}]},
        "quality": {
            "row_rules": [{"name": "positive", "sql": "amt > 0"}]
            + ([{"name": "net_small", "sql": "net < 2", "phase": "post"}] if steps else []),
            "dataset_rules": [
                {"name": f"rows_{i}", "sql": "SELECT COUNT(*) FROM {dataset}", "must_be_greater_than": 0}
                for i in range(dataset_rules)
            ],
        },
    }
    if steps:
        contract["transformations"] = [
            {"phase": "pre", "sql": "SELECT * FROM source WHERE amt <> '99'"},
            {"phase": "post", "derive": {"field": "net", "sql": "amt - 1"}},
        ]
    processor = DataProcessor(contract=contract, engine="polars")
    source = rows.lazy().map_batches(seen, schema=rows.schema)
    good, bad = processor.adapter.execute(source)
    return len(passes), good, bad, processor.adapter


@pytest.mark.parametrize("steps", [False, True], ids=["rules only", "with transforms"])
def test_more_rules_do_not_mean_more_passes(steps):
    few, *_ = _run(0, steps)
    many, *_ = _run(6, steps)
    # One to count the source, one to compute.
    assert few == many <= 2


def test_the_split_and_the_step_counts_are_right():
    _, good, bad, adapter = _run(2, True)
    assert good["id"].to_list() == [1] and bad.height == 3
    assert bad["quarantine_state"].to_list() == ["active"] * 3
    reasons = sorted(" ".join(r) for r in bad[adapter.ERROR_COLUMN].to_list())
    assert [w in r for w, r in zip(("net_small", "positive", "Type Mismatch"), reasons)] == [True] * 3
    assert not [c for c in good.columns if c.startswith(("_rule_", "__type_err", "_post_rule_"))]
    counts = {t.step: (t.input_rows, t.output_rows) for t in adapter.trace}
    assert counts["Schema Enforcement"] == (4, 4) and counts["Post-Transformations"] == (2, 2)
