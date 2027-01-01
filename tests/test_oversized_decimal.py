"""One number too big for its decimal column is set aside; it never stops the load.

Polars raises on a float that does not fit a Decimal even with ``strict=False``. That stopped the
test data generator, and with it the design check of any table with a small decimal such as a
VAT rate held as ``decimal(5,4)`` (2026-12-30).
"""

from decimal import Decimal

import polars as pl
import pytest
import yaml

from lakelogic import DataGenerator, DataProcessor
from lakelogic.engines.polars import PolarsAdapter

RATE = pl.Decimal(5, 4)


@pytest.mark.parametrize("kind", [pl.Float32, pl.Float64])
def test_a_float_that_does_not_fit_is_empty(kind):
    df = pl.DataFrame({"v": [0.25, 120.0, -120.0, 9.99999, float("nan"), float("inf"), None]}, schema={"v": kind})
    got = df.select(PolarsAdapter._cast_as(pl.col("v"), kind, RATE))["v"].to_list()
    assert got == [Decimal("0.2500"), None, None, None, None, None, None]


def test_a_very_small_float_keeps_its_value():
    df = pl.DataFrame({"v": [0.00001, 1e-7]})
    got = df.select(PolarsAdapter._cast_as(pl.col("v"), pl.Float64, pl.Decimal(18, 8)))["v"].to_list()
    assert got == [Decimal("0.00001000"), Decimal("0.00000010")]


def _contract(tmp_path):
    path = tmp_path / "invoice.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "version": "1.0.0",
                "info": {"title": "invoice"},
                "dataset": "invoice",
                "model": {
                    "fields": [{"name": "invoice_id", "type": "integer"}, {"name": "vat_rate", "type": "decimal(5,4)"}]
                },
            }
        ),
        encoding="utf-8",
    )
    return str(path)


@pytest.mark.parametrize("seed", range(6))
def test_the_generator_makes_bad_rows_for_a_small_decimal(tmp_path, seed):
    df = DataGenerator(_contract(tmp_path), seed=seed).generate(rows=40, invalid_ratio=0.5, output_format="polars")
    assert df.height == 40
    assert df.schema["vat_rate"] == RATE


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_only_the_row_that_does_not_fit_is_set_aside(tmp_path, engine):
    rows = pl.DataFrame({"invoice_id": [1, 2, 3], "vat_rate": [0.2, 120.0, 0.05]})
    result = DataProcessor(contract=_contract(tmp_path), engine=engine).run(rows)
    assert (result.good_count, result.bad_count) == (2, 1)
