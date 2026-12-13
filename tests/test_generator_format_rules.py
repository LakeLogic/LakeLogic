"""Generated rows follow the format rules a contract writes in SQL: a job reference that must look
like AA-99999 used to come out as JOB-3505, so every row of the table was rejected."""

import re

import pytest
import yaml

from lakelogic.core.generator import DataGenerator, _sql_rule_constraints
from lakelogic.core.profile_formats import KNOWN_FORMATS, pattern_of_shape


def _rows(sql, name="ref", n=60, ratio=0.0, required=True):
    doc = {
        "version": "1.0.0",
        "info": {"title": "T", "table_name": "t"},
        "dataset": "t",
        "model": {"fields": [{"name": name, "type": "string", "required": required}]},
        "quality": {"row_rules": [{"name": "f", "sql": sql}]},
    }
    frame = DataGenerator(yaml.safe_dump(doc), seed=7, use_faker=True).generate(
        rows=n, invalid_ratio=ratio, output_format="polars"
    )
    return frame[name].to_list()


SHAPE = pattern_of_shape("AA-99999")


@pytest.mark.parametrize(
    "sql",
    [
        f"ref IS NULL OR ref RLIKE '{SHAPE}'",
        f"ref RLIKE '{SHAPE}'",
        f"REGEXP_LIKE(ref, '{SHAPE}')",
        f"ref IS NULL OR REGEXP_MATCHES(ref, '{SHAPE}')",
        "ref ~ '[A-Z]{2}-[0-9]{5}'",
        "REGEXP_FULL_MATCH(ref, '[A-Z]{2}-[0-9]{5}')",
    ],
)
def test_values_follow_the_pattern_however_the_rule_is_written(sql):
    values = [v for v in _rows(sql) if v is not None]
    assert len(values) > 40 and all(re.fullmatch("[A-Z]{2}-[0-9]{5}", v) for v in values)
    assert len(set(values)) > 40


@pytest.mark.parametrize("key", sorted(KNOWN_FORMATS))
def test_every_known_format_is_followed(key):
    pattern = KNOWN_FORMATS[key]["pattern"]
    values = [v for v in _rows(f"{key} IS NULL OR {key} RLIKE '{pattern}'", name=key) if v is not None]
    assert values and all(re.search(pattern, v) for v in values)


def test_an_email_reads_like_one():
    pattern = KNOWN_FORMATS["email"]["pattern"]
    assert all("." in v.split("@")[1] and len(v) > 8 for v in _rows(f"email RLIKE '{pattern}'", name="email"))


def test_rule_breaking_rows_still_break_it():
    values = _rows(f"ref RLIKE '{SHAPE}'", ratio=0.3)
    assert any(v is None or not re.search(SHAPE, v) for v in values)


def test_a_pattern_the_generator_cannot_follow_is_never_answered_with_a_wrong_claim():
    generator = DataGenerator("version: 1.0.0\ninfo: {title: T}\nmodel: {fields: [{name: a, type: string}]}\n", seed=1)
    assert generator._generate_from_regex(r"^(?=x)[a-c]{3}$") is None


def test_what_the_rule_asks_is_read_with_its_null_guard():
    assert _sql_rule_constraints("a IS NULL OR a RLIKE '^x$'")[0] == (("a", "regex_match", "^x$"),)
    assert ("a", "not_null", True) in _sql_rule_constraints("a RLIKE '^x$'")[0]
    assert _sql_rule_constraints("a NOT RLIKE '^x$'")[0] == ()
    assert _sql_rule_constraints("a RLIKE '^x$' OR b > 1")[0] == ()


@pytest.mark.parametrize(
    "cast", ["TRY_CAST(rent AS DOUBLE)", "CAST(rent AS DECIMAL(18, 2))", "SAFE_CAST(rent AS FLOAT64)"]
)
def test_a_range_on_a_number_cast_is_the_range_of_the_column(cast):
    read = _sql_rule_constraints(f"rent IS NULL OR {cast} BETWEEN 0 AND 1000")[0]
    assert read == (("rent", "min", 0), ("rent", "max", 1000))
    values = [float(v) for v in _rows(f"rent IS NULL OR {cast} BETWEEN 0 AND 1000", name="rent") if v is not None]
    assert values and all(0 <= v <= 1000 for v in values)
