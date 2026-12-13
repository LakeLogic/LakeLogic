"""Spark gives the same people the same ids as Polars, with everything kept in Delta tables."""

from __future__ import annotations

import polars as pl
import pytest

from lakelogic import DataProcessor
from lakelogic.core import match_tables as mt
from tests.test_record_matching import E, R, contract, decide, golden, ids, residents, results, run


@pytest.fixture
def spark():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    for name in ("match_spark_log", "match_spark_gold"):
        spark.sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")
        spark.sql(f"CREATE SCHEMA {name}")
    yield spark
    for name in ("match_spark_log", "match_spark_gold"):
        spark.sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def _rows(frame) -> pl.DataFrame:
    return pl.DataFrame([r.asDict() for r in frame.collect()], infer_schema_length=None)


def test_spark_agrees_with_polars_and_its_tables_remember(tmp_path, spark):
    here = run(contract(tmp_path))
    doc = contract(tmp_path)
    doc["metadata"] = {
        "run_log_backend": "spark",
        "run_log_table": "match_spark_log.lakelogic_run_log",
        "domain": "residents",
    }
    doc["materialization"] = {
        "strategy": "overwrite",
        "format": "delta",
        "target_path": "table:match_spark_gold.gold_person_link",
    }
    source = spark.createDataFrame(
        residents().to_dicts(),
        schema=(
            "resident_id string, first_name string, last_name string, date_of_birth date, uprn string, email string"
        ),
    )

    def once(document, frame):
        processor = DataProcessor(engine="spark", contract=document)
        out = processor.run(frame)
        processor.materialize(out.good, out.bad)
        return _rows(out.good)

    there = once(doc, source)
    assert ids(there) == ids(here) and results(there) == results(here)
    assert {str(r["date_of_birth"]) for r in there.to_dicts() if r["record_key"] == "E1"} == {"1980-03-04"}

    decide(doc, "4", "E4", "same")
    once(doc, source)
    table = spark.table("match_spark_gold.gold_person_link")
    assert table.count() == 13  # overwritten, not added to
    who = ids(_rows(table))
    assert who[(R, "4")] == who[(E, "E4")]
    assert {k: v for k, v in who.items() if k[1] not in ("4", "E4")} == {
        k: v for k, v in ids(here).items() if k[1] not in ("4", "E4")
    }
    runs = mt.read_evidence_rows("match_runs", doc["metadata"], "spark", match_name="person")
    assert len(runs) == 2 and max(r["decisions_applied"] for r in runs) == 1

    people = once(golden(), table).sort("person_id")
    again = run(golden(), _rows(table)).sort("person_id")
    names = ["person_id", "first_name", "last_name", "email", "uprn", "record_count", "source_count"]
    assert people.select(names).to_dicts() == again.select(names).to_dicts()


def test_an_erasure_request_clears_the_spark_tables(tmp_path, spark):
    """The Databricks and Fabric path: the tables are updated and deleted from with SQL."""
    from types import SimpleNamespace

    from lakelogic.pipeline.runner import LakehousePipeline

    doc = contract(tmp_path)
    doc["metadata"] = {
        "run_log_backend": "spark",
        "run_log_table": "match_spark_log.lakelogic_run_log",
        "domain": "residents",
    }
    target = "match_spark_gold.gold_person_link"
    doc["materialization"] = {"strategy": "overwrite", "format": "delta", "target_path": f"table:{target}"}
    for f in doc["model"]["fields"]:
        f["pii"] = f["name"] in ("first_name", "last_name", "email")
    source = spark.createDataFrame(
        residents().to_dicts(),
        schema="resident_id string, first_name string, last_name string, date_of_birth date, uprn string, email string",
    )
    processor = DataProcessor(engine="spark", contract=doc)
    out = processor.run(source)
    processor.materialize(out.good, out.bad)

    p = LakehousePipeline.__new__(LakehousePipeline)
    p.run_id, p.engine, p.spark = "run-1", "spark", spark
    contracts = [SimpleNamespace(entity="link", layer="gold", contract_dict=doc)]
    p.registry = SimpleNamespace(domain="residents", system="housing", get_active_contracts=lambda: contracts)
    p._resolve_erasure_strategy = lambda d, default: default
    assert p._execute_gdpr_pass(contracts, "resident_id", ["1"], "nullify", "", False)["failed"] == 0

    names = {r["record_key"]: r["first_name"] for r in spark.table(target).collect()}
    assert names["1"] is None and names["E1"] == "aisha" and names["2"] == "Robert"
    assert (R, "1") not in mt.read_members("person", doc["metadata"], "spark")[0]
    assert (R, "2") in mt.read_members("person", doc["metadata"], "spark")[0]
