from lakelogic.core.models import DataContract, to_odcs


# ─────────────────────────────────────────────────────────────────────────────
# Full ODCS v3.x compliance
# ─────────────────────────────────────────────────────────────────────────────

REAL_ODCS_V3 = {
    "apiVersion": "v3.0.2",
    "kind": "DataContract",
    "id": "urn:lakelogic:silver:customers",
    "name": "customers",
    "version": "2.1.0",
    "status": "active",
    "tenant": "acme",
    "domain": "customer",
    "dataProduct": "customer-360",
    "tags": ["gold-source", "gdpr"],
    "description": {
        "purpose": "Curated customer master.",
        "usage": "Serves the customer-360 product.",
        "limitations": "EU customers only.",
    },
    "team": [
        {"username": "dana.owner@acme.io", "role": "owner"},
        {"username": "sam.steward@acme.io", "role": "steward"},
    ],
    "slaProperties": [
        {"property": "frequency", "value": 1, "unit": "d"},
        {"property": "retention", "value": 90, "unit": "d"},
    ],
    "servers": [
        {
            "server": "prod-adls",
            "type": "azure",
            "environment": "prod",
            "location": "abfss://silver@acme.dfs.core.windows.net/customers",
            "format": "delta",
        }
    ],
    "schema": [
        {
            "name": "customers",
            "physicalName": "silver_customers",
            "physicalType": "table",
            "description": "One row per customer.",
            "properties": [
                {
                    "name": "customer_id",
                    "logicalType": "integer",
                    "required": True,
                    "primaryKey": True,
                    "primaryKeyPosition": 1,
                    "description": "Surrogate key.",
                },
                {
                    "name": "email",
                    "logicalType": "string",
                    "required": True,
                    "classification": "PII",
                    "quality": [
                        {
                            "type": "library",
                            "rule": "nullCount",
                            "mustBe": 0,
                            "description": "email not null",
                        }
                    ],
                },
                {
                    "name": "status",
                    "logicalType": "string",
                    "quality": [
                        {
                            "type": "library",
                            "rule": "validValues",
                            "validValues": ["active", "churned", "prospect"],
                            "description": "status domain",
                        }
                    ],
                },
                {
                    "name": "lifetime_value",
                    "logicalType": "number",
                    "classification": "confidential",
                },
                {
                    "name": "signup_date",
                    "logicalType": "date",
                    "partitioned": True,
                    "partitionKeyPosition": 1,
                },
            ],
            "quality": [
                {
                    "type": "sql",
                    "query": "SELECT COUNT(*) FROM silver_customers",
                    "mustBeGreaterThan": 0,
                    "description": "table not empty",
                },
                {
                    "type": "sql",
                    "query": "lifetime_value >= 0",
                    "description": "ltv non-negative",
                },
            ],
        }
    ],
    "customProperties": {
        "lakelogic": {
            "tier": "silver",
            "source": {"type": "landing", "path": "abfss://bronze/customers", "format": "parquet"},
            "materialization": {"strategy": "merge"},
        }
    },
}


def test_odcs_v3_full_import():
    """A real ODCS v3.x contract imports into an executable LakeLogic contract."""
    contract = DataContract(**REAL_ODCS_V3)

    # Fundamentals: version is the CONTRACT version (not apiVersion); spec preserved.
    assert contract.version == "2.1.0"
    assert contract.metadata["odcs_api_version"] == "v3.0.2"
    assert contract.info.title == "customers"
    assert contract.info.domain == "customer"
    assert "Curated customer master" in contract.info.description
    # team[] → owner (first member's username)
    assert contract.info.owner == "dana.owner@acme.io"

    # schema[].properties[] → model.fields with logicalType mapping
    names = [f.name for f in contract.model.fields]
    assert names == ["customer_id", "email", "status", "lifetime_value", "signup_date"]
    by_name = {f.name: f for f in contract.model.fields}
    assert by_name["customer_id"].type == "integer"
    assert by_name["customer_id"].required is True
    assert by_name["lifetime_value"].type == "double"  # number → double
    assert by_name["signup_date"].type == "timestamp"  # date → timestamp

    # primaryKey → ordered primary_key
    assert contract.primary_key == ["customer_id"]

    # classification → PII / sensitive + masking default
    assert by_name["email"].pii is True
    assert by_name["email"].masking is not None
    assert by_name["lifetime_value"].sensitive is True

    # partitioned → materialization.partition_by (merged with custom override)
    assert contract.materialization.partition_by == ["signup_date"]
    assert contract.materialization.strategy == "merge"  # from customProperties.lakelogic

    # quality: property library nullCount → row NOT NULL rule
    row_sql = [getattr(r, "sql", None) for r in contract.quality.row_rules]
    assert any("email IS NOT NULL" in (s or "") for s in row_sql)
    # validValues → IN (...) row rule
    assert any("status IN (" in (s or "") for s in row_sql)
    # schema sql predicate → row rule
    assert any("lifetime_value >= 0" in (s or "") for s in row_sql)
    # schema sql aggregate w/ operator → dataset rule with threshold
    ds = contract.quality.dataset_rules
    assert any(getattr(r, "must_be_greater_than", None) == 0 for r in ds)

    # slaProperties frequency → service_levels.freshness
    assert contract.service_levels.freshness == "1d"

    # customProperties.lakelogic execution context wins
    assert contract.tier == "silver"
    assert contract.source.path == "abfss://bronze/customers"
    assert contract.source.format == "parquet"


def test_odcs_multiple_schema_objects_selects_matching():
    """With multiple schema objects, LakeLogic picks the one matching name/id."""
    payload = {
        "apiVersion": "v3.0.2",
        "kind": "DataContract",
        "name": "orders",
        "version": "1.0.0",
        "schema": [
            {"name": "customers", "properties": [{"name": "customer_id", "logicalType": "integer"}]},
            {"name": "orders", "properties": [{"name": "order_id", "logicalType": "integer"}]},
        ],
    }
    contract = DataContract(**payload)
    assert [f.name for f in contract.model.fields] == ["order_id"]


def test_odcs_parser_intercepts_and_converts():
    """Test that a pure ODCS dictionary is successfully parsed into a LakeLogic DataContract."""
    odcs_payload = {
        "kind": "DataContract",
        "apiVersion": "v3.1.0",
        "dataset": "customers_silver",
        "schema": [
            {"name": "customer_id", "type": "integer", "required": True},
            {"name": "email", "type": "string", "pii": True},
            {"name": "created_at", "type": "timestamp"},
        ],
        "customProperties": {
            "lakelogic": {
                "tier": "silver",
                "source": {"type": "landing", "path": "s3://bronze/customers", "format": "parquet"},
                "materialization": {"strategy": "merge"},
            }
        },
    }

    contract = DataContract(**odcs_payload)

    # Assert ODCS fields mapped beautifully
    assert contract.version == "v3.1.0"
    assert contract.info.title == "customers_silver"
    assert contract.tier == "silver"

    # Assert schema mapped to model.fields
    assert contract.model is not None
    assert len(contract.model.fields) == 3
    assert contract.model.fields[0].name == "customer_id"
    assert contract.model.fields[0].type == "integer"
    assert contract.model.fields[0].required is True
    assert contract.model.fields[1].name == "email"
    assert contract.model.fields[1].pii is True
    assert contract.model.fields[2].name == "created_at"

    # Assert LakeLogic pipeline specifics were lifted out of customProperties
    assert contract.source.path == "s3://bronze/customers"
    assert contract.source.format == "parquet"
    assert contract.materialization.strategy == "merge"


def test_lakelogic_native_skips_interceptor():
    """Test that standard LakeLogic contracts bypass the ODCS parser."""
    native_payload = {
        "version": "1.0",
        "info": {"title": "lakelogic-native"},
        "tier": "bronze",
        "dataset": "test-set",  # Even with 'dataset' present, lack of `kind: DataContract` halts parser
        "model": {"fields": [{"name": "id", "type": "integer"}]},
    }

    contract = DataContract(**native_payload)
    assert contract.version == "1.0"
    assert contract.info.title == "lakelogic-native"
    assert contract.tier == "bronze"


def test_odcs_partial_payload():
    """Test ODCS payload with missing schema or missing extension blocks."""
    odcs_payload = {"kind": "DataContract", "apiVersion": "v1.2", "dataset": "headless_contract"}

    # Because there are missing parts, Pydantic should still try its best,
    # but since LakeLogic allows no tier/source in libraries, it should parse.
    contract = DataContract(**odcs_payload)
    assert contract.version == "v1.2"
    assert contract.info.title == "headless_contract"
    assert contract.tier is None
    assert contract.model is None


def test_odcs_legacy_docs_example_still_parses():
    """The simplified example documented in docs/odcs.md must remain executable."""
    docs_example = {
        "kind": "DataContract",
        "apiVersion": "v3.1.0",
        "dataset": "customers",
        "schema": [
            {"name": "id", "type": "integer", "required": True, "description": "Primary customer ID"},
            {"name": "email", "type": "string", "pii": True, "required": True},
        ],
        "customProperties": {
            "lakelogic": {
                "tier": "silver",
                "source": {"type": "landing", "path": "s3://landing/customers/", "format": "parquet"},
                "materialization": {
                    "strategy": "merge",
                    "primary_key": ["id"],
                    "target_path": "silver.customers",
                },
                "quality": {"row_rules": [{"name": "email_format", "sql": "email LIKE '%@%.%'"}]},
            }
        },
    }
    contract = DataContract(**docs_example)
    assert contract.info.title == "customers"
    assert contract.version == "v3.1.0"
    assert contract.tier == "silver"
    assert [f.name for f in contract.model.fields] == ["id", "email"]
    assert contract.model.fields[1].pii is True
    assert contract.source.path == "s3://landing/customers/"
    assert contract.materialization.strategy == "merge"
    # customProperties.lakelogic.quality preserved
    assert any("email LIKE" in getattr(r, "sql", "") for r in contract.quality.row_rules)


def test_odcs_roundtrip_export_and_reimport():
    """LakeLogic → to_odcs() → dict is valid ODCS and re-imports equivalently."""
    original = DataContract(**REAL_ODCS_V3)
    doc = original.to_odcs()

    # Valid ODCS v3.x shape
    assert doc["apiVersion"].startswith("v3")
    assert doc["kind"] == "DataContract"
    assert doc["id"]
    assert doc["name"] == "customers"
    assert doc["version"] == "2.1.0"
    assert isinstance(doc["schema"], list) and doc["schema"]
    props = doc["schema"][0]["properties"]
    prop_names = [p["name"] for p in props]
    assert prop_names == ["customer_id", "email", "status", "lifetime_value", "signup_date"]
    # reverse type mapping
    cid = next(p for p in props if p["name"] == "customer_id")
    assert cid["logicalType"] == "integer"
    assert cid["primaryKey"] is True
    # PII → classification + criticalDataElement
    email = next(p for p in props if p["name"] == "email")
    assert email["classification"]
    assert email["criticalDataElement"] is True
    # execution context carried for round-trip
    ll_ctx = next(p["value"] for p in doc["customProperties"] if p["property"] == "lakelogic")
    assert ll_ctx["tier"] == "silver"
    assert ll_ctx["source"]["path"] == "abfss://bronze/customers"

    # Re-import yields an equivalent executable contract
    reimported = DataContract(**doc)
    assert reimported.version == original.version
    assert reimported.info.title == original.info.title
    assert reimported.tier == original.tier
    assert [f.name for f in reimported.model.fields] == [f.name for f in original.model.fields]
    assert reimported.primary_key == original.primary_key
    assert reimported.source.path == original.source.path
    # PII flag survives the round trip
    reimported_by_name = {f.name: f for f in reimported.model.fields}
    assert reimported_by_name["email"].pii is True
    # module-level to_odcs() matches the method
    assert to_odcs(original)["name"] == doc["name"]


def test_odcs_data_product_maps_to_info():
    """ODCS `dataProduct` is OLC's `info.data_product`, kept verbatim and not duplicated in metadata."""
    contract = DataContract(**REAL_ODCS_V3)
    assert contract.info.data_product == "customer-360"
    assert "dataProduct" not in contract.metadata

    doc = contract.to_odcs()
    assert doc["dataProduct"] == "customer-360"
    assert DataContract(**doc).info.data_product == "customer-360"


def test_odcs_export_reads_pre_olc_014_data_product_keys():
    """Contracts written before info.data_product existed still export their product."""
    base = {"version": "1.0", "info": {"title": "orders"}}
    build_centre = DataContract(**base, metadata={"data_product": "sales_orders"})
    assert to_odcs(build_centre)["dataProduct"] == "sales_orders"
    old_import = DataContract(**base, metadata={"dataProduct": "customer-360"})
    assert to_odcs(old_import)["dataProduct"] == "customer-360"
    # info wins over metadata
    both = DataContract(version="1.0", info={"title": "o", "data_product": "p_new"}, metadata={"data_product": "p_old"})
    assert to_odcs(both)["dataProduct"] == "p_new"
    assert "dataProduct" not in to_odcs(DataContract(**base))


# ── customProperties is a LIST of {property, value} in ODCS v3 (2026-11-20) ──────────────
# Exports wrote a {name: value} mapping, which the ODCS schema rejects; a standard file's list
# was ignored on import, so its properties and the lakelogic overrides were silently lost.


def _odcs_schema(version):
    import json
    from pathlib import Path

    import pytest

    try:
        import datacontract
    except ImportError:
        pytest.skip("datacontract (which ships the ODCS JSON schemas) is not installed")
    path = Path(datacontract.__file__).parent / "schemas" / f"odcs-{version}.schema.json"
    if not path.exists():
        pytest.skip(f"ODCS {version} schema not shipped by this datacontract version")
    return json.loads(path.read_text(encoding="utf-8"))


import pytest  # noqa: E402


# 3.1+ requires a `type: sql` check to be a QUERY compared with an operator (e.g.
# `SELECT COUNT(*) ... WHERE NOT (<rule>)` with `mustBe: 0`). The export writes the bare row
# predicate, valid only under 3.0.2. Known, not hidden: fixing it changes the export AND needs
# the import to reverse it.
_SQL_QUALITY_SHAPE = pytest.mark.xfail(
    strict=True, reason="row rules export as a bare predicate; ODCS 3.1+ wants a query plus an operator"
)


@pytest.mark.parametrize(
    "version",
    ["3.0.2", pytest.param("3.1.0", marks=_SQL_QUALITY_SHAPE), pytest.param("3.2.0", marks=_SQL_QUALITY_SHAPE)],
)
def test_export_is_valid_against_the_official_odcs_schema(version):
    import json

    jsonschema = pytest.importorskip("jsonschema")
    doc = json.loads(json.dumps(DataContract(**REAL_ODCS_V3).to_odcs(), default=str))
    errors = sorted(jsonschema.Draft201909Validator(_odcs_schema(version)).iter_errors(doc), key=str)
    assert not errors, [f"{list(e.path)}: {e.message[:200]}" for e in errors]


def test_standard_list_custom_properties_are_read_and_written_back():
    doc = dict(REAL_ODCS_V3)
    doc["customProperties"] = [
        {"property": "costCentre", "value": "CC-42"},
        {"property": "lakelogic", "value": {"tier": "gold"}},
    ]
    contract = DataContract(**doc)
    assert contract.tier == "gold"  # the lakelogic item still drives execution
    out = contract.to_odcs()["customProperties"]
    assert {"property": "costCentre", "value": "CC-42"} in out  # another tool's property survives
    assert next(p["value"] for p in out if p["property"] == "lakelogic")["tier"] == "gold"


def test_older_mapping_form_still_imports():
    doc = dict(REAL_ODCS_V3)
    doc["customProperties"] = {"costCentre": "CC-42", "lakelogic": {"tier": "gold"}}
    contract = DataContract(**doc)
    assert contract.tier == "gold"
    assert {"property": "costCentre", "value": "CC-42"} in contract.to_odcs()["customProperties"]


_LABELLED = {
    "version": "1.0",
    "info": {"title": "tenancies", "table_name": "tenancies"},
    "model": {
        "fields": [
            {"name": "ref", "type": "string"},
            {"name": "rent", "type": "double"},
            {"name": "status", "type": "string", "rules": [{"name": "status_lower", "sql": "status = LOWER(status)"}]},
        ]
    },
    "quality": {
        "row_rules": [
            {
                "name": "ref_required",
                "sql": "ref IS NOT NULL",
                "description": "Has a reference",
                "severity": "critical",
                "category": "completeness",
            },
            {"name": "unclassified", "sql": "rent <> 1", "severity": "low"},
            {"not_null": {"fields": ["ref", "rent"], "severity": "medium"}},
            {"accepted_values": {"field": "status", "values": ["active", "ended"], "name": "status_values"}},
            {"range": {"field": "rent", "min": 0, "max": 1000, "name": "rent_range"}},
        ],
        "dataset_rules": [
            {"unique": {"field": "ref", "name": "ref_unique", "severity": "critical"}},
            {"unique": ["ref", "status"]},
            {"row_count_between": {"min": 10, "max": 200}},
            {"null_ratio": {"field": "rent", "max": 0.05, "name": "rent_filled"}},
        ],
    },
}


def test_export_keeps_every_rules_name_severity_and_dimension():
    table = DataContract(**_LABELLED).to_odcs()["schema"][0]
    by_name = {q["name"]: q for q in table["quality"]}
    assert {n: (q["severity"], q.get("dimension")) for n, q in by_name.items()} == {
        "ref_required": ("critical", "completeness"),
        "unclassified": ("low", None),
        "ref_not_null": ("medium", "completeness"),
        "rent_not_null": ("medium", "completeness"),
        "status_values": ("high", "conformity"),
        "rent_range": ("high", "conformity"),
        "ref_unique": ("critical", "uniqueness"),
        "ref_status_unique": ("high", "uniqueness"),
        "row_count_between": ("high", "completeness"),
        "rent_filled": ("high", "completeness"),
    }
    assert not [q for q in table["quality"] if q["type"] == "text"]
    count = by_name["row_count_between"]
    assert (count["rule"], count["mustBeBetween"]) == ("rowCount", [10, 200])
    assert by_name["status_values"]["query"] == "status IN ('active', 'ended')"
    assert "FROM tenancies" in by_name["rent_filled"]["query"]
    assert table["properties"][2]["quality"][0]["name"] == "status_lower"


def test_rules_read_back_from_an_export_are_the_same_rules():
    first = DataContract(**_LABELLED).to_odcs()
    again = DataContract(**first).to_odcs()

    def checks(doc):
        table = doc["schema"][0]
        return sorted(
            (q["name"], q["severity"], q.get("dimension"), str(q.get("columns") or q.get("column") or ""))
            for q in table["quality"] + [i for p in table["properties"] for i in p.get("quality", [])]
        )

    assert checks(again) == checks(first)


def test_a_row_count_with_one_exact_value_is_valid_odcs():
    doc = DataContract(**{**_LABELLED, "quality": {"dataset_rules": [{"row_count_between": {"min": 5, "max": 5}}]}})
    item = doc.to_odcs()["schema"][0]["quality"][0]
    assert item["mustBe"] == 5 and "mustBeBetween" not in item


def test_labelled_rules_are_valid_against_the_official_odcs_schema():
    import json

    jsonschema = pytest.importorskip("jsonschema")
    doc = json.loads(json.dumps(DataContract(**_LABELLED).to_odcs(), default=str))
    assert not list(jsonschema.Draft201909Validator(_odcs_schema("3.0.2")).iter_errors(doc))
