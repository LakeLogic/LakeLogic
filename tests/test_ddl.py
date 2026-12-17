"""
Tests for lakelogic.core.ddl — DDL generation from contracts.
"""

import sys
import textwrap

import pytest

from lakelogic.core.ddl import (
    _extract_varchar_length,
    _init_delta_table_from_contract,
    _normalize_base_type,
    _resolve_arrow_type,
    _resolve_table_name,
    _resolve_type,
    create_table,
    generate_alter_ddl,
    generate_ddl,
    generate_drop_ddl,
    init_tables_from_directory,
    is_safe_widening,
    split_sql_statements,
)
from lakelogic.core.models import DataContract, FieldDefinition, Info, Materialization, Model

# ── Fixtures ─────────────────────────────────────────────────────────────────


def _make_contract(
    fields=None,
    table_name="bronze.orders",
    primary_key=None,
    partition_by=None,
    cluster_by=None,
    fmt=None,
    description=None,
):
    """Helper to build a minimal contract with model fields."""
    if fields is None:
        fields = [
            FieldDefinition(name="order_id", type="string", required=True, description="Unique order identifier"),
            FieldDefinition(name="customer_id", type="string", required=True),
            FieldDefinition(name="order_date", type="timestamp"),
            FieldDefinition(name="amount", type="decimal(10,2)"),
            FieldDefinition(name="status", type="string"),
            FieldDefinition(name="is_active", type="boolean"),
        ]
    mat = Materialization(
        target_path=f"table:{table_name}",
        partition_by=partition_by or [],
        cluster_by=cluster_by or [],
        format=fmt,
    )
    info = (
        Info(title="Orders Contract", version="1.0", description=description)
        if description
        else Info(title="Orders", version="1.0")
    )
    return DataContract(
        version="1.0",
        info=info,
        model=Model(fields=fields),
        materialization=mat,
        primary_key=primary_key or [],
    )


# ── Type Resolution Tests ────────────────────────────────────────────────────


class TestTypeResolution:
    def test_type_normalization_and_varchar_length_helpers(self):
        assert _normalize_base_type("STRING") == "varchar"
        assert _normalize_base_type("INT8") == "bigint"
        assert _extract_varchar_length("VARCHAR(255)") == 255
        assert _extract_varchar_length("TEXT") is None

    def test_safe_widening_helper(self):
        assert is_safe_widening("INT", "BIGINT") is True
        assert is_safe_widening("VARCHAR(50)", "VARCHAR(255)") is True
        assert is_safe_widening("VARCHAR(255)", "VARCHAR(50)") is False
        assert is_safe_widening("BOOLEAN", "VARCHAR") is True
        assert is_safe_widening("DOUBLE", "INT") is False

    def test_decimal_narrowing_is_not_safe(self):
        # Same base type used to read as "no change": DECIMAL(12,2) → DECIMAL(10,2) loses digits.
        assert is_safe_widening("DECIMAL(10,2)", "DECIMAL(12,2)") is True
        assert is_safe_widening("DECIMAL(10,2)", "DECIMAL(12,4)") is True
        assert is_safe_widening("DECIMAL(12,2)", "DECIMAL(10,2)") is False
        assert is_safe_widening("DECIMAL(10,4)", "DECIMAL(10,2)") is False
        assert is_safe_widening("DECIMAL(10,2)", "DECIMAL(10,4)") is False  # integer digits shrink
        assert is_safe_widening("DECIMAL(10,2)", "decimal(10, 2)") is True
        assert is_safe_widening("DECIMAL", "DECIMAL(10,2)") is False

    def test_string_types(self):
        assert _resolve_type("string", "spark") == "STRING"
        assert _resolve_type("string", "duckdb") == "VARCHAR"
        assert _resolve_type("string", "sqlite") == "TEXT"
        assert _resolve_type("string", "snowflake") == "VARCHAR"
        assert _resolve_type("string", "bigquery") == "STRING"
        assert _resolve_type("string", "postgresql") == "TEXT"

    def test_integer_types(self):
        assert _resolve_type("int", "spark") == "INT"
        assert _resolve_type("integer", "duckdb") == "INTEGER"
        assert _resolve_type("bigint", "snowflake") == "BIGINT"
        assert _resolve_type("bigint", "bigquery") == "INT64"

    def test_float_types(self):
        assert _resolve_type("float", "spark") == "FLOAT"
        assert _resolve_type("double", "postgresql") == "DOUBLE PRECISION"
        assert _resolve_type("float", "bigquery") == "FLOAT64"

    def test_boolean_types(self):
        assert _resolve_type("boolean", "spark") == "BOOLEAN"
        assert _resolve_type("bool", "sqlite") == "INTEGER"  # SQLite has no native bool
        assert _resolve_type("boolean", "bigquery") == "BOOL"

    def test_timestamp_types(self):
        assert _resolve_type("timestamp", "spark") == "TIMESTAMP"
        assert _resolve_type("timestamp", "snowflake") == "TIMESTAMP_NTZ"
        assert _resolve_type("timestamp_tz", "snowflake") == "TIMESTAMP_TZ"
        assert _resolve_type("timestamp", "sqlite") == "TEXT"  # SQLite stores as text

    def test_decimal_parameterised(self):
        assert _resolve_type("decimal(10,2)", "spark") == "DECIMAL(10,2)"
        assert _resolve_type("decimal(10,2)", "snowflake") == "NUMBER(10,2)"
        assert _resolve_type("decimal(10,2)", "bigquery") == "NUMERIC(10,2)"
        assert _resolve_type("decimal(10,2)", "sqlite") == "REAL"  # SQLite ignores precision

    def test_varchar_parameterised(self):
        assert _resolve_type("varchar(255)", "snowflake") == "VARCHAR(255)"
        assert _resolve_type("varchar(255)", "spark") == "STRING"  # Spark ignores length
        assert _resolve_type("varchar(255)", "postgresql") == "VARCHAR(255)"

    def test_json_type(self):
        assert _resolve_type("json", "duckdb") == "JSON"
        assert _resolve_type("json", "snowflake") == "VARIANT"
        assert _resolve_type("json", "postgresql") == "JSONB"
        assert _resolve_type("json", "spark") == "STRING"

    def test_unknown_type_passthrough(self):
        assert _resolve_type("GEOGRAPHY", "bigquery") == "GEOGRAPHY"
        assert _resolve_type("custom_type", "spark") == "CUSTOM_TYPE"

    def test_additional_widening_and_parameterized_type_branches(self):
        assert is_safe_widening("VARCHAR", "VARCHAR") is True
        assert is_safe_widening("VARCHAR", "VARCHAR(10)") is False
        assert is_safe_widening("VARCHAR(10)", "VARCHAR") is True
        assert is_safe_widening("NUMERIC(8,2)", "NUMERIC(8,2)") is True

        assert _resolve_type("decimal(12)", "spark") == "DECIMAL(12)"
        assert _resolve_type("numeric(12,4)", "snowflake") == "NUMBER(12,4)"
        assert _resolve_type("char(5)", "duckdb") == "VARCHAR(5)"
        assert _resolve_type("char(5)", "bigquery") == "STRING"
        assert _resolve_type("map<string,string>", "spark") == "MAP<STRING,STRING>"


# ── DDL Generation Tests ─────────────────────────────────────────────────────


class TestGenerateDDL:
    def test_basic_spark_ddl(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "spark")
        assert "CREATE TABLE IF NOT EXISTS bronze.orders" in ddl
        assert "order_id STRING NOT NULL" in ddl
        assert "customer_id STRING NOT NULL" in ddl
        assert "order_date TIMESTAMP" in ddl
        assert "amount DECIMAL(10,2)" in ddl
        assert "is_active BOOLEAN" in ddl
        assert "USING DELTA" in ddl  # Default format for Spark
        assert ddl.endswith(";")

    def test_basic_duckdb_ddl(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "duckdb")
        assert "CREATE TABLE IF NOT EXISTS bronze.orders" in ddl
        assert "order_id VARCHAR NOT NULL" in ddl
        assert "amount DECIMAL(10,2)" in ddl
        assert "is_active BOOLEAN" in ddl
        assert "USING" not in ddl  # DuckDB doesn't use USING clause

    def test_basic_snowflake_ddl(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "snowflake")
        assert "order_id VARCHAR NOT NULL" in ddl
        assert "order_date TIMESTAMP_NTZ" in ddl
        assert "amount NUMBER(10,2)" in ddl

    def test_basic_bigquery_ddl(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "bigquery")
        assert "order_id STRING NOT NULL" in ddl
        assert "amount NUMERIC(10,2)" in ddl
        assert "is_active BOOL" in ddl

    def test_basic_sqlite_ddl(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "sqlite")
        assert "order_id TEXT NOT NULL" in ddl
        assert "amount REAL" in ddl  # SQLite ignores decimal precision
        assert "is_active INTEGER" in ddl  # SQLite has no native bool

    def test_basic_postgresql_ddl(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "postgresql")
        assert "order_id TEXT NOT NULL" in ddl
        assert "amount NUMERIC(10,2)" in ddl
        assert "is_active BOOLEAN" in ddl

    def test_primary_key_duckdb(self):
        contract = _make_contract(primary_key=["order_id"])
        ddl = generate_ddl(contract, "duckdb")
        assert "CONSTRAINT pk_bronze_orders PRIMARY KEY (order_id)" in ddl

    def test_primary_key_snowflake(self):
        contract = _make_contract(primary_key=["order_id", "customer_id"])
        ddl = generate_ddl(contract, "snowflake")
        assert "PRIMARY KEY (order_id, customer_id)" in ddl

    def test_primary_key_not_in_spark(self):
        """Spark/Databricks don't enforce PK constraints in DDL."""
        contract = _make_contract(primary_key=["order_id"])
        ddl = generate_ddl(contract, "spark")
        assert "PRIMARY KEY" not in ddl

    def test_partition_by_spark(self):
        contract = _make_contract(partition_by=["order_date"])
        ddl = generate_ddl(contract, "spark")
        assert "PARTITIONED BY (order_date)" in ddl

    def test_partition_by_bigquery(self):
        # `order_date` is a TIMESTAMP in this fixture. BigQuery will not partition on a bare
        # timestamp — it needs DATE(col) or TIMESTAMP_TRUNC — so the old expectation,
        # `PARTITION BY order_date`, asserted DDL BigQuery rejects.
        contract = _make_contract(partition_by=["order_date"])
        ddl = generate_ddl(contract, "bigquery")
        assert "PARTITION BY DATE(order_date)" in ddl

    def test_partition_by_not_in_duckdb(self):
        """DuckDB doesn't support PARTITIONED BY in DDL."""
        contract = _make_contract(partition_by=["order_date"])
        ddl = generate_ddl(contract, "duckdb")
        assert "PARTITION" not in ddl

    # ── Registry defaults are a SUPERSET across a layer ─────────────────────────────
    # `_domain.yaml` may set `materialization.silver.partition_by: [country_code, event_date]`
    # for every silver table. The writers prune columns a table lacks; the DDL generator did
    # not, and emitted PARTITIONED BY naming columns the CREATE TABLE never declares.

    def test_superset_partition_keeps_only_the_columns_the_table_has(self):
        contract = _make_contract(partition_by=["status", "event_date"])  # no event_date field
        ddl = generate_ddl(contract, "databricks")
        assert "PARTITIONED BY (status)" in ddl
        assert "event_date" not in ddl

    def test_superset_partition_with_no_matching_column_emits_no_partition_clause(self):
        contract = _make_contract(partition_by=["country_code", "event_date"])
        for backend in ("spark", "databricks", "bigquery"):
            ddl = generate_ddl(contract, backend)
            assert "PARTITION" not in ddl, backend
            assert "country_code" not in ddl, backend

    def test_superset_partition_order_is_preserved(self):
        contract = _make_contract(partition_by=["event_date", "status", "order_date"])
        ddl = generate_ddl(contract, "spark")
        assert "PARTITIONED BY (status, order_date)" in ddl

    def test_superset_cluster_by_is_pruned_too(self):
        contract = _make_contract(cluster_by=["customer_id", "region"])
        bq = generate_ddl(contract, "bigquery")
        assert "CLUSTER BY customer_id" in bq and "region" not in bq
        assert "region" not in generate_ddl(contract, "snowflake")

    def test_a_partition_on_a_lineage_system_column_is_kept(self):
        # Pruning checks every column the DDL declares, not only model fields.
        from lakelogic.core.models import LineageConfig

        contract = _make_contract(partition_by=["_lakelogic_processed_at"])
        contract.lineage = LineageConfig(enabled=True)
        ddl = generate_ddl(contract, "spark")
        assert "PARTITIONED BY (_lakelogic_processed_at)" in ddl

    def test_pruning_is_logged_not_silent(self):
        from loguru import logger

        seen = []
        sink = logger.add(lambda m: seen.append(str(m)), level="WARNING")
        try:
            generate_ddl(_make_contract(partition_by=["status", "event_date"]), "spark")
        finally:
            logger.remove(sink)
        assert any("event_date" in m and "pruned" in m for m in seen)

    # ── Clustering on Spark / Databricks follows the storage format ──────────────────
    # It was always Hive bucketing (CLUSTERED BY ... INTO 32 BUCKETS), and both backends
    # default to DELTA, so every default Delta table with cluster_by got bucketing.

    def test_delta_cluster_by_is_liquid_clustering(self):
        contract = _make_contract(cluster_by=["customer_id", "status"])
        for backend in ("databricks", "spark"):  # both default to DELTA
            ddl = generate_ddl(contract, backend)
            assert "CLUSTER BY (customer_id, status)" in ddl, backend
            assert "BUCKETS" not in ddl, backend

    def test_delta_partitioned_table_keeps_partitioning_and_drops_liquid(self):
        from loguru import logger

        seen = []
        sink = logger.add(lambda m: seen.append(str(m)), level="WARNING")
        try:
            ddl = generate_ddl(_make_contract(partition_by=["order_date"], cluster_by=["customer_id"]), "databricks")
        finally:
            logger.remove(sink)
        assert "PARTITIONED BY (order_date)" in ddl
        assert "CLUSTER BY" not in ddl and "BUCKETS" not in ddl
        assert any("ZORDER BY (customer_id)" in m for m in seen)

    def test_hive_format_tables_keep_bucketing(self):
        ddl = generate_ddl(_make_contract(cluster_by=["customer_id"], fmt="parquet"), "spark")
        assert "CLUSTERED BY (customer_id) INTO 32 BUCKETS" in ddl

    def test_iceberg_gets_no_clustering_clause(self):
        ddl = generate_ddl(_make_contract(cluster_by=["customer_id"], fmt="iceberg"), "spark")
        assert "CLUSTER" not in ddl and "BUCKETS" not in ddl

    def test_cluster_by_bigquery(self):
        contract = _make_contract(cluster_by=["customer_id", "status"])
        ddl = generate_ddl(contract, "bigquery")
        assert "CLUSTER BY customer_id, status" in ddl

    def test_cluster_by_snowflake(self):
        contract = _make_contract(cluster_by=["customer_id"])
        ddl = generate_ddl(contract, "snowflake")
        assert "CLUSTER BY (customer_id)" in ddl

    def test_custom_format_spark(self):
        contract = _make_contract(fmt="iceberg")
        ddl = generate_ddl(contract, "spark")
        assert "USING ICEBERG" in ddl

    def test_column_comments_spark(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "spark")
        assert "COMMENT 'Unique order identifier'" in ddl

    def test_column_comments_snowflake(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "snowflake")
        assert "COMMENT ON COLUMN bronze.orders.order_id IS 'Unique order identifier'" in ddl

    def test_no_comments_when_disabled(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "spark", include_comments=False)
        assert "COMMENT" not in ddl

    def test_table_description_snowflake(self):
        contract = _make_contract(description="Core orders table")
        ddl = generate_ddl(contract, "snowflake")
        assert "COMMENT ON TABLE bronze.orders IS 'Core orders table'" in ddl

    def test_if_not_exists_disabled(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "duckdb", if_not_exists=False)
        assert "IF NOT EXISTS" not in ddl
        assert "CREATE TABLE bronze.orders" in ddl

    def test_custom_table_name(self):
        contract = _make_contract()
        ddl = generate_ddl(contract, "duckdb", table_name="silver.clean_orders")
        assert "silver.clean_orders" in ddl
        assert "bronze.orders" not in ddl

    def test_no_fields_raises(self):
        contract = DataContract(version="1.0")
        with pytest.raises(ValueError, match="no model.fields"):
            generate_ddl(contract, "duckdb")

    def test_no_table_name_raises(self):
        contract = DataContract(
            version="1.0",
            model=Model(fields=[FieldDefinition(name="id", type="int")]),
        )
        with pytest.raises(ValueError, match="no table name"):
            generate_ddl(contract, "duckdb")

    def test_pii_annotation_spark(self):
        fields = [
            FieldDefinition(name="email", type="string", pii=True),
            FieldDefinition(name="name", type="string", pii=True, description="Full name"),
        ]
        contract = _make_contract(fields=fields)
        ddl = generate_ddl(contract, "spark")
        assert "COMMENT 'PII'" in ddl  # email gets PII comment
        assert "COMMENT 'Full name'" in ddl  # name gets its description

    def test_scd2_declares_the_columns_the_first_load_writes(self):
        """An SCD2 table has the SK, version and change-reason columns before its first load."""
        contract = _make_contract(
            fields=[
                FieldDefinition(name="id", type="string"),
                FieldDefinition(name="accounts_sk", type="string"),
                FieldDefinition(name="version_number", type="long"),
            ],
            table_name="gold.dim_accounts",
            primary_key=["id"],
        )
        contract.materialization.strategy = "scd2"
        contract.materialization.scd2 = {"surrogate_key": "accounts_sk", "version_column": "version_number"}

        ddl = generate_ddl(contract, "spark")
        assert "_change_reason STRING" in ddl
        assert ddl.count("accounts_sk") == 1 and ddl.count("version_number") == 1
        assert "_version" not in ddl.replace("version_number", "")

    def test_lineage_soft_delete_properties_and_backend_specific_options(self):
        fields = [
            FieldDefinition(name="id", type="int", required=True),
            FieldDefinition(name="_lakelogic_source", type="string"),
            FieldDefinition(name="email", type="string", pii=True),
            # Declared: the partition clause may only name columns the table has (a
            # superset registry default is pruned to these — see the superset tests).
            FieldDefinition(name="event_date", type="date"),
            FieldDefinition(name="region", type="string"),
        ]
        contract = _make_contract(
            fields=fields,
            table_name="bronze.events",
            primary_key=["id"],
            partition_by=["event_date", "region"],
            cluster_by=["id"],
        )
        contract.lineage = type(
            "Lineage",
            (),
            {
                "enabled": True,
                "capture_source_path": True,
                "source_column_name": "_lakelogic_source",
                "capture_timestamp": True,
                "timestamp_column_name": "_processed_at",
                "capture_run_id": True,
                "run_id_column_name": "_run_id",
                "capture_contract_name": True,
                "contract_name_column_name": "_contract_name",
                "capture_domain": True,
                "domain_column_name": "_domain",
                "capture_system": True,
                "system_column_name": "_system",
            },
        )()
        contract.materialization.soft_delete_column = "_is_deleted"
        contract.materialization.soft_delete_time_column = "_deleted_at"
        contract.materialization.soft_delete_reason_column = "_delete_reason"
        contract.materialization.table_properties = {"delta.enableChangeDataFeed": "true", "custom": "x"}

        spark_ddl = generate_ddl(contract, "spark")
        assert "_processed_at TIMESTAMP" in spark_ddl
        assert "_run_id STRING" in spark_ddl
        assert "_contract_name STRING" in spark_ddl
        assert "_domain STRING" in spark_ddl
        assert "_system STRING" in spark_ddl
        assert "_is_deleted BOOLEAN" in spark_ddl
        assert "_deleted_at STRING" in spark_ddl
        assert "_delete_reason STRING" in spark_ddl
        assert "PARTITIONED BY (event_date, region)" in spark_ddl
        # Spark defaults to DELTA and this table is partitioned: liquid clustering cannot be
        # combined with PARTITIONED BY, and Delta has no bucketing — so no clustering clause.
        assert "BUCKETS" not in spark_ddl and "CLUSTER BY" not in spark_ddl
        assert "'delta.enableChangeDataFeed' = true" in spark_ddl

        bq_ddl = generate_ddl(contract, "bigquery")
        # BigQuery partitions on ONE column; `PARTITION BY event_date, region` was rejected
        # outright. The date partitions, and `region` joins the declared clustering.
        assert "PARTITION BY event_date" in bq_ddl
        assert "PARTITION BY event_date, region" not in bq_ddl
        assert "CLUSTER BY id, region" in bq_ddl
        assert "email STRING /* PII */" in bq_ddl


# ── DROP & ALTER Tests ───────────────────────────────────────────────────────


class TestDropDDL:
    def test_drop_table(self):
        contract = _make_contract()
        ddl = generate_drop_ddl(contract, "duckdb")
        assert ddl == "DROP TABLE IF EXISTS bronze.orders;"

    def test_drop_without_if_exists(self):
        contract = _make_contract()
        ddl = generate_drop_ddl(contract, "spark", if_exists=False)
        assert ddl == "DROP TABLE bronze.orders;"

    def test_drop_without_table_name_raises(self):
        with pytest.raises(ValueError, match="no table name"):
            generate_drop_ddl(DataContract(version="1.0"), "duckdb")


class TestAlterDDL:
    def test_alter_adds_new_columns(self):
        contract = _make_contract()
        # Ensure server block uses "append" to allow new columns automatically
        contract.server = type("MockServer", (), {})()
        contract.server.schema_policy = type("MockPolicy", (), {"evolution": "append"})()

        existing = ["order_id", "customer_id", "order_date"]
        stmts = generate_alter_ddl(contract, "duckdb", existing)
        # Should add amount, status, is_active
        assert len(stmts) == 3
        assert any("amount" in s for s in stmts)
        assert any("status" in s for s in stmts)
        assert any("is_active" in s for s in stmts)

    def test_alter_no_changes(self):
        fields = [FieldDefinition(name="id", type="int")]
        contract = _make_contract(fields=fields)
        stmts = generate_alter_ddl(contract, "duckdb", ["id"])
        assert len(stmts) == 0

    def test_alter_case_insensitive(self):
        fields = [FieldDefinition(name="OrderId", type="string")]
        contract = _make_contract(fields=fields)
        stmts = generate_alter_ddl(contract, "duckdb", ["orderid"])
        assert len(stmts) == 0  # Already exists (case-insensitive)

    def test_alter_strict_and_safe_widening_paths(self, monkeypatch):
        contract = _make_contract(fields=[FieldDefinition(name="amount", type="bigint")])
        contract.server = type("MockServer", (), {})()
        contract.server.schema_policy = type("MockPolicy", (), {"evolution": "append"})()

        stmts = generate_alter_ddl(
            contract,
            "duckdb",
            ["amount"],
            existing_column_types={"amount": "INTEGER"},
        )
        assert stmts == ["ALTER TABLE bronze.orders ALTER COLUMN amount TYPE BIGINT;"]

        strict_contract = _make_contract(fields=[FieldDefinition(name="new_col", type="string")])
        strict_contract.server = type("MockServer", (), {})()
        strict_contract.server.schema_policy = type("MockPolicy", (), {"evolution": "strict"})()
        with pytest.raises(ValueError, match="Schema evolution error: New column"):
            generate_alter_ddl(strict_contract, "duckdb", ["amount"])

        warned = []
        monkeypatch.setattr("lakelogic.core.ddl.logger.warning", warned.append)
        unsafe_contract = _make_contract(fields=[FieldDefinition(name="amount", type="int")])
        unsafe_contract.server = type("MockServer", (), {})()
        unsafe_contract.server.schema_policy = type("MockPolicy", (), {"evolution": "append"})()
        stmts = generate_alter_ddl(
            unsafe_contract,
            "duckdb",
            ["amount"],
            existing_column_types={"amount": "DOUBLE"},
        )
        assert stmts == []
        assert any("UNSAFE type change detected" in message for message in warned)

    def test_alter_backend_specific_type_changes_removed_columns_and_errors(self, monkeypatch):
        with pytest.raises(ValueError, match="no table name"):
            generate_alter_ddl(
                DataContract(version="1.0", model=Model(fields=[FieldDefinition(name="id", type="int")])), "duckdb", []
            )

        strict_contract = _make_contract(fields=[FieldDefinition(name="amount", type="bigint")])
        strict_contract.server = type("MockServer", (), {})()
        strict_contract.server.schema_policy = type("MockPolicy", (), {"evolution": "strict"})()
        with pytest.raises(ValueError, match="Type mismatch"):
            generate_alter_ddl(strict_contract, "duckdb", ["amount"], existing_column_types={"amount": "INTEGER"})

        append_contract = _make_contract(fields=[FieldDefinition(name="amount", type="bigint")])
        append_contract.server = type("MockServer", (), {})()
        append_contract.server.schema_policy = type("MockPolicy", (), {"evolution": "append"})()
        assert generate_alter_ddl(append_contract, "spark", ["amount"], existing_column_types={"amount": "INT"}) == [
            "ALTER TABLE bronze.orders ALTER COLUMN amount TYPE BIGINT;"
        ]
        assert generate_alter_ddl(
            append_contract, "snowflake", ["amount"], existing_column_types={"amount": "INTEGER"}
        ) == ["ALTER TABLE bronze.orders MODIFY COLUMN amount BIGINT;"]
        assert generate_alter_ddl(
            append_contract, "postgresql", ["amount"], existing_column_types={"amount": "INTEGER"}
        ) == ["ALTER TABLE bronze.orders ALTER COLUMN amount TYPE BIGINT;"]

        infos = []
        monkeypatch.setattr("lakelogic.core.ddl.logger.info", infos.append)
        assert (
            generate_alter_ddl(append_contract, "bigquery", ["amount"], existing_column_types={"amount": "INT64"}) == []
        )
        add_stmt = generate_alter_ddl(
            _make_contract(fields=[FieldDefinition(name="added", type="string")]), "spark", []
        )
        assert add_stmt == ["ALTER TABLE bronze.orders ADD COLUMN added STRING;"]
        generate_alter_ddl(
            _make_contract(fields=[FieldDefinition(name="id", type="int")]),
            "duckdb",
            ["id", "old_col", "_lakelogic_source"],
        )
        assert any("old_col" in message for message in infos)


# ── Table Name Resolution Tests ──────────────────────────────────────────────


class TestTableNameResolution:
    def test_from_materialization(self):
        contract = _make_contract(table_name="gold.dim_customer")
        assert _resolve_table_name(contract) == "gold.dim_customer"

    def test_from_dataset(self):
        contract = DataContract(version="1.0", dataset="raw_events")
        assert _resolve_table_name(contract) == "raw_events"

    def test_from_server_path_and_info_table_name(self):
        contract = DataContract(version="1.0", server={"type": "local", "path": "table:catalog.orders"})
        assert _resolve_table_name(contract) == "catalog.orders"

        info_contract = DataContract(
            version="1.0", info={"title": "Orders", "version": "1.0", "table_name": "mart.orders"}
        )
        assert _resolve_table_name(info_contract) == "mart.orders"

    def test_from_info_title(self):
        contract = DataContract(
            version="1.0",
            info=Info(title="Customer Events", version="1.0"),
        )
        assert _resolve_table_name(contract) == "customer_events"

    def test_none_when_no_info(self):
        contract = DataContract(version="1.0")
        assert _resolve_table_name(contract) is None


# ── Execution Tests (DuckDB) ─────────────────────────────────────────────────


class TestCreateTableSQLite:
    def test_create_table_sqlite_memory(self):
        import sqlite3

        contract = _make_contract(table_name="orders")
        con = sqlite3.connect(":memory:")
        try:
            create_table(contract, "sqlite", connection=con)
            cursor = con.execute("SELECT * FROM orders LIMIT 0")
            col_names = [desc[0] for desc in cursor.description]
            assert "order_id" in col_names
            assert "amount" in col_names
        finally:
            con.close()

    def test_create_table_other_backends_and_directory_init(self, monkeypatch, tmp_path):
        executed = []

        class FakeCursor:
            def execute(self, stmt):
                executed.append(stmt)

            def close(self):
                executed.append("cursor_closed")

        class FakeConnection:
            def cursor(self):
                return FakeCursor()

            def commit(self):
                executed.append("commit")

            def query(self, stmt):
                executed.append(stmt)
                return type("Job", (), {"result": lambda self: None})()

        init_calls = []
        monkeypatch.setattr(
            "lakelogic.core.ddl._init_delta_table_from_contract",
            lambda contract: init_calls.append(_resolve_table_name(contract)),
        )

        spark_calls = []
        fake_sql_module = type("FakeSparkModule", (), {})()
        fake_sql_module.SparkSession = type(
            "FakeSparkSession",
            (),
            {
                "builder": type(
                    "Builder",
                    (),
                    {
                        "getOrCreate": staticmethod(
                            lambda: type("Spark", (), {"sql": lambda self, stmt: spark_calls.append(stmt)})()
                        )
                    },
                )()
            },
        )
        monkeypatch.setitem(sys.modules, "pyspark", type("FakePyspark", (), {})())
        monkeypatch.setitem(sys.modules, "pyspark.sql", fake_sql_module)

        direct_contract = _make_contract(table_name="ignored")
        direct_contract.materialization.target_path = str(tmp_path / "delta")
        create_table(direct_contract, "spark")
        assert init_calls == ["orders"] or init_calls

        table_contract = _make_contract(table_name="catalog.orders")
        create_table(table_contract, "spark")
        assert any("CREATE SCHEMA IF NOT EXISTS catalog" in stmt for stmt in spark_calls)

        create_table(_make_contract(table_name="snow.orders"), "snowflake", connection=FakeConnection())
        create_table(_make_contract(table_name="bq.orders"), "bigquery", connection=FakeConnection())
        create_table(_make_contract(table_name="pg.orders"), "postgresql", connection=FakeConnection())
        create_table(_make_contract(table_name="delta.orders"), "polars")
        assert "commit" in executed
        assert any("CREATE TABLE IF NOT EXISTS snow.orders" in stmt for stmt in executed)
        assert any("CREATE TABLE IF NOT EXISTS bq.orders" in stmt for stmt in executed)

        contract_dir = tmp_path / "contracts"
        contract_dir.mkdir()
        (contract_dir / "good.yaml").write_text(
            textwrap.dedent(
                """
                version: "1.0"
                dataset: sample_table
                model:
                  fields:
                    - name: id
                      type: int
                """
            ).strip(),
            encoding="utf-8",
        )
        (contract_dir / "other.yml").write_text(
            textwrap.dedent(
                """
                version: "1.0"
                dataset: other_table
                model:
                  fields:
                    - name: name
                      type: string
                """
            ).strip(),
            encoding="utf-8",
        )
        (contract_dir / "bad.yaml").write_text("[]", encoding="utf-8")

        monkeypatch.setattr(
            "lakelogic.core.ddl.create_table",
            lambda contract, backend, db_path=None, connection=None, dry_run=False: (
                f"DDL::{_resolve_table_name(contract)}::{backend}"
            ),
        )
        results = init_tables_from_directory(contract_dir, "duckdb", dry_run=True)
        assert str(contract_dir / "good.yaml") in results
        assert str(contract_dir / "other.yml") in results
        assert results[str(contract_dir / "good.yaml")] == "DDL::sample_table::duckdb"

    def test_create_table_error_paths_and_duckdb_delta(self, monkeypatch, tmp_path):
        init_calls = []
        monkeypatch.setattr(
            "lakelogic.core.ddl._init_delta_table_from_contract",
            lambda contract: init_calls.append(_resolve_table_name(contract)),
        )

        delta_contract = _make_contract(table_name="delta.orders", fmt="delta")
        create_table(delta_contract, "duckdb")
        assert init_calls == ["delta.orders"]

        with pytest.raises(ValueError, match="Snowflake backend requires"):
            create_table(_make_contract(table_name="snow.orders"), "snowflake")
        with pytest.raises(ValueError, match="BigQuery backend requires"):
            create_table(_make_contract(table_name="bq.orders"), "bigquery")
        with pytest.raises(ValueError, match="PostgreSQL backend requires"):
            create_table(_make_contract(table_name="pg.orders"), "postgresql")
        with pytest.raises(ValueError, match="Unsupported backend"):
            create_table(_make_contract(table_name="x.orders"), "unknown")

        contract_dir = tmp_path / "not_a_dir"
        with pytest.raises(ValueError, match="Not a directory"):
            init_tables_from_directory(contract_dir, "duckdb")

    def test_init_tables_directory_error_and_yml_skip_paths(self, monkeypatch, tmp_path):
        contract_dir = tmp_path / "contracts"
        contract_dir.mkdir()
        (contract_dir / "nofields.yaml").write_text('version: "1.0"\ndataset: empty\n', encoding="utf-8")
        (contract_dir / "broken.yaml").write_text("version: [", encoding="utf-8")
        (contract_dir / "list.yml").write_text("[]", encoding="utf-8")
        (contract_dir / "empty.yml").write_text('version: "1.0"\ndataset: empty_yml\n', encoding="utf-8")
        (contract_dir / "broken_yml.yml").write_text("version: [", encoding="utf-8")

        results = init_tables_from_directory(contract_dir, "duckdb")

        assert str(contract_dir / "broken.yaml") in results
        assert str(contract_dir / "broken_yml.yml") in results
        assert results[str(contract_dir / "broken.yaml")].startswith("-- ERROR:")
        assert str(contract_dir / "nofields.yaml") not in results
        assert str(contract_dir / "list.yml") not in results
        assert str(contract_dir / "empty.yml") not in results


# ── DataProcessor Integration Tests ──────────────────────────────────────────


class TestProcessorDDL:
    def test_processor_generate_ddl(self, tmp_path):
        import yaml

        contract_data = {
            "version": "1.0",
            "info": {"title": "Test Contract", "version": "1.0"},
            "model": {
                "fields": [
                    {"name": "id", "type": "int", "required": True},
                    {"name": "name", "type": "string"},
                    {"name": "score", "type": "float"},
                ]
            },
            "materialization": {
                "target_path": "table:analytics.scores",
            },
        }
        contract_file = tmp_path / "test.yaml"
        with open(contract_file, "w") as f:
            yaml.dump(contract_data, f)

        from lakelogic.core.processor import DataProcessor

        proc = DataProcessor(str(contract_file), engine="polars")

        ddl = proc.generate_ddl("duckdb")
        assert "CREATE TABLE IF NOT EXISTS analytics.scores" in ddl
        assert "id INTEGER NOT NULL" in ddl
        assert "name VARCHAR" in ddl
        assert "score FLOAT" in ddl

    def test_processor_create_table_dry_run(self, tmp_path):
        import yaml

        contract_data = {
            "version": "1.0",
            "info": {"title": "Test", "version": "1.0"},
            "model": {
                "fields": [
                    {"name": "id", "type": "int", "required": True},
                    {"name": "value", "type": "decimal(8,2)"},
                ]
            },
            "materialization": {
                "target_path": "table:bronze.metrics",
            },
        }
        contract_file = tmp_path / "test.yaml"
        with open(contract_file, "w") as f:
            yaml.dump(contract_data, f)

        from lakelogic.core.processor import DataProcessor

        proc = DataProcessor(str(contract_file), engine="polars")

        ddl = proc.create_table("spark", dry_run=True)
        assert "CREATE TABLE IF NOT EXISTS bronze.metrics" in ddl
        assert "USING DELTA" in ddl
        assert "id INT NOT NULL" in ddl
        assert "value DECIMAL(8,2)" in ddl


class TestDeltaInitialization:
    def test_resolve_arrow_type_handles_parameterized_and_scalar_types(self):
        pa = pytest.importorskip("pyarrow")

        assert _resolve_arrow_type("decimal(10,2)") == pa.decimal128(10, 2)
        assert _resolve_arrow_type("decimal(10)") == pa.decimal128(10, 0)
        assert _resolve_arrow_type("varchar(255)") == pa.string()
        assert _resolve_arrow_type("tinyint") == pa.int8()
        assert _resolve_arrow_type("smallint") == pa.int16()
        assert _resolve_arrow_type("int") == pa.int32()
        assert _resolve_arrow_type("bigint") == pa.int64()
        assert _resolve_arrow_type("float") == pa.float32()
        assert _resolve_arrow_type("double") == pa.float64()
        assert _resolve_arrow_type("boolean") == pa.bool_()
        assert _resolve_arrow_type("date") == pa.date32()
        assert _resolve_arrow_type("timestamp") == pa.timestamp("us")
        assert _resolve_arrow_type("binary") == pa.binary()
        assert _resolve_arrow_type("timestamp_tz") == pa.timestamp("us")

    def test_init_delta_table_returns_early_for_missing_fields_and_targets(self, monkeypatch, tmp_path):
        warnings = []
        infos = []
        monkeypatch.setattr("lakelogic.core.ddl.logger.warning", lambda message: warnings.append(message))
        monkeypatch.setattr("lakelogic.core.ddl.logger.info", lambda message: infos.append(message))

        no_fields = DataContract(version="1.0", materialization=Materialization(target_path=str(tmp_path / "data")))
        _init_delta_table_from_contract(no_fields)
        assert any("no model.fields" in message for message in warnings)

        no_target = DataContract(
            version="1.0",
            model=Model(fields=[FieldDefinition(name="id", type="int")]),
            materialization=Materialization(target_path=None),
        )
        _init_delta_table_from_contract(no_target)
        assert any("No materialization.target_path" in message for message in infos)

        table_target = DataContract(
            version="1.0",
            model=Model(fields=[FieldDefinition(name="id", type="int")]),
            materialization=Materialization(target_path="table:catalog.orders"),
        )
        _init_delta_table_from_contract(table_target)
        assert any("catalog table reference" in message for message in infos)

    def test_init_delta_table_handles_cloud_missing_creds_and_existing_table(self, monkeypatch):
        # The code under test imports pyarrow + deltalake BEFORE it looks at the path; when they
        # cannot load it warns "deltalake and pyarrow are required" and returns, and the cloud
        # branch is never reached. Observed 2026-09-14: Windows Application Control blocked
        # pyarrow's DLL after a dependency upgrade, and this test failed on the ENVIRONMENT, not
        # on ddl.py. Skip like the other pyarrow-dependent tests in this suite.
        pytest.importorskip("pyarrow", exc_type=ImportError)
        pytest.importorskip("deltalake", exc_type=ImportError)
        warnings = []
        infos = []
        monkeypatch.setattr("lakelogic.core.ddl.logger.warning", lambda message: warnings.append(message))
        monkeypatch.setattr("lakelogic.core.ddl.logger.info", lambda message: infos.append(message))

        cloud_contract = DataContract(
            version="1.0",
            model=Model(fields=[FieldDefinition(name="id", type="int")]),
            materialization=Materialization(target_path="abfss://container/orders"),
        )
        monkeypatch.setattr("lakelogic.core.materialization._build_storage_options", lambda: {})
        _init_delta_table_from_contract(cloud_contract)
        assert any("Cloud path detected" in message for message in warnings)

        existing_contract = DataContract(
            version="1.0",
            info=Info(title="Orders", version="1.0"),
            model=Model(fields=[FieldDefinition(name="id", type="int")]),
            materialization=Materialization(target_path="C:/warehouse/orders"),
        )

        class FakeExistingDeltaTable:
            def __init__(self, target, storage_options=None):
                self.target = target

        fake_deltalake = type(
            "FakeDeltaLake",
            (),
            {"write_deltalake": staticmethod(lambda *args, **kwargs: None), "DeltaTable": FakeExistingDeltaTable},
        )
        monkeypatch.setitem(sys.modules, "deltalake", fake_deltalake)
        _init_delta_table_from_contract(existing_contract)
        assert any("already exists" in message for message in infos)

    def test_init_delta_table_creates_schema_and_falls_back_to_empty_write(self, monkeypatch, tmp_path):
        pa = pytest.importorskip("pyarrow")
        info_logs = []
        monkeypatch.setattr("lakelogic.core.ddl.logger.info", lambda message: info_logs.append(message))

        contract = DataContract(
            version="1.0",
            info=Info(title="Orders", version="1.0"),
            model=Model(
                fields=[
                    FieldDefinition(name="id", type="int", required=True),
                    FieldDefinition(name="payload", type="string"),
                ]
            ),
            materialization=Materialization(target_path=str(tmp_path / "delta_orders"), partition_by=["id", "missing"]),
            lineage={
                "enabled": True,
                "capture_source_path": True,
                "source_column_name": "src_path",
                "capture_timestamp": True,
                "timestamp_column_name": "processed_at",
                "capture_run_id": False,
                "capture_domain": False,
                "capture_system": False,
                "capture_created_at": False,
                "capture_created_by": False,
            },
        )

        create_calls = []
        write_calls = []

        class FakeDeltaTable:
            def __init__(self, target, storage_options=None):
                raise RuntimeError("missing")

            @staticmethod
            def create(**kwargs):
                create_calls.append(kwargs)

        # NB: `engine` is declared as an explicit kw parameter so
        # `inspect.signature(write_deltalake).parameters` reports it.
        # `_safe_write_deltalake` strips the `engine` kwarg when the underlying
        # write_deltalake signature doesn't list it (deltalake 1.x removed
        # that param) — without this explicit declaration the mock would
        # look like the deltalake-1.x flavour and `engine` would never reach
        # `write_calls[…]`, hiding what the engine actually picked.
        def _fake_write_deltalake(target, table, *, engine=None, **kwargs):
            if engine is not None:
                kwargs["engine"] = engine
            write_calls.append((target, table, kwargs))

        fake_deltalake = type(
            "FakeDeltaLake",
            (),
            {
                "write_deltalake": staticmethod(_fake_write_deltalake),
                "DeltaTable": FakeDeltaTable,
            },
        )
        monkeypatch.setitem(sys.modules, "deltalake", fake_deltalake)
        _init_delta_table_from_contract(contract)

        assert not create_calls
        target, table, kwargs = write_calls[-1]
        schema = table.schema
        assert target == str(tmp_path / "delta_orders")
        assert kwargs["partition_by"] == ["id"]
        assert kwargs["mode"] == "overwrite"
        assert kwargs["engine"] == "pyarrow"
        assert schema.field("id").nullable is False
        assert schema.get_field_index("src_path") >= 0
        assert schema.get_field_index("processed_at") >= 0

        class FakeFallbackDeltaTable(FakeDeltaTable):
            @staticmethod
            def create(**kwargs):
                raise TypeError("old version")

        # Same explicit `engine` param shape as the primary fake above —
        # otherwise `_safe_write_deltalake` strips `engine` from kwargs
        # before this mock sees it and the engine assertion at line ~920
        # would KeyError.
        def _fake_fallback_write_deltalake(target, table, *, engine=None, **kwargs):
            if engine is not None:
                kwargs["engine"] = engine
            write_calls.append((target, table, kwargs))

        fake_fallback = type(
            "FakeFallbackDeltaLake",
            (),
            {
                "write_deltalake": staticmethod(_fake_fallback_write_deltalake),
                "DeltaTable": FakeFallbackDeltaTable,
            },
        )
        monkeypatch.setitem(sys.modules, "deltalake", fake_fallback)
        _init_delta_table_from_contract(contract)

        assert write_calls[-1][0] == str(tmp_path / "delta_orders")
        assert write_calls[-1][1].num_rows == 0
        assert write_calls[-1][2]["mode"] == "overwrite"
        assert write_calls[-1][2]["engine"] == "pyarrow"
        assert any("Initialized Delta table schema" in message for message in info_logs)

    def test_init_delta_table_import_and_runtime_error_paths(self, monkeypatch, tmp_path):
        warnings = []
        monkeypatch.setattr("lakelogic.core.ddl.logger.warning", warnings.append)

        original_import = __import__

        def fake_import(name, *args, **kwargs):
            if name == "pyarrow" or name == "deltalake":
                raise ImportError("missing dependency")
            return original_import(name, *args, **kwargs)

        contract = DataContract(
            version="1.0",
            model=Model(fields=[FieldDefinition(name="id", type="int")]),
            materialization=Materialization(target_path=str(tmp_path / "delta_missing_deps")),
        )
        monkeypatch.setattr("builtins.__import__", fake_import)
        _init_delta_table_from_contract(contract)
        assert any("deltalake and pyarrow are required" in message for message in warnings)

        monkeypatch.setattr("builtins.__import__", original_import)

        class FakeMissingDeltaTable:
            def __init__(self, target, storage_options=None):
                raise RuntimeError("not found")

            @staticmethod
            def create(**kwargs):
                raise RuntimeError("create failed")

        fake_deltalake = type(
            "FakeDeltaLakeRuntime",
            (),
            {
                "write_deltalake": staticmethod(
                    lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("write failed"))
                ),
                "DeltaTable": FakeMissingDeltaTable,
            },
        )

        def fake_runtime_import(name, *args, **kwargs):
            if name == "deltalake":
                return fake_deltalake
            return original_import(name, *args, **kwargs)

        monkeypatch.setattr("builtins.__import__", fake_runtime_import)
        _init_delta_table_from_contract(contract)
        assert any("Could not initialize Delta table" in message for message in warnings)

    def test_processor_defaults_to_own_engine(self, tmp_path):
        import yaml

        contract_data = {
            "version": "1.0",
            "model": {"fields": [{"name": "id", "type": "int"}]},
            "materialization": {"target_path": "table:test_table"},
        }
        contract_file = tmp_path / "test.yaml"
        with open(contract_file, "w") as f:
            yaml.dump(contract_data, f)

        from lakelogic.core.processor import DataProcessor

        proc = DataProcessor(str(contract_file), engine="polars")

        ddl = proc.generate_ddl()  # No backend specified → uses polars generic backend or defaults
        assert "INTEGER" in ddl or "INT" in ddl


# ── Statement splitting ──────────────────────────────────────────────────────


class TestSplitSqlStatements:
    """A semicolon inside a quoted literal must not end a statement.

    Regression: a column comment such as ``COMMENT 'Surrogate key; new for
    each version'`` was cut mid-literal by a naive ``ddl.split(";")``, and the
    backend rejected the fragment with a parse error.
    """

    def test_semicolon_inside_single_quoted_comment_is_not_a_separator(self):
        sql = "CREATE TABLE t (a BIGINT COMMENT 'Surrogate key; new for each version', b STRING);"
        stmts = split_sql_statements(sql)
        assert len(stmts) == 1
        assert stmts[0].endswith("b STRING)")
        assert "Surrogate key; new for each version" in stmts[0]

    def test_top_level_semicolons_still_split(self):
        stmts = split_sql_statements("CREATE TABLE a (x INT); CREATE TABLE b (y INT);")
        assert stmts == ["CREATE TABLE a (x INT)", "CREATE TABLE b (y INT)"]

    def test_blank_and_trailing_statements_dropped(self):
        assert split_sql_statements("  ;\n;  ") == []
        assert split_sql_statements("SELECT 1") == ["SELECT 1"]

    def test_semicolon_in_double_quotes_and_backticks(self):
        assert len(split_sql_statements('CREATE TABLE "we;ird" (a INT);')) == 1
        assert len(split_sql_statements("CREATE TABLE `we;ird` (a INT);")) == 1

    def test_escaped_quotes_do_not_end_the_literal(self):
        doubled = "CREATE TABLE t (a INT COMMENT 'it''s here; still inside');"
        assert len(split_sql_statements(doubled)) == 1
        backslash = "CREATE TABLE t (a INT COMMENT 'it\\'s here; still inside');"
        assert len(split_sql_statements(backslash)) == 1

    def test_semicolon_in_sql_comments_is_ignored(self):
        line = "CREATE TABLE t (a INT); -- trailing; note\nCREATE TABLE u (b INT);"
        assert len(split_sql_statements(line)) == 2
        block = "CREATE TABLE t (/* a; b */ a INT);"
        assert len(split_sql_statements(block)) == 1

    def test_generated_ddl_with_semicolon_comment_stays_one_statement(self):
        contract = _make_contract(
            fields=[
                FieldDefinition(
                    name="city_sk",
                    type="long",
                    required=True,
                    description="Surrogate key; new for each SCD2 version",
                ),
                FieldDefinition(name="city_name", type="string"),
            ],
            table_name="gold.dim_city",
        )
        ddl = generate_ddl(contract, backend="spark")
        stmts = split_sql_statements(ddl)
        assert len(stmts) == 1
        assert "Surrogate key; new for each SCD2 version" in stmts[0]
        assert stmts[0].count("(") == stmts[0].count(")")

    def test_create_table_executes_one_intact_statement(self, monkeypatch):
        """End-to-end through create_table: the backend receives whole SQL."""
        spark_calls = []
        fake_sql_module = type("FakeSparkModule", (), {})()
        fake_sql_module.SparkSession = type(
            "FakeSparkSession",
            (),
            {
                "builder": type(
                    "Builder",
                    (),
                    {
                        "getOrCreate": staticmethod(
                            lambda: type("Spark", (), {"sql": lambda self, stmt: spark_calls.append(stmt)})()
                        )
                    },
                )()
            },
        )
        monkeypatch.setitem(sys.modules, "pyspark", type("FakePyspark", (), {})())
        monkeypatch.setitem(sys.modules, "pyspark.sql", fake_sql_module)

        contract = _make_contract(
            fields=[
                FieldDefinition(
                    name="city_sk",
                    type="long",
                    required=True,
                    description="Surrogate key; new for each SCD2 version",
                ),
            ],
            table_name="gold.dim_city",
        )
        create_table(contract, "spark")
        creates = [s for s in spark_calls if s.startswith("CREATE TABLE")]
        assert len(creates) == 1
        assert "Surrogate key; new for each SCD2 version" in creates[0]
        assert creates[0].rstrip().endswith(")")


# ── Partitioning a country key across backends ──────────────────────────────────
# `partition_by: [country_code]` is the natural key for a country-partitioned mesh. It is valid
# on Spark / Databricks. BigQuery was handed `PARTITION BY country_code` — a STRING column,
# which it rejects — and Snowflake silently got nothing. Neither said anything.

_COUNTRY_FIELDS = [
    FieldDefinition(name="trip_id", type="string", required=True),
    FieldDefinition(name="country_code", type="string"),
    FieldDefinition(name="trip_date", type="date"),
    FieldDefinition(name="requested_at", type="timestamp"),
    FieldDefinition(name="rider_seq", type="integer"),
]


def _country_contract(partition_by, cluster_by=None):
    return _make_contract(
        fields=_COUNTRY_FIELDS, table_name="silver.trips", partition_by=partition_by, cluster_by=cluster_by
    )


@pytest.fixture()
def warnings_log():
    from loguru import logger

    lines = []
    sink = logger.add(lambda m: lines.append(str(m)), level="WARNING", format="{message}")
    yield lines
    logger.remove(sink)


class TestCountryPartitionAcrossBackends:
    def test_databricks_partitions_on_a_string_key(self):
        """Spark / Delta partitions on any type — the country key is emitted as declared."""
        ddl = generate_ddl(_country_contract(["country_code"]), "databricks")
        assert "PARTITIONED BY (country_code)" in ddl

    def test_bigquery_never_partitions_on_a_string(self, warnings_log):
        """THE DEFECT: a STRING partition column is DDL BigQuery rejects."""
        ddl = generate_ddl(_country_contract(["country_code"]), "bigquery")
        assert "PARTITION BY" not in ddl
        assert "CLUSTER BY country_code" in ddl, "the key should still prune, as a cluster column"
        assert any("clustered instead" in w for w in warnings_log), "the move must be announced"

    def test_bigquery_partitions_on_a_date_and_clusters_the_country(self):
        """Both keys survive: the date partitions, the country clusters."""
        ddl = generate_ddl(_country_contract(["country_code", "trip_date"]), "bigquery")
        assert "PARTITION BY trip_date" in ddl
        assert "CLUSTER BY country_code" in ddl

    def test_bigquery_partitions_a_timestamp_by_day(self):
        ddl = generate_ddl(_country_contract(["requested_at"]), "bigquery")
        assert "PARTITION BY DATE(requested_at)" in ddl

    def test_bigquery_uses_only_one_partition_column(self):
        """Two date-like columns: the first partitions, the second clusters — never both."""
        ddl = generate_ddl(_country_contract(["trip_date", "requested_at"]), "bigquery")
        assert ddl.count("PARTITION BY") == 1
        assert "PARTITION BY trip_date" in ddl
        assert "CLUSTER BY requested_at" in ddl

    def test_bigquery_does_not_guess_integer_range_bounds(self):
        """RANGE_BUCKET needs bounds the contract does not state, so an integer clusters."""
        ddl = generate_ddl(_country_contract(["rider_seq"]), "bigquery")
        assert "RANGE_BUCKET" not in ddl and "PARTITION BY" not in ddl
        assert "CLUSTER BY rider_seq" in ddl

    def test_bigquery_caps_clustering_at_four_columns(self, warnings_log):
        ddl = generate_ddl(
            _country_contract(["country_code", "rider_seq"], cluster_by=["trip_id", "trip_date", "requested_at"]),
            "bigquery",
        )
        cluster_line = next(line for line in ddl.splitlines() if line.startswith("CLUSTER BY"))
        assert len(cluster_line.replace("CLUSTER BY", "").split(",")) == 4
        assert any("at most 4" in w for w in warnings_log)

    def test_snowflake_says_it_cannot_partition(self, warnings_log):
        """Silently dropping the key read as 'partitioned' on every platform when it was not."""
        ddl = generate_ddl(_country_contract(["country_code"]), "snowflake")
        assert "PARTITION" not in ddl
        assert any("Snowflake has no user-defined partitions" in w and "cluster_by" in w for w in warnings_log)

    def test_snowflake_is_not_auto_clustered(self):
        """Snowflake Automatic Clustering is billed; a cost is opted into, not inherited."""
        ddl = generate_ddl(_country_contract(["country_code"]), "snowflake")
        assert "CLUSTER BY" not in ddl

    def test_snowflake_still_honours_an_explicit_cluster_by(self):
        ddl = generate_ddl(_country_contract([], cluster_by=["country_code"]), "snowflake")
        assert "CLUSTER BY (country_code)" in ddl

    def test_other_backends_warn_rather_than_drop_silently(self, warnings_log):
        ddl = generate_ddl(_country_contract(["country_code"]), "duckdb")
        assert "PARTITION" not in ddl
        assert any("duckdb" in w and "not emitted" in w for w in warnings_log)


def test_an_empty_first_load_creates_the_local_table(tmp_path, monkeypatch):
    """A local run keeps a catalog table as a Delta folder under LAKELOGIC_TABLE_ROOT. When the
    first load has no rows, the empty table must still be made there, or the next layer fails
    on a missing path."""
    from deltalake import DeltaTable

    monkeypatch.setenv("LAKELOGIC_TABLE_ROOT", str(tmp_path))
    _init_delta_table_from_contract(_make_contract(table_name="`acme_dev`.bronze.orders"))
    table = DeltaTable(str(tmp_path / "acme_dev" / "bronze" / "orders"))
    assert "order_id" in [f.name for f in table.schema().fields]


def test_a_catalog_table_is_left_alone_without_a_local_root(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKELOGIC_TABLE_ROOT", raising=False)
    monkeypatch.chdir(tmp_path)
    _init_delta_table_from_contract(_make_contract(table_name="acme_dev.bronze.orders"))
    assert list(tmp_path.iterdir()) == []
