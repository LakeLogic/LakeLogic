<picture>
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/LakeLogic/LakeLogic/main/docs/assets/lakelogic_core_banner_light.png">
  <img src="https://raw.githubusercontent.com/LakeLogic/LakeLogic/main/docs/assets/lakelogic_core_banner_dark.png" alt="LakeLogic Core: run pipelines from YAML contracts. Source data and contract.yaml go into LakeLogic Core, which runs and checks them; rows that pass configured checks go to target storage (Delta, Iceberg, DuckLake, Parquet), failed rows go to quarantine with reasons. Polars, DuckDB or Spark.">
</picture>

# LakeLogic Core

**Run data pipelines from YAML contracts.**

[![Documentation](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://docs.lakelogic.io/)
[![PyPI](https://img.shields.io/pypi/v/lakelogic?logo=pypi&logoColor=white)](https://pypi.org/project/lakelogic/)
[![CI](https://github.com/LakeLogic/LakeLogic/actions/workflows/ci-gate.yml/badge.svg)](https://github.com/LakeLogic/LakeLogic/actions/workflows/ci-gate.yml)
[![codecov](https://codecov.io/gh/LakeLogic/LakeLogic/graph/badge.svg)](https://codecov.io/gh/LakeLogic/LakeLogic)
[![Python](https://img.shields.io/badge/python-3.11+-blue?logo=python&logoColor=white)](https://www.python.org)
[![License](https://img.shields.io/badge/license-Apache%202.0-green)](https://github.com/LakeLogic/LakeLogic/blob/main/LICENSE)

Define your sources, transformations and quality rules in an [Open Lakehouse Contract (OLC)](https://olc.lakelogic.io/). LakeLogic Core runs the supported steps with Polars, DuckDB or Spark, separating accepted rows from failed rows and recording why they failed.

Test locally, check contract changes in CI and run pipelines in your supported environment.

**OLC defines the contract. LakeLogic Core executes it.** Core is the open-source reference runtime; supported features vary by engine and storage format. See the [capability matrix](https://docs.lakelogic.io/capabilities.html).

> **Using an AI agent?** After `pip install lakelogic`, have it run `lakelogic agent-guide`:
> install extras, running a contract, where output, quarantine and run logs go (files, tables or
> databases), and every command. For the contract format: `olc guide`.

[**Open the quickstart notebook**](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/00_quickstart.ipynb) · [Documentation](https://docs.lakelogic.io/) · [Examples](https://docs.lakelogic.io/examples.html)

![LakeLogic Architecture](https://raw.githubusercontent.com/LakeLogic/LakeLogic/main/docs/assets/lakelogic_architecture.png)

## The Problem It Solves

Data teams repeatedly rebuild the same controls in notebooks and pipelines:

- schema checks and business rules;
- accepted and quarantined outputs;
- PII handling and lineage metadata;
- incremental processing and materialization;
- deployment checks for contract changes.

LakeLogic puts those expectations in a version-controlled contract and provides the execution machinery around it. Business meaning stays visible in YAML; complex transformations can remain in normal, testable Python or SQL.

## Quick Start

Install the base package:

```bash
pip install lakelogic
```

The fastest complete introduction is the [quickstart notebook](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/00_quickstart.ipynb). It creates sample data, executes a contract, and shows accepted and quarantined records without requiring a local Spark environment.

A contract starts with the fields and rules that matter to the data product. Save this as `orders_contract.yaml`:

```yaml
version: 1.0.0
dataset: orders

info:
  title: E-Commerce Orders
  owner: data-team@company.com
  target_layer: silver

model:
  fields:
    - name: order_id
      type: integer
      required: true
    - name: customer_email
      type: string
      required: true
      pii: true
      masking: partial
      classification: confidential
    - name: amount
      type: float
      required: true

quality:
  row_rules:
    - name: valid_email
      sql: "customer_email LIKE '%@%.%'"
    - name: positive_amount
      sql: "amount > 0"
```

Run it through the Python API. The first step makes 100 sample orders from the contract, two of which break its rules:

```python
from lakelogic import DataGenerator, DataProcessor

orders = DataGenerator("orders_contract.yaml", seed=10).generate(rows=100, invalid_ratio=0.02)
orders.select("order_id", "customer_email", "amount").write_csv("orders.csv")

processor = DataProcessor("orders_contract.yaml", engine="polars")
result = processor.run_source("orders.csv")

print(f"Accepted: {result.good_count}")
print(f"Quarantined: {result.bad_count}")
print(f"Quality score: {result.quality_score:.1f}")
```

For a validation run, LakeLogic returns the accepted and quarantined rows with counts and diagnostic context. Materialization, alerts, retention, and catalog behaviour depend on the contract, selected engine, and connected infrastructure.

To check a contract before deployment:

```bash
lakelogic validate \
  --contract orders_contract.yaml \
  --gates pii_classification
```

The `pii_classification` gate fails when a personal data field has no masking or no classification. Add the command to your pull-request workflow to reject a change when a configured gate fails.

## Core Capabilities

| Capability | What LakeLogic provides |
| :--- | :--- |
| **Executable contracts** | Strictly parsed YAML for schemas, row rules, dataset rules, service levels, lineage, and materialization. |
| **Quality and quarantine** | Accepted and failed records, rule-level diagnostics, run counts, and quality scores. |
| **Contract checks in CI/CD** | Checks the structure of a contract, and that personal data fields declare masking and a classification. |
| **Multiple execution engines** | A common contract model across Polars, DuckDB, and Spark, with documented engine-specific boundaries. |
| **Lakehouse patterns** | Incremental processing, Delta or Iceberg outputs, merge strategies, SCD Type 2, dependencies, and external transformation logic. |
| **Operational evidence** | Structured run logs, execution metadata, lineage evidence, and optional notification integrations. |

See the [complete capability matrix](https://docs.lakelogic.io/capabilities.html) before choosing an engine or storage format.

## Engine Support

| Engine | Best suited to | Installation and boundaries |
| :--- | :--- | :--- |
| **Polars** | Local development, notebooks, CI, and fast single-node processing | Included in the base package. Delta support uses delta-rs. |
| **DuckDB** | Local analytical SQL and embedded workflows | Included in the base package. Some catalog and materialization combinations differ from Spark. |
| **Spark** | Distributed lakehouse workloads and managed catalogs such as Unity Catalog | Install with `pip install "lakelogic[spark]"`. Managed catalog features depend on the Spark platform and its configuration. |

The contract model is shared, but engines are not identical. Review [engine and format capabilities](https://docs.lakelogic.io/capabilities.html) for supported combinations.

## Where Data Mesh Fits

LakeLogic can provide shared contract machinery for a data mesh while domain teams retain ownership of business meaning.

| Data-mesh principle | LakeLogic's role |
| :--- | :--- |
| **Domain ownership** | Domain teams version contracts alongside the data products they own. |
| **Data as a product** | Contracts make schemas, rules, service expectations, and dependencies explicit. |
| **Self-service platform** | Teams reuse common validation and execution interfaces across supported engines. |
| **Federated governance** | Platform standards can be expressed as shared defaults and checked alongside domain-specific rules. |

LakeLogic does not create organisational ownership, access policies, alert delivery, or regulatory compliance by itself. It supplies contract declarations, runtime controls, and evidence that can participate in those wider systems.

## Learn by Doing

| Guide | Use it to explore |
| :--- | :--- |
| [Quickstart](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/00_quickstart.ipynb) | Your first contract, generated data, validation, and quarantine. |
| [Data Quality and Trust](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/01_data_quality_trust.ipynb) | Schema rules, business rules, reconciliation, and medallion flows. |
| [Compliance and Governance](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/02_compliance_governance.ipynb) | PII-handling and governance patterns that must be combined with organisational controls. |
| [Engine and Scale](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/03_engine_scale.ipynb) | Polars, DuckDB, Spark, incremental execution, and dimensional modelling. |
| [Developer Experience](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/04_developer_experience.ipynb) | Validation, diagnostics, CI/CD, and development workflows. |
| [Data Generation and AI](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/05_data_generation_ai.ipynb) | Synthetic test data and optional AI-assisted workflows. |
| [Integrations](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/06_integrations.ipynb) | dbt, dlt, databases, streaming sources, and notifications. |
| [Streaming Benchmark](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/12_streaming_benchmark.ipynb) | Kafka into Delta with Polars, DuckDB and Spark: throughput, freshness, quarantine and rerun safety. |

## Documentation

- [Installation and optional dependencies](https://docs.lakelogic.io/installation.html)
- [Complete contract reference](https://docs.lakelogic.io/contract_template.html)
- [Capabilities and engine boundaries](https://docs.lakelogic.io/capabilities.html)
- [Pipeline concepts](https://docs.lakelogic.io/pipelines.html)
- [Reconciliation](https://docs.lakelogic.io/reconciliation.html)
- [Notifications](https://docs.lakelogic.io/notifications.html)
- [Full documentation site](https://docs.lakelogic.io/)

## Contributing

Contributions and issue reports are welcome. See [CONTRIBUTING.md](https://github.com/LakeLogic/LakeLogic/blob/main/CONTRIBUTING.md) for the development workflow and [developer installation](https://docs.lakelogic.io/installation.html#developer-installation) for environment setup.

## License

LakeLogic is available under the [Apache 2.0 License](https://github.com/LakeLogic/LakeLogic/blob/main/LICENSE).
