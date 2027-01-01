---
title: LakeLogic — Open-Source Data Contracts
description: The open-source reference framework for Open Lakehouse Contracts.
---

<div class="hero-banner"><img src="assets/lakelogic_core_banner_dark.png#only-dark" alt="LakeLogic Core: run pipelines from YAML contracts. Rows that pass configured checks go to target storage; failed rows go to quarantine with reasons. Polars, DuckDB or Spark."><img src="assets/lakelogic_core_banner_light.png#only-light" alt="LakeLogic Core: run pipelines from YAML contracts. Rows that pass configured checks go to target storage; failed rows go to quarantine with reasons. Polars, DuckDB or Spark."></div>

<div class="hero-cta"><a class="md-button md-button--primary" href="#start-in-five-minutes">Get started →</a> <a class="md-button md-button--secondary" href="examples.html">Browse examples</a> <a class="md-button" href="installation.html">Install locally</a> <a class="md-button" href="https://github.com/lakelogic/LakeLogic" target="_blank">★ Star on GitHub</a></div>

*The open-source reference framework for Open Lakehouse Contracts.*

Validate and execute OLC contracts across Polars, DuckDB and Spark, from local development through CI and production pipelines.

## Start in Five Minutes

Install the base package:

```bash
pip install lakelogic
```

Then copy these four steps. They need no Spark, cloud account or data of your own.

<div class="ll-howitworks" markdown>
=== "1. Define"

    ```yaml title="orders_contract.yaml"
    version: 1.0.0
    dataset: orders

    info:
      title: Orders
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

=== "2. Run"

    ```python title="quickstart.py"
    from lakelogic import DataGenerator, DataProcessor

    # Make 100 sample orders from the contract. Two of them break its rules.
    orders = DataGenerator("orders_contract.yaml", seed=10).generate(
        rows=100,
        invalid_ratio=0.02,
    )
    orders.select("order_id", "customer_email", "amount").write_csv("orders.csv")

    processor = DataProcessor("orders_contract.yaml", engine="polars")
    result = processor.run_source("orders.csv")

    print(f"Accepted: {result.good_count}")
    print(f"Quarantined: {result.bad_count}")
    for reasons in result.bad["_lakelogic_errors"]:
        print("-", reasons[0])
    ```

    Save both files in the same folder, then run `python quickstart.py`. To use your own data, skip the first step and pass your file to `run_source`.

=== "3. Inspect"

    ```text title="Result"
    Accepted: 98
    Quarantined: 2
    - Rule failed: positive_amount (amount > 0)
    - Rule failed: customer_email_required ("customer_email" IS NOT NULL)
    ```

    Row-level failures can be inspected or written to a quarantine target. Dataset-level rules can stop downstream processing when a configured threshold is breached.

=== "4. Check in CI"

    ```bash title="Pre-deployment validation"
    lakelogic validate \
      --contract orders_contract.yaml \
      --gates pii_classification
    ```

    Add the command to your pull-request workflow to reject changes when a configured gate fails. The `pii_classification` gate fails when a personal data field has no masking or no classification.

</div>

Prefer a notebook? [Open the quickstart on GitHub](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/00_quickstart.ipynb).

---

!!! abstract "Built on the Open Lakehouse Contract"
    LakeLogic is the reference framework for the **[Open Lakehouse Contract (OLC)](https://olc.lakelogic.io/)** — the open, engine-neutral standard for lakehouse data contracts. Your `.yaml` contracts are portable OLC documents; LakeLogic executes them identically across Polars, DuckDB, and Spark. See the [OLC reference](https://olc.lakelogic.io/reference/anatomy.html) for the full spec.

## Choose an Execution Engine

The contract model is shared across engines, but their storage and catalog capabilities are not identical.

| Engine | Start here when you need | Notes |
| --- | --- | --- |
| **Polars** | Local development, notebooks, CI, and fast single-node processing | Included in the base package. Delta operations use delta-rs. |
| **DuckDB** | Embedded analytical SQL and local workflows | Included in the base package. Some materialization combinations differ from Spark. |
| **Spark** | Distributed lakehouse workloads and managed catalogs | Install with `pip install "lakelogic[spark]"`. Platform configuration still applies. |

Review the [engine and format capability matrix](capabilities.md) before selecting a catalog, table format, or materialization strategy.

## Choose Your Path

<div class="grid cards" markdown>

- :material-check-decagram-outline: **[Build trusted data products](contracts/data_product_contracts/index.md)**
  <hr>
  Define schemas, row rules, dataset rules, quarantine behaviour, service levels, and materialization.

- :material-test-tube: **[Test contracts and generated data](examples.md)**
  <hr>
  Run guided notebooks for quality checks, edge cases, dimensional models, and integrations.

- :material-engine-outline: **[Select engines and deployment patterns](deployment_patterns.md)**
  <hr>
  Compare local, CI, Spark, Delta, Iceberg, and catalog-aware execution paths.

- :material-file-tree: **[Organise domain-owned contracts](organization.md)**
  <hr>
  Structure domains, systems, ownership, shared defaults, and registries without centralising business meaning.

- :material-shield-lock-outline: **[Implement governance controls](contracts/compliance.md)**
  <hr>
  Declare PII-handling and retention patterns, then connect them to the access, audit, and legal controls your organisation requires.

- :material-robot-outline: **[Explore optional AI workflows](llm_extraction.md)**
  <hr>
  Use configured providers to assist contract onboarding or extract structured data before normal contract validation.

</div>

## What LakeLogic Controls

LakeLogic parses contract declarations, executes supported validation and transformation rules, separates accepted and failed records, and emits run evidence. It can also materialize outputs, evaluate service-level thresholds, and invoke configured notification integrations.

LakeLogic does not create domain ownership, cloud permissions, alert-delivery infrastructure, retention jobs, or regulatory compliance by itself. Those responsibilities remain with your platform and organisation. The contract provides a versioned control surface that can participate in them.

For catalog-specific behaviour, see [capabilities](capabilities.md), [cloud integration](cloud_integration.md), and [automatic credentials](automatic_credentials.md).

## LakeLogic vs. LakeLogic Platform

**LakeLogic (open source)** is the reference framework — it runs your OLC contracts anywhere. **LakeLogic Platform** is the commercial layer built on top of it: it discovers your estate, designs and delivers lakehouses from your contracts, and turns the telemetry the open-source framework emits into org-wide observability, governance, and AI-assisted incident resolution.

| | LakeLogic (open source) | LakeLogic Platform |
| --- | --- | --- |
| License | Apache 2.0 · free | Commercial |
| Run contracts — schema, quality, PII, lineage, SLOs — on Polars / DuckDB / Spark, plus Snowflake and BigQuery | ✓ | ✓ |
| Local development + CI validation gates | ✓ `lakelogic validate` | ✓ |
| Materialization (Delta / Iceberg / DuckLake / Parquet, and any destination dlt supports) | ✓ | ✓ |
| Quarantine, reconciliation, run evidence | ✓ | ✓ |
| Documents (PDF, Word, PowerPoint, images) read into governed tables | ✓ `lakelogic[documents]` | ✓ |
| Hosting | Self-hosted / your infrastructure | Managed, or in your VPC / on-premises (Enterprise) |
| Cross-pipeline observability | Emits telemetry | Consumes it |
| Estate discovery — scan connected platforms and storage, profile the data, draft contracts from what exists | — | ✓ |
| Lakehouse Studio — design bronze / silver / gold, test on your sample or synthetic data, deliver to Databricks, Fabric, Snowflake, BigQuery or Docker as a pull request | — | ✓ |
| Contract Studio — visual authoring & review | — | ✓ |
| Change checks — contract standards checked on every pull request | — | ✓ |
| Zeus — agentic AI incident diagnosis & resolution (MTTR) | — | ✓ |
| Lineage Explorer + governance / compliance dashboards | — | ✓ |

The contract is the same portable OLC document in both — start on open source, and nothing you write is locked in.

## Continue Learning

- [Installation and optional dependencies](installation.md)
- [Complete annotated contract](contract_template.md)
- [CLI reference](cli.md)
- [Pipeline concepts](pipelines.md)
- [Reconciliation](reconciliation.md)
- [Observability and run evidence](observability.md)
- [Notifications](notifications.md)
- [Architecture](architecture_diagram.md)

---

**Ready to try it?** [Run the quickstart](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/00_quickstart.ipynb){: target="_blank" } or [install LakeLogic locally](installation.md).
