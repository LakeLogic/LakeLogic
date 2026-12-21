# Installation

LakeLogic is designed to be lightweight — install only what you need and scale up anytime.

> **Analogy:** Think of LakeLogic like a Swiss Army knife. The base package gives you the blades: the Polars and DuckDB engines. Extras snap on tools — Spark for big data, notifications for alerting, database connectors for CDC, and readers for documents and SFTP.

---

## Quick Install

```bash
# Recommended — fast, conflict-free
uv pip install "lakelogic[polars]"

# Or with pip
pip install "lakelogic[polars]"
```

That's it. You're ready to run your first contract.

---

## Choose Your Extras

### Engines — How You Process Data

Pick the engine that matches your workload:

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[polars]` | Polars + Delta Lake + Excel/XML readers | **Start here** — fast local processing, notebooks, CI/CD |
| `[spark]` | PySpark | Petabyte-scale Lakehouse jobs on Databricks |
| `[duckdb]` | DuckDB + Pandas + PyArrow + Delta | Analytical SQL workloads, fast local queries |
| `[engines]` | All of the above | Want everything — switch engines freely |

### Data Sources — Where You Read From

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[databases]` | SQL Server, PostgreSQL, MySQL, MongoDB | CDC ingestion from operational databases |
| `[azuresql]` | SQL Server + Azure AD auth | Azure SQL Database / Managed Instance |
| `[postgresql]` | PostgreSQL + Azure AD auth | PostgreSQL CDC |
| `[mysql]` | MySQL connector | MySQL CDC · 🔜 *connector wrapper coming soon* |
| `[mongodb]` | MongoDB connector | Document store ingestion · 🔜 *connector wrapper coming soon* |
| `[api]` | REST API client | Pulling data from HTTP APIs |
| `[sftp]` | SFTP/SSH client | File-based ingestion from remote servers |
| `[dlt]` | dlt + PyArrow | Declarative API ingestion · 🔜 *contract integration coming soon* |

### Streaming — Real-Time Processing

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[streaming]` | Kafka + SSE + WebSocket connectors | Streaming ingestion transports |
| `[kafka]` | Apache Kafka client | Kafka-based event pipelines |
| `[sse]` | Server-Sent Events client | Wikimedia, live feeds |
| `[websocket]` | WebSocket client | Coinbase, Binance, live APIs |

### Cloud & Warehouses — Where You Deploy

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[delta]` | Delta Lake + Azure + AWS + GCP storage | Spark-free Delta table reads/writes |
| `[azure]` | Azure AD + Key Vault + Blob Storage + Databricks SDK | Azure-native deployments |
| `[snowflake]` | Snowflake connector | Run contracts directly in Snowflake |
| `[bigquery]` | BigQuery client | Run contracts directly in BigQuery |
| `[cloud]` | All cloud providers + messaging + warehouses | Multi-cloud deployments |

### Notifications & Secrets — Who Gets Alerted

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[notifications]` | Apprise + Jinja2 + Key Vault + Secrets Manager + HVAC | Slack, Teams, Email, PagerDuty alerts |
| `[notify]` | Apprise + HashiCorp Vault | Lightweight notification setup |
| `[azure_messaging]` | Azure Service Bus + Event Grid | Azure-native event routing |
| `[aws_messaging]` | AWS SQS/SNS via Boto3 | AWS-native event routing |
| `[gcp_messaging]` | Google Cloud Pub/Sub | GCP-native event routing |

### AI & Profiling — Smart Contract Generation

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[ai]` | OpenAI + Anthropic + Google GenAI | AI-powered contract bootstrap (`lakelogic bootstrap --ai`) |
| `[pii]` | DataProfiler + Presidio | Automatic PII detection, profiling, and anonymization |

### Bundles — Pre-Packaged Combinations

| Extra | What You Get | Best For |
| :--- | :--- | :--- |
| `[all]` | Base install (backwards compat) | Minimal footprint |
| `[enterprise]` | Spark + PII + notebooks | Full-stack enterprise deployment |
| `[cli]` | Typer CLI framework | `lakelogic` command-line tool |

---

## Engine Selection Tips

> **Rule of thumb:** Start with `[polars]`. If you hit scale limits, switch to `[spark]`. If you want SQL-native analytics, try `[duckdb]`. Your contracts work on all three — zero code changes.

| Scenario | Recommended Engine |
| :--- | :--- |
| Local development, notebooks, CI/CD | **Polars** — fastest startup, smallest footprint |
| Databricks, Unity Catalog, petabyte-scale | **Spark** — distributed, Delta-native |
| Analytical queries, fast local SQL | **DuckDB** — SQL-first, great for ad-hoc work |
| Don't know yet | **Polars** — you can always switch later |

### Polars 2

LakeLogic runs on Polars 1 and Polars 2. On Polars 2 it uses the in-memory engine, because the streaming engine Polars 2 starts with does not keep row order. The setting applies to the whole Python process. To choose the streaming engine, set this before starting Python:

```bash
export POLARS_ENGINE_AFFINITY=streaming
```

Contracts that take a "first" or "last" value without an order column can give different results on the streaming engine.

### DuckDB 2

LakeLogic runs on DuckDB 1 and DuckDB 2. Rules mean the same on both: in a rule, `~` always asks for the whole value to match, although DuckDB 2 on its own reads `~` as "contains". Database files LakeLogic writes stay readable by DuckDB 1.

### On Linux: set the memory option

On some newer Linux kernels, Polars and DuckDB can return wrong values (zeros) because of how their memory allocator gives memory back. Set these before starting Python, in your shell, job or container:

```bash
export _RJEM_MALLOC_CONF=muzzy_decay_ms:0
export DUCKDB_JE_MALLOC_CONF=muzzy_decay_ms:0
```

In a Dockerfile:

```dockerfile
ENV _RJEM_MALLOC_CONF=muzzy_decay_ms:0
ENV DUCKDB_JE_MALLOC_CONF=muzzy_decay_ms:0
```

Windows and macOS do not need it.

After installing, warm your environment for Delta Lake support:

```bash
lakelogic setup-oss
```

---

## Developer Installation

If you want to contribute to LakeLogic:

```bash
git clone https://github.com/lakelogic/LakeLogic.git
cd lakelogic
uv sync
uv run pytest
```

**Requirements:** Python 3.9+ · Windows, macOS, or Linux
