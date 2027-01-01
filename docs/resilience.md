# Pipeline Resilience

> **Think of a data pipeline like a commercial flight.**
> A well-engineered plane doesn't crash because of one engine hiccup — it retries the ignition, alerts the crew, and if things get really bad, safely diverts to the nearest airport. Your data pipeline should work the same way.

Production data pipelines face transient failures daily — cloud storage throttling, network timeouts, credential expiries, and service outages. LakeLogic builds resilience directly into `pipeline.run()` so your pipelines **recover automatically** without custom orchestration code.

---

## Feature Overview

| Feature | What it does | Analogy |
| :--- | :--- | :--- |
| **Retry** | Re-attempts failed entities with exponential backoff | *A delivery driver tries a second time if nobody answers the door* |
| **Timeout** | Fails entities that run longer than expected and moves on | *A chef pulls a burnt dish off the stove instead of waiting forever* |
| **Circuit Breaker** | Stops trying when infrastructure is clearly down | *A fire alarm evacuates the building instead of checking each room* |
| **Checkpointing** | Resumes from where a previous run left off | *A bookmark lets you continue reading instead of starting from page 1* |

All four features are **opt-in with sensible defaults** — existing pipelines see zero behaviour change.

### A "Best-Effort" Philosophy

LakeLogic's pipeline runner is designed specifically as a **"best-effort" wave mechanism**. One failed entity does not stop the others, whether entities run one at a time or with `parallel=True`.

If `table_a` hits an extraction error or passes its `entity_timeout_minutes`, the runner records the failure in the run summary and the run log (and with LakeLogic, when connected) and carries on. Entities that read `table_a` are left out, and so is anything that reads those, so Gold is never built from data that did not load:

| Status in the run summary | Meaning |
| :--- | :--- |
| `failed` | The entity did not load. Its error says why. |
| `skipped_upstream_failed` | Not run, because an entity it reads did not load. Its error names which one. |

What an entity reads is taken from `depends_on`, `source`, `links` and the tables named in its transformation SQL. A table read only inside your own Python code needs a `depends_on` line.

A contract that `_system.yaml` lists but whose file is missing is a `failed` entity too, and its error names the file. Set `enabled: false` on an entry you want left out.

`pipeline.run()` returns the summary and does not raise when an entity fails. End your job with a check, so the orchestrator sees the failure:

```python
summary = pipeline.run(target_layers="bronze,silver,gold", parallel=True)
if summary.has_failures():
    raise RuntimeError(summary.failure_details())
```

---

## Retry with Exponential Backoff

> **Business value:** A single Azure 429 (throttling) error on one entity no longer fails your entire pipeline run. The entity retries automatically while the rest of the pipeline continues.

```python
pipeline.run(
    target_layers="bronze,silver",
    retry_attempts=3,  # Try each entity up to 3 times
    retry_base_wait_seconds=30,  # 30s → 60s → 120s between attempts
)
```

### How It Works

```mermaid
sequenceDiagram
    participant P as Pipeline
    participant E as Entity (events)
    participant A as Azure Storage

    P->>E: Process entity
    E->>A: Read source data
    A-->>E: 429 Too Many Requests
    Note over E: ⚠️ Attempt 1/3 failed
    Note over E: Wait 30s...
    E->>A: Retry read
    A-->>E: 200 OK
    E->>P: ✅ Succeeded on attempt 2/3
```

### What You See in Logs

```log
⚠️ Attempt 1/3 failed for events (OSError): 429 Too Many Requests. Retrying in 30s...
  Traceback (most recent call last):
    File "runner.py", line 1325, in _process_single_contract
      ...
  OSError: 429 Too Many Requests

✅ events succeeded on attempt 2/3
```

Every failed attempt logs the **full exception type, message, and traceback**. Nothing is hidden or wrapped — unlike some retry libraries that obscure the original error behind a generic `RetryError`.

### Key Design Decisions

| Decision | Rationale |
| :--- | :--- |
| Per-entity, not per-pipeline | Only failed entities retry. Succeeded entities don't re-run. |
| Exponential backoff | Azure throttling penalises fixed-interval retries. Doubling the wait each time gives the service time to recover. |
| Default `retry_attempts=1` | Backward compatible. Existing pipelines are unaffected. |
| No external dependency | Pure stdlib — zero additional packages required. |

---

## Entity Timeout

> **Business value:** A single runaway Spark query scanning terabytes of unpartitioned data can block your entire pipeline for hours. Timeouts ensure no single entity holds the pipeline hostage.

```python
pipeline.run(
    target_layers="bronze,silver",
    entity_timeout_minutes=10,  # 10 minutes per entity
)
```

### Retry Sequence

Each entity runs inside a monitored thread. If it exceeds the timeout, LakeLogic records the entity as **failed** straight away, so the run ends as a failure, and raises an `EntityTimeoutError`.

A running thread cannot be killed, so LakeLogic makes sure two attempts never write the same table:

| When the limit passed, the attempt | What happens |
| :--- | :--- |
| had not written anything yet | It stops before its first write. The entity is retried if you set `retry_attempts`. |
| had started writing | It is left to finish and is **not** retried. Its result is logged with `finished_after_time_limit: true`. |

The platform may keep working on a query that was already sent until it finishes. To stop the whole job, set a timeout on the job in your orchestrator as well.

```python
# Combined: timeout + retry
pipeline.run(
    target_layers="bronze,silver",
    entity_timeout_minutes=10,  # 10 min per entity attempt
    retry_attempts=2,  # Retry once if it timed out before writing
    retry_base_wait_seconds=60,
)
```

### Timeout Recommendations

| Scenario | Recommended `entity_timeout_minutes` |
| :--- | :--- |
| Bronze (file ingestion) | 5–10 |
| Silver (transformations) | 10–30 |
| Gold (aggregations/SCD2) | 20–60 |
| Development / testing | 2 (fail fast) |

!!! tip
    Start with generous timeouts and tighten them as you learn your pipeline's normal execution profile. The run log captures execution duration per entity, giving you the data to set informed thresholds.

---

## Circuit Breaker

> **Business value:** When Azure Storage is completely down, a 50-entity data mesh pipeline without a circuit breaker would spend **50 × 3 retries × 2 min backoff = 5 hours** discovering what you already know after the third failure: *the infrastructure is down*.

```python
pipeline.run(
    target_layers="bronze,silver,gold",
    retry_attempts=3,
    retry_base_wait_seconds=30,
    max_consecutive_failures=3,  # Stop after 3 entities fail in a row
)
```

### Circuit Breaker Flow

```mermaid
flowchart LR
    A[events] -->|❌ Failed| B[sessions]
    B -->|❌ Failed| C[pageviews]
    C -->|❌ Failed| D{Circuit Breaker}
    D -->|🔴 Tripped| E[users ⏭️ SKIPPED]
    D -->|🔴 Tripped| F[products ⏭️ SKIPPED]
    D -->|🔴 Tripped| G[orders ⏭️ SKIPPED]
```

The failure counter **resets to zero on any success**. So if `events` fails but `sessions` succeeds, the counter goes back to 0. The circuit breaker only trips on *consecutive* failures — indicating a systemic infrastructure problem, not an entity-specific bug. With `parallel=True`, entities already running are allowed to finish.

### Circuit Breaker Log Output

```log
❌ All 3 attempts exhausted for events (OSError): 403 Forbidden
❌ All 3 attempts exhausted for sessions (OSError): 403 Forbidden
❌ All 3 attempts exhausted for pageviews (OSError): 403 Forbidden
🔴 Circuit breaker tripped: 3 consecutive failures. Skipping remaining entities to avoid wasted retries.
```

### Data Mesh Scale

In a data mesh with multiple domains, the circuit breaker becomes essential:

| Domain | Entities | Without circuit breaker | With circuit breaker (3) |
| :--- | :--- | :--- | :--- |
| Marketing | 4 | 4 × 3 retries = 12 attempts | 3 attempts → abort |
| Sales | 8 | 8 × 3 retries = 24 attempts | 3 attempts → abort |
| Finance | 12 | 12 × 3 retries = 36 attempts | 3 attempts → abort |
| **Total wasted time** | | **~72 retry cycles** | **~9 retry cycles** |

---

## Checkpointing (Resume from Failed Run)

> **Business value:** A 49-entity pipeline fails on entity #25 after 45 minutes of processing. Without checkpointing, you re-run the entire pipeline — wasting 45 minutes re-processing 24 entities that already succeeded. With checkpointing, you resume from entity #25.

```python
# First run fails partway through
summary = pipeline.run(target_layers="bronze,silver")
# summary.run_id = "abc123-def456-..."

# Resume from where it failed — skip already-succeeded entities
summary = pipeline.run(
    target_layers="bronze,silver",
    resume_from_run="abc123-def456-...",
)
```

### Checkpoint Sequence

```mermaid
sequenceDiagram
    participant R as Run Log (Delta)
    participant P as Pipeline

    P->>R: Query: pipeline_run_id = "abc123" AND status = "succeeded"
    R-->>P: {bronze:events ✅, bronze:sessions ✅}
    Note over P: Skip events, sessions
    P->>P: Process pageviews (failed last time)
    P->>P: Process users (never attempted)
```

1. The pipeline queries the **run log** (`run_log_table`: on Spark a table name such as `catalog.schema.run_log`, never a path; on Polars and DuckDB a Delta or Parquet path) for entities that succeeded in the previous run
2. Builds a set of `"layer:entity"` keys (e.g., `"bronze:events"`)
3. Skips any entity that already has `status=succeeded` for that run
4. Processes only failed and never-attempted entities

Skipped entities are not logged again. If a resumed run fails too, a second resume from it loads the entities the first run finished once more.

### Checkpoint Log Output

```log
🔄 Resuming from run abc123-def456: skipping 2 already-succeeded entities (bronze:events, bronze:sessions)
  ⏭️ Skipping events [bronze] — already succeeded in run abc123-def456
  ⏭️ Skipping sessions [bronze] — already succeeded in run abc123-def456
  📄 [bronze] pageviews | Contract: Google Analytics Pageviews v1.0
  ✅ Materialized 1,200 rows for pageviews
```

### Why This Is Safe

| Layer | On re-run without checkpoint | Risk |
| :--- | :--- | :--- |
| **Bronze** (append) | Re-appends same data → duplicates | Low risk — duplicates are by-design audit signal |
| **Silver** (merge) | Re-merges → idempotent (same result) | No risk — merge deduplicates by primary key |
| **Gold** (overwrite) | Re-computes → idempotent | No risk — last write wins |

Checkpointing is a **time optimisation**, not a correctness requirement. LakeLogic's medallion architecture is inherently idempotent — but skipping 24 already-succeeded entities saves real compute cost and wall-clock time.

---

## Combining All Four

For production data mesh pipelines, use all four together:

```python
pipeline.run(
    target_layers="bronze,silver,gold",
    # Retry: recover from transient failures
    retry_attempts=3,
    retry_base_wait_seconds=30,
    # Timeout: prevent runaway entities
    entity_timeout_minutes=10,
    # Circuit breaker: fast-fail on infrastructure outage
    max_consecutive_failures=3,
    # Checkpoint: resume from last failure
    resume_from_run=last_failed_run_id,  # or None for fresh run
)
```

### Execution Flow

```mermaid
flowchart TD
    A[Start Entity] --> B{Checkpoint: Already succeeded?}
    B -->|Yes| C[⏭️ Skip]
    B -->|No| D{Circuit Breaker: Too many failures?}
    D -->|Yes| E[🔴 Skip remaining]
    D -->|No| F[Process Entity]
    F --> G{Succeeded?}
    G -->|Yes| H[Reset failure counter]
    G -->|No| I{Timeout?}
    I -->|Yes| J{Started writing?}
    I -->|No| K[Exception]
    J -->|Yes| N
    J -->|No| L{Retries left?}
    K --> L
    L -->|Yes| M[Wait exponential backoff]
    M --> F
    L -->|No| N[❌ Mark failed, increment failure counter]
```

---

## Reusable Retry Utility

The retry logic is available as a standalone utility for any part of your codebase — not just pipeline runs:

```python
from lakelogic.core.retry import retry_call, with_retry

# Functional style — wrap any call
result = retry_call(
    requests.get,
    args=("https://api.example.com/data",),
    attempts=3,
    base_wait_seconds=10,
    retry_on=(ConnectionError, TimeoutError),  # Only retry these
    label="API fetch",
)


# Decorator style
@with_retry(attempts=3, base_wait_seconds=5)
def upload_to_storage(data, path): ...
```

---

## Parameter Reference

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `retry_attempts` | `int` | `1` (no retry) | Max attempts per entity. Set to 3 for production. |
| `retry_base_wait_seconds` | `int` | `30` | Base wait between retries. Doubles each attempt: 30s → 60s → 120s. |
| `entity_timeout_minutes` | `int` | `None` (no limit) | Timeout per entity attempt, in minutes. The entity is recorded as failed. |
| `max_consecutive_failures` | `int` | `0` (disabled) | Circuit breaker threshold. Skips remaining entities after N consecutive failures. |
| `resume_from_run` | `str` | `None` (disabled) | Pipeline run ID to resume from. Skips already-succeeded entities. |

---

## What's Next?

- **[Observability](observability.md)** — Run logs, SLO validation, and alerting
- **[Reprocessing](reprocessing.md)** — Backfills, partition overwrites, and idempotent replays
- **[Pipelines & Parallelism](pipelines.md)** — Multi-entity orchestration and dependency waves
