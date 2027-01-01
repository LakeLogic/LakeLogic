# Patterns

Patterns are reusable recipes for common data engineering problems. Each pattern includes:

- A working contract
- A script that makes its own sample data and runs it
- When to use it, and when not to

Note: Some patterns use SQL window functions (e.g., `ROW_NUMBER`) and are best run with the DuckDB or Spark engine.

## Available Patterns

| Pattern | What it Solves |
| --- | --- |
| [Bronze Quality Gate](patterns/bronze_quality_gate.md) | Reject bad data at ingestion |
| [Dedup & Survivorship](patterns/dedup_survivorship.md) | Handle duplicate records |
| [SCD2 Dimension](patterns/scd2_dimension.md) | Track historical changes |
| [Late Arriving Reprocess](patterns/late_arriving_reprocess.md) | Safe partition backfill |
| [External Python Logic](patterns/external_python_logic.md) | Custom Python/notebook hooks |

## When to Use Each Pattern

| Problem | Pattern |
| --- | --- |
| Reject garbage at ingestion | Bronze Quality Gate |
| Multiple records per key | Dedup & Survivorship |
| Track historical changes | SCD2 Dimension |
| Backfill without data loss | Late Arriving Reprocess |
| Complex business logic | External Python Logic |

## See Also

- [Tutorials](https://github.com/LakeLogic/LakeLogic/blob/main/examples/colab/00_quickstart.ipynb) - Start with the basics first
- [Production Examples](https://github.com/lakelogic/LakeLogic/tree/main/examples) - Complete end-to-end pipeline
