# Dedup & Survivorship

Handle duplicate records by keeping the "winner" based on survivorship rules.

## When to Use

- Multiple records per customer ID (CDC streams, batch updates)
- Need to pick the most recent record
- Merge records from multiple sources

## The Pattern

```sql
-- Keep most recent record per customer_id
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY customer_id
    ORDER BY updated_at DESC
  ) AS rn
  FROM source
) AS t
WHERE rn = 1
```

## Contract

```yaml
version: 1.0.0
info:
  title: Customer Updates (Silver)

dataset: silver_crm_customer_updates

transformations:
  # Dedup in pre-phase (before quality rules)
  - sql: |
      SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (
          PARTITION BY customer_id
          ORDER BY updated_at DESC
        ) AS rn
        FROM source
      ) AS t
      WHERE rn = 1
    phase: pre

  # Derive columns in post-phase
  - sql: |
      SELECT *, status = 'active' AS is_active
      FROM source
    phase: post

quality:
  row_rules:
    - name: email_format
      sql: "email LIKE '%@%'"
      category: correctness
    - name: valid_status
      sql: "status IN ('active','inactive')"
      category: consistency
```

## Survivorship Strategies

| Strategy | ORDER BY | Use When |
|----------|----------|----------|
| Most recent | `updated_at DESC` | CDC streams |
| First seen | `created_at ASC` | Immutable records |
| Highest value | `score DESC` | Best match wins |
| Custom logic | Complex SQL | Business rules |

## Run It

Save the contract above as `contract.yaml`, then run this script beside it. It makes its own sample data.

```python title="run.py"
import polars as pl
from lakelogic import DataProcessor

pl.DataFrame(
    {
        "customer_id": [1, 1, 2],
        "email": ["old@example.com", "new@example.com", "ben@example.com"],
        "status": ["active", "active", "inactive"],
        "updated_at": ["2026-01-01", "2026-02-01", "2026-01-15"],
    }
).write_csv("customer_updates.csv")

good, bad = DataProcessor("contract.yaml", engine="duckdb").run_source("customer_updates.csv")
print(f"Unique customers: {len(good)}")
```
