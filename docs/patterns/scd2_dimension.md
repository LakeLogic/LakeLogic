# SCD2 Dimension

Build Slowly Changing Dimension Type 2 tables to track historical changes.

## When to Use

- Track customer status changes over time
- Audit trail requirements
- Point-in-time reporting ("What was the status on Jan 1?")

## The Pattern

SCD2 adds tracking columns to your dimension:

| Column | Purpose |
|--------|---------|
| `effective_from` | When this version became active |
| `effective_to` | When this version was superseded (9999-12-31 = current) |
| `is_current` | Boolean flag for current version |

## Contract

```yaml
version: 1.0.0
info:
  title: Customer Dimension (Gold)

dataset: gold_dim_customers
primary_key: ["customer_id"]

model:
  fields:
    - name: customer_id
      type: int
      required: true
    - name: name
      type: string
    - name: status
      type: string
    - name: updated_at
      type: date

quality:
  row_rules:
    - name: valid_status
      sql: "status IN ('active','inactive')"
      category: consistency

materialization:
  strategy: scd2
  target_path: output/gold_dim_customers
  format: csv
  scd2:
    timestamp_field: updated_at
    start_date_field: effective_from
    end_date_field: effective_to
    current_flag_field: is_current
    track_columns: [name, status]
```

## Example Output

After processing two snapshots:

| customer_id | status | effective_from | effective_to | is_current |
|-------------|--------|----------------|--------------|------------|
| 1 | active | 1900-01-01 | 2026-06-01 | false |
| 1 | inactive | 2026-06-01 | 9999-12-31 | true |
| 2 | active | 1900-01-01 | 9999-12-31 | true |

The first version of each record starts at 1900-01-01, so older facts still find it. The current version ends at 9999-12-31, not at an empty value.

## Query Patterns

```sql
-- Current state
SELECT * FROM gold_dim_customers WHERE is_current = true

-- Point-in-time (as of 2026-03-01)
SELECT * FROM gold_dim_customers
WHERE effective_from <= '2026-03-01'
  AND effective_to > '2026-03-01'
```

## Run It

Save the contract above as `contract.yaml`, then run this script beside it. It makes its own sample data. Writing this table as CSV also needs pandas: `pip install pandas`.

```python title="run.py"
import polars as pl
from lakelogic import DataProcessor


def load(name, rows):
    pl.DataFrame(rows, schema=["customer_id", "name", "status", "updated_at"], orient="row").write_csv(name)
    processor = DataProcessor("contract.yaml", engine="polars")
    good, bad = processor.run_source(name)
    processor.materialize(good, bad)


load("snapshot1.csv", [(1, "Ana", "active", "2026-01-01"), (2, "Ben", "active", "2026-01-01")])
load("snapshot2.csv", [(1, "Ana", "inactive", "2026-06-01"), (2, "Ben", "active", "2026-01-01")])
```

## Engine Notes

- **Spark**: SCD2 runs natively using distributed DataFrame operations. For Delta Lake tables, uses `MERGE INTO` when available. No driver memory bottlenecks at scale.
- **Polars/DuckDB**: SCD2 materialization needs the pandas library installed. It is included in `lakelogic[duckdb]`.
