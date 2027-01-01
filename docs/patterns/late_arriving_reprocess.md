# Late Arriving Reprocess

Safely backfill partitions when late-arriving data comes in.

## When to Use

- Event data arrives out of order
- Need to reprocess a specific date partition
- Backfill without affecting other partitions

## The Pattern

```yaml
materialization:
  strategy: append
  partition_by: ["event_date"]
  reprocess_policy: overwrite_partition_safe
  target_path: output/silver_pos_sales_events
```

## How It Works

1. **First run**: Appends data, creates partitions by `event_date`
2. **Reprocess run**: Only overwrites partitions present in new data
3. **Other partitions**: Untouched (safe)

## Contract

```yaml
version: 1.0.0
info:
  title: POS Sales Events (Silver)

dataset: silver_pos_sales_events
primary_key: ["event_id"]

model:
  fields:
    - name: event_id
      type: int
      required: true
    - name: event_date
      type: date
      required: true
    - name: amount
      type: float
    - name: customer_id
      type: int

quality:
  row_rules:
    - name: positive_amount
      sql: "amount > 0"
      category: correctness

materialization:
  strategy: append
  partition_by: ["event_date"]
  reprocess_policy: overwrite_partition_safe
  target_path: output/silver_pos_sales_events
  format: csv
```

## Reprocess Policies

| Policy | Behavior |
|--------|----------|
| `overwrite_partition_safe` | Replace only partitions in current batch |
| `overwrite_all` | Replace entire table (dangerous) |
| `append` | Add without checking duplicates |
| `merge` | Upsert by primary key |

## Run It

Save the contract above as `contract.yaml`, then run this script beside it. It makes its own sample data. Writing this table as CSV also needs pandas: `pip install pandas`.

```python title="run.py"
import polars as pl
from lakelogic import DataProcessor


def load(name, rows):
    pl.DataFrame(rows, schema=["event_id", "event_date", "amount", "customer_id"], orient="row").write_csv(name)
    processor = DataProcessor("contract.yaml", engine="polars")
    good, bad = processor.run_source(name)
    processor.materialize(good, bad)


load("events_run1.csv", [(1, "2026-01-01", 10.0, 1), (2, "2026-01-02", 20.0, 2)])
# A late event arrives for 1 January, in a full copy of that day.
load("events_run2.csv", [(1, "2026-01-01", 10.0, 1), (3, "2026-01-01", 30.0, 3)])
```

## Partition Safety

The key is `overwrite_partition_safe`:
- **Safe**: Only affects partitions in the current batch
- **Idempotent**: Re-running the same data produces same result
- **No data loss**: Other partitions are preserved
