# Bronze Quality Gate

Apply quality rules at the Bronze layer to reject obviously bad data early.

## When to Use

- Reject malformed emails before they enter your lakehouse
- Filter out records with missing required fields
- Apply dataset-level sanity checks (e.g., "at least 1 record")

## Contract

```yaml
version: 1.0.0
info:
  title: Web Signups (Bronze)

dataset: bronze_web_signups

schema_policy:
  evolution: strict
  unknown_fields: drop

model:
  fields:
    - name: signup_id
      type: string
      required: true
    - name: email
      type: string
      required: true
    - name: event_date
      type: date
      required: true
    - name: source
      type: string
    - name: age
      type: int

quality:
  row_rules:
    - name: email_format
      sql: "email LIKE '%@%'"
      category: correctness
    - name: age_positive
      sql: "age IS NULL OR age >= 0"
      category: correctness

  dataset_rules:
    - name: total_signups
      sql: "SELECT COUNT(*) FROM bronze_web_signups"
      must_be_greater_than: 0
```

## The Trade-off

| Approach | Pros | Cons |
|----------|------|------|
| **No Bronze rules** | Capture everything | Bad data pollutes Bronze |
| **Bronze quality gate** | Clean Bronze layer | May lose salvageable data |

**Recommendation**: Use Bronze quality gates for obvious garbage (malformed emails, negative IDs). Save complex business rules for Silver.

## Run It

Save the contract above as `contract.yaml`, then run this script beside it. It makes its own sample data.

```python title="run.py"
import polars as pl
from lakelogic import DataProcessor

pl.DataFrame(
    {
        "signup_id": ["s1", "s2", "s3", "s4"],
        "email": ["ana@example.com", "not-an-email", "cy@example.com", "dee@example.com"],
        "event_date": ["2026-01-01", "2026-01-01", "2026-01-02", "2026-01-02"],
        "source": ["web", "web", "ad", "ad"],
        "age": [34, 28, -5, None],
    }
).write_csv("raw_signups.csv")

good, bad = DataProcessor("contract.yaml").run_source("raw_signups.csv")
print(f"Passed: {len(good)}, Rejected: {len(bad)}")
```
