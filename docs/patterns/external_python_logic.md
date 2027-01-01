# External Python Logic

Extend LakeLogic with custom Python functions or Jupyter notebooks.

## When to Use

- Complex business logic that can't be expressed in SQL
- ML model scoring
- API calls during transformation
- Reusable Python libraries

## Option 1: Python Function

### Contract

```yaml
external_logic:
  type: python
  engine: polars
  path: ./gold/build_sales_gold.py
  entrypoint: build_sales_gold
```

### Python File (gold/build_sales_gold.py)

```python
import polars as pl


def build_sales_gold(df: pl.DataFrame) -> pl.DataFrame:
    """Custom business logic for Gold layer."""
    amount = pl.col("amount").cast(pl.Float64)
    return df.with_columns(
        [
            (amount * 1.1).alias("amount_with_tax"),
            pl.col("sale_date").cast(pl.String).str.to_date().dt.month().alias("sale_month"),
        ]
    ).filter(amount > 100)
```

The function runs before the contract applies its types and rules, so columns from a CSV arrive as text. Cast the ones you calculate with. The contract then checks what the function returns.

## Option 2: Jupyter Notebook

### Contract

```yaml
external_logic:
  type: notebook
  engine: polars
  path: ./gold/build_sales_gold.ipynb
```

The notebook receives `df` as input and must output `df` as the result.

## Full Contract Example

```yaml
version: 1.0.0
info:
  title: Sales Gold (Python External Logic)

dataset: silver_pos_sales

model:
  fields:
    - name: sale_id
      type: int
      required: true
    - name: sale_date
      type: date
    - name: amount
      type: double
    - name: salesperson_id
      type: int

quality:
  row_rules:
    - name: positive_amount
      sql: "amount > 0"
      category: correctness

external_logic:
  type: python
  engine: polars
  path: ./gold/build_sales_gold.py
  entrypoint: build_sales_gold

materialization:
  strategy: overwrite
  target_path: output/gold_fact_sales
  format: csv
```

## Run It

Save the full contract as `contract.yaml` and the Python function as `gold/build_sales_gold.py`, then run this script beside them. It makes its own sample data.

```python title="run.py"
import polars as pl
from lakelogic import DataProcessor

pl.DataFrame(
    {
        "sale_id": [1, 2, 3],
        "sale_date": ["2026-01-05", "2026-02-10", "2026-02-11"],
        "amount": [250.0, 80.0, 120.0],
        "salesperson_id": [7, 8, 7],
    }
).write_csv("sales.csv")

processor = DataProcessor("contract.yaml", engine="polars")
good, bad = processor.run_source("sales.csv")
print(good)
```

## Best Practices

1. **Keep it simple**: If SQL can do it, use SQL
2. **Type hints**: Use Polars DataFrame type hints
3. **Idempotent**: Function should produce same output for same input
4. **No side effects**: Don't write files or make API calls that can't be retried
5. **Error handling**: Raise exceptions, don't return partial results
