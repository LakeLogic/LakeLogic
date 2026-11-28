# Superseded rows: keep what `deduplicate` removes

Status: proposed (2026-11-28). Core change, with one new optional OLC field.

## The problem

`deduplicate` keeps the row its `sort_by` ranks first and drops the rest. The run log records
how many (`counts_deduplicated`), never which. When a dedup key or `sort_by` is wrong (ranking
on the wrong timestamp, a key that is too coarse), the discarded rows are gone and nobody can
see what was lost or prove what was kept.

Quarantine is not the answer. Quarantine means *a row failed a rule and needs a person*. A
superseded row failed nothing: a newer or better-ranked version of it won. Sending it there
would inflate the quarantine ratio, fire quarantine alerts and send people to review rows that
are fine. Superseded rows are their own kind of output.

## What it is worth

1. **A wrong dedup is recoverable.** The discarded rows can be inspected and replayed.
2. **The kept row is provable.** For any key, you can show every version that arrived and why
   one won.
3. **The count is checkable.** `counts_deduplicated` becomes a figure you can reconcile against
   a table, not one you take on trust.

## The contract (OLC)

One optional field on `deduplicate`:

```yaml
transformations:
  - deduplicate:
      on: [trip_id]
      sort_by: [updated_at]
      order: desc
      superseded: keep        # drop (default) | keep
```

- `drop` (default) is today's behaviour. Nothing changes for existing contracts.
- `keep` writes the removed rows to the table's **superseded table**.

Where it goes follows the quarantine table's convention: same schema or root, same format, and
named the same way, `superseded_{table}` (beside `quarantine_{table}`), so superseded tables sort
together, apart from the data tables. A system overrides it with `superseded_table_name`, as it
does `quarantine_table_name`; a contract with `metadata.superseded_table`.

No `lakelogic_` prefix: that marks tables LakeLogic fills entirely itself (run log, SLO checks,
evidence). Superseded rows are the client's own data, like quarantine rows.

## Processing: the quarantine writer, with a different name

Superseded rows go through the quarantine write path (`core/quarantine.py`), with the table
name swapped. There is no second writer per engine, so every backend quarantine supports
(Spark, DuckDB, SQLite, Snowflake, BigQuery, Iceberg, a database, dlt) supports this, and a
fix to one fixes both.

| Quarantine setting | Superseded rows |
|---|---|
| `target` / `location` / `quarantine_root` / `quarantine_path` | **Inherited**: same root, sibling table |
| `format`, `write_mode`, `quarantine_table_format`, `quarantine_table_mode` | **Inherited** |
| `quarantine_table_backend`, `quarantine_dlt_config` | **Inherited** |
| `quarantine_table_name: quarantine_{table}` | **Replaced** by `superseded_table_name: superseded_{table}` |
| masking of sensitive fields, erasure, retention | **Inherited** (`superseded_retention_days` may shorten retention) |
| `enabled` | Not inherited: `superseded: keep` turns it on, even when quarantine is off |
| `notifications`, `notifications_enabled`, `strict_notifications` | **Not inherited**: superseded rows alert nobody |
| `fail_on_quarantine`, quarantine ratio thresholds | **Not inherited**: superseded rows never fail a run |
| `include_error_reason` | Not inherited: the superseded columns below say why instead |

The split is deliberate: storage is shared so the two tables are managed alike; the alerting
and failure settings are what make quarantine mean "needs a person", so none of them apply.

## What is written

Every source column of the removed row, as it arrived (before the dedup), plus:

| Column | Meaning |
|---|---|
| `_lakelogic_run_id` | The run that removed it. Joins to the run log. |
| `_lakelogic_superseded_rank` | Its position under `sort_by` / `order` (2 = first loser). |
| `_lakelogic_superseded_by` | The kept row's `sort_by` values, so "why it lost" is on the row. |
| `_lakelogic_superseded_at` | When the run removed it. |

Blank-key rows are never here: they are not duplicates (`blank_keys` already routes them to
quarantine or keeps them).

## Rules that keep it honest

- **Not quarantine.** Superseded rows are not counted in `counts_quarantined` or the quarantine
  ratio, and fire no quarantine alerts or notifications.
- **The count reconciles.** With `keep`, rows written for a run equal `counts_deduplicated` for
  that run; `source = good + quarantined + superseded` still holds. A mismatch fails the run's
  accounting check, like any other lost row.
- **Unmeasured stays unmeasured.** Where the engine cannot observe the count, the run log still
  says "not measured", never 0, and the table is the authority.
- **Same protection as quarantine.** Sensitive fields are masked exactly as they are in the
  quarantine output. Erasure and retention cover the superseded table as they cover quarantine.
- **Retention.** `metadata.superseded_retention_days` (default 30). These rows are evidence for a
  while, not a second history table; SCD2 is the tool for history.

## Engines

Each engine already ranks rows with `ROW_NUMBER()` (DuckDB, Snowflake, BigQuery, generic SQL)
or the frame equivalent (Polars, Spark). With `keep`, rows with rank > 1 are written to the
superseded target instead of being filtered out. With `drop`, the plan is unchanged and costs
nothing extra.

Streaming: the stream sink's `_latest_per_key` already counts superseded events per batch; with
`keep` it writes them in the same batch as the good rows.

## Acceptance criteria

1. A contract with no `superseded` key runs exactly as today: same output, same run log, no new
   table.
2. With `superseded: keep`, a source with 3 versions of one key writes 1 good row and 2
   superseded rows ranked 2 and 3, each carrying the winner's `sort_by` values and the run id.
3. Rows written to the superseded table for a run equal that run's `counts_deduplicated`, on
   every engine (DuckDB, Polars, Spark, Snowflake, BigQuery).
4. Superseded rows never appear in the quarantine table, `counts_quarantined` or the quarantine
   ratio.
5. Blank-key rows are never written to the superseded table.
6. A field masked in quarantine output is masked identically in the superseded table.
7. Erasure for a subject removes their rows from the superseded table; rows older than the
   retention period are removed by the retention run.
8. A streaming contract with `keep` writes superseded events per batch, and
   `source = good + quarantined + superseded` holds per batch.
9. The default table is `superseded_{table}` beside `quarantine_{table}`; `superseded_table_name`
   (system) and `metadata.superseded_table` (contract) override it.
10. Superseded rows are written by the quarantine writer on every backend it supports, with the
    quarantine block's root, format, write mode and backend; changing those changes both tables.
11. A run with `fail_on_quarantine: true` and quarantine notifications configured neither fails
    nor notifies because of superseded rows.

## Status (2026-11-28)

Built for Polars, DuckDB and Spark (tests/test_superseded_rows.py; Spark under
`RUN_SPARK_TESTS=1`). Snowflake, BigQuery and the generic SQL engine dedup inside their own SQL
and do not hand the removed rows back yet: on those, `superseded: keep` is **refused** with a
clear error rather than quietly dropping the rows. Criterion 3 holds for the three built engines
only.

## Out of scope

- Showing superseded rows in the LakeLogic app (a follow-up once Core writes them).
- Keeping rows removed by `filter`: a filter is a stated business exclusion, not a ranking.
- Replaying superseded rows automatically.
