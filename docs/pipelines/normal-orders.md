# Normal — partner orders

A partner drops CSV files with yesterday's orders into the landing bucket and writes a `_SUCCESS`
marker when done. We validate every row, enrich with FX rates, load a daily partition into the
warehouse, check it, and publish an asset that triggers the sales report.

## `normal_orders_daily`

![Graph](../assets/screenshots/airflow-normal_orders_daily-graph.png)

| Step | Task | Technique |
|------|------|-----------|
| Wait | `wait_for_partner_drop` | `S3KeySensor` on `orders/{ds}/_SUCCESS`, `mode="reschedule"` (frees the worker slot) |
| Discover | `list_files` | returns the S3 keys (small XCom) |
| Validate | `validate` ×N | **dynamic task mapping** `validate.partial(day=...).expand(key=files)`, `max_active_tis_per_dagrun=4`; valid rows → `lake/staging`, invalid rows with reasons → `lake/quarantine` |
| Gate | `quality_summary` → `quality_gate` | `@task.branch`: if the rejected ratio > `max_invalid_ratio` (5%) go to `quarantine_batch`, which fails with `AirflowFailException` (retrying cannot fix data) |
| Enrich | `fetch_fx_rates` → `enrich` | Frankfurter FX API for the partition day, `Decimal` conversion to USD (`ROUND_HALF_UP`) |
| Load | `warehouse.create_tables` → `warehouse.load_partition` | delete partition + `executemany` upsert **in one transaction** |
| Check | `quality_checks.column_checks` / `table_checks` | `SQLColumnCheckOperator` (nulls, min) and `SQLTableCheckOperator` with `partition_clause` |
| Publish | `publish` | outlet `fact_orders` with `extra={"order_date": day}` |

Validation rules (pure, in `orders/validation.py`): required columns, timestamp inside the
partition, positive amount, allowed status and currency, duplicate `order_id` detection.

## `normal_sales_report`

Scheduled on the `fact_orders` asset. `resolve_dates` reads the partitions from
`triggering_asset_events` (or `params.order_date` on a manual run), then a **mapped**
`SQLExecuteQueryOperator` rebuilds `daily_sales_kpis` for each date (DELETE + INSERT … SELECT,
two statements because psycopg3 runs one statement per parameterised query).

![Sales report graph](../assets/screenshots/airflow-normal_sales_report-graph.png)

## Simulating the partner

```bash
task stack:seed        # airflow-pipelines seed-orders --ds <yesterday>
```

`generate_orders_csv` is deterministic per seed and injects ~2% invalid rows so the quarantine
path is always exercised.

![Assets](../assets/screenshots/airflow-assets.png)
