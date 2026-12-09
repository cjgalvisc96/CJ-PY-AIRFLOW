"""
### NORMAL — Daily e-commerce orders (partner drop → warehouse)

```
wait _SUCCESS ─► list files ─► validate[file] (mapped) ─► quality gate ─┬─► FX rates ─► enrich
                                                                        └─► quarantine (fail)
enrich ─► warehouse (create + load partition) ─► SQL quality checks ─► publish fact_orders asset
```

* **Sensor** (reschedule mode) waits for the partner's `_SUCCESS` marker in S3/MinIO.
* **Dynamic task mapping**: one validation task per landing file (parallel on Celery workers).
* **Branching quality gate**: more than `PIPELINES_MAX_INVALID_RATIO` bad rows stops the line.
* **Idempotent load**: the `order_date` partition is replaced atomically.
* **SQL data-quality checks** (`common.sql`) before publishing the `fact_orders` asset, which
  triggers `normal_sales_report`.
"""

from __future__ import annotations

import pendulum
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.operators.sql import (
    SQLColumnCheckOperator,
    SQLExecuteQueryOperator,
    SQLTableCheckOperator,
)
from airflow.sdk import Asset, Param, TaskGroup, dag, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable

from airflow_pipelines.common.config import get_settings
from airflow_pipelines.common.observability import default_args, on_dag_run_finished
from airflow_pipelines.orders import fx
from airflow_pipelines.orders import pipeline as orders
from airflow_pipelines.orders.validation import ALLOWED_CURRENCIES, summarize

settings = get_settings()
FACT_ORDERS = Asset("postgres://warehouse:5432/warehouse/public/fact_orders", group="warehouse")
DS = "{{ data_interval_start | ds }}"
PARTITION = "order_date = '{{ data_interval_start | ds }}'"
COMMON = {
    "default_args": default_args(owner="sales-analytics"),
    "catchup": False,
    "max_active_runs": 1,
}


@dag(
    dag_id="normal_orders_daily",
    description="Validate, FX-enrich and load the daily partner order drop",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    on_success_callback=on_dag_run_finished,
    on_failure_callback=on_dag_run_finished,
    tags=["normal", "s3", "postgres", "data-quality"],
    doc_md=__doc__,
    **COMMON,
)
def normal_orders_daily():
    wait_for_drop = S3KeySensor(
        task_id="wait_for_partner_drop",
        aws_conn_id=settings.s3_conn_id,
        bucket_name=settings.landing_bucket,
        bucket_key=orders.SUCCESS_MARKER.format(ds=DS),
        mode="reschedule",
        poke_interval=60,
        timeout=6 * 60 * 60,
    )

    @task
    def list_files(day: str) -> list[str]:
        return orders.list_order_files(day, settings.s3_conn_id, settings.landing_bucket)

    @task(max_active_tis_per_dagrun=4)
    def validate(key: str, day: str) -> dict:
        return orders.validate_file(
            key, day, settings.s3_conn_id, settings.landing_bucket, settings.lake_bucket
        )

    @task
    def quality_summary(stats: list[dict]) -> dict:
        return summarize(list(stats), settings.max_invalid_ratio)

    @task.branch
    def quality_gate(summary: dict) -> str:
        return "fetch_fx_rates" if summary["healthy"] else "quarantine_batch"

    @task
    def quarantine_batch(summary: dict) -> None:
        raise AirflowFailException(
            f"Partner drop rejected: {summary['invalid']}/{summary['total']} invalid rows "
            f"({summary['invalid_ratio']:.1%} > {summary['max_invalid_ratio']:.1%}). "
            "Rejected records are in the lake quarantine prefix."
        )

    @task
    def fetch_fx_rates(day: str) -> dict[str, float]:
        return fx.fetch_fx_rates(day, settings.fx_api_conn_id, ALLOWED_CURRENCIES)

    @task
    def enrich(summary: dict, rates: dict[str, float], day: str) -> dict:
        return orders.enrich_with_fx(
            summary["valid_keys"], rates, day, settings.s3_conn_id, settings.lake_bucket
        )

    @task(outlets=[FACT_ORDERS])
    def publish(day: str, *, outlet_events=None) -> str:
        outlet_events[FACT_ORDERS].extra = {"order_date": day}
        return day

    files = list_files(DS)
    wait_for_drop >> files
    summary = quality_summary(validate.partial(day=DS).expand(key=files))
    gate = quality_gate(summary)
    rates = fetch_fx_rates(DS)
    gate >> [rates, quarantine_batch(summary)]
    curated = enrich(summary, rates, DS)

    with TaskGroup("warehouse") as warehouse:
        create_tables = SQLExecuteQueryOperator(
            task_id="create_tables",
            conn_id=settings.warehouse_conn_id,
            sql=orders.CREATE_TABLES_SQL,
        )

        @task
        def load_partition(curated_batch: dict, day: str) -> int:
            return orders.load_partition(
                curated_batch["key"],
                day,
                settings.s3_conn_id,
                settings.lake_bucket,
                settings.warehouse_conn_id,
            )

        create_tables >> load_partition(curated, DS)

    with TaskGroup("quality_checks") as checks:
        SQLColumnCheckOperator(
            task_id="column_checks",
            conn_id=settings.warehouse_conn_id,
            table="fact_orders",
            partition_clause=PARTITION,
            column_mapping={
                "order_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}},
                "amount_usd": {"min": {"greater_than": 0}},
            },
        )
        SQLTableCheckOperator(
            task_id="table_checks",
            conn_id=settings.warehouse_conn_id,
            table="fact_orders",
            partition_clause=PARTITION,
            checks={
                "has_rows": {"check_statement": "COUNT(*) > 0"},
                "known_statuses": {
                    "check_statement": "COUNT(*) FILTER (WHERE status NOT IN "
                    "('placed','paid','shipped','delivered','cancelled','returned')) = 0"
                },
            },
        )

    warehouse >> checks >> publish(DS)


@dag(
    dag_id="normal_sales_report",
    description="Daily sales KPIs, triggered whenever fact_orders is refreshed",
    schedule=[FACT_ORDERS],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    params={
        "order_date": Param(
            None, type=["null", "string"], format="date", description="Manual rebuild"
        )
    },
    tags=["normal", "postgres", "reporting"],
    doc_md="Rebuilds `daily_sales_kpis` per `order_date` announced by the `fact_orders` asset.",
    **COMMON,
)
def normal_sales_report():
    @task
    def resolve_dates(*, params=None, triggering_asset_events=None) -> list[str]:
        if params and params.get("order_date"):
            return [params["order_date"]]
        dates = {
            event.extra["order_date"]
            for events in (triggering_asset_events or {}).values()
            for event in events
            if (event.extra or {}).get("order_date")
        }
        if not dates:
            raise AirflowFailException("No order_date in asset events or params")
        return sorted(dates)

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables", conn_id=settings.warehouse_conn_id, sql=orders.CREATE_TABLES_SQL
    )
    build_kpis = SQLExecuteQueryOperator.partial(
        task_id="build_kpis", conn_id=settings.warehouse_conn_id, sql=orders.DAILY_KPIS_SQL
    ).expand(parameters=resolve_dates().map(lambda d: {"ds": d}))
    create_tables >> build_kpis


normal_orders_daily()
normal_sales_report()
