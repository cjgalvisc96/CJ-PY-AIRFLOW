"""
### SIMPLE — Daily weather to the warehouse

`Open-Meteo API → transform → Postgres (weather_daily)`

* One run per day; processes the **previous** day (`data_interval_start`).
* Idempotent upsert on `(city, day)`, so re-runs and backfills are safe.
* Publishes the `warehouse.weather_daily` asset for downstream consumers.
"""

from __future__ import annotations

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Asset, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from airflow_pipelines.common.config import get_settings
from airflow_pipelines.common.observability import default_args, on_dag_run_finished
from airflow_pipelines.weather import pipeline as weather

settings = get_settings()
WEATHER_ASSET = Asset("postgres://warehouse:5432/warehouse/public/weather_daily", group="warehouse")


@dag(
    dag_id="simple_weather_daily",
    description="Daily weather per city from Open-Meteo into the warehouse",
    schedule=CronDataIntervalTimetable("0 1 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args(owner="data-platform"),
    on_success_callback=on_dag_run_finished,
    on_failure_callback=on_dag_run_finished,
    tags=["simple", "api", "postgres"],
    doc_md=__doc__,
)
def simple_weather_daily():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=settings.warehouse_conn_id,
        sql=weather.CREATE_TABLE_SQL,
    )

    @task
    def extract(day: str) -> list[dict]:
        return weather.fetch_daily_weather(day, http_conn_id=settings.weather_api_conn_id)

    @task
    def transform(payloads: list[dict]) -> list[dict]:
        return weather.transform(payloads)

    @task(outlets=[WEATHER_ASSET])
    def load(rows: list[dict]) -> int:
        return weather.load(rows, postgres_conn_id=settings.warehouse_conn_id)

    loaded = load(transform(extract("{{ data_interval_start | ds }}")))
    create_table >> loaded


simple_weather_daily()
