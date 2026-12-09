import json

import pytest

from airflow_pipelines.orders import pipeline as orders
from airflow_pipelines.weather import pipeline as weather

pytestmark = pytest.mark.integration
DS = "2026-12-08"


def _hook():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="warehouse")


def test_weather_load_is_idempotent(connections, warehouse_conn):
    connections(warehouse=warehouse_conn)
    _hook().run(weather.CREATE_TABLE_SQL)
    row = {
        "city": "Bogota",
        "day": DS,
        "temp_max_c": 20.0,
        "temp_min_c": 10.0,
        "temp_range_c": 10.0,
        "precipitation_mm": 1.5,
        "wind_max_kmh": 9.0,
        "is_rainy": True,
    }
    assert weather.load([row], "warehouse") == 1
    assert weather.load([{**row, "temp_max_c": 22.0}], "warehouse") == 1  # re-run upserts
    assert _hook().get_records("SELECT city, temp_max_c FROM weather_daily") == [("Bogota", 22)]


def test_orders_partition_load_and_kpis(connections, warehouse_conn, monkeypatch, fake_s3):
    connections(warehouse=warehouse_conn)
    hook = _hook()
    hook.run(orders.CREATE_TABLES_SQL)

    def record(i, status="paid", country="NL"):
        return {
            "order_id": f"o{i}",
            "customer_id": f"c{i % 2}",
            "order_ts": f"{DS}T0{i}:00:00+00:00",
            "order_date": DS,
            "status": status,
            "country": country,
            "currency": "EUR",
            "amount": "5.00",
            "amount_usd": "10.00",
            "fx_rate": 0.5,
        }

    batch = [record(1), record(2, status="cancelled"), record(3, country="US")]
    fake_s3.load_string(json.dumps(batch), key="curated.json", bucket_name="lake")
    assert orders.load_partition("curated.json", DS, "minio", "lake", "warehouse") == 3
    # Re-running with a smaller batch replaces the partition (no stale rows survive).
    fake_s3.load_string(json.dumps(batch[:2]), key="curated.json", bucket_name="lake", replace=True)
    assert orders.load_partition("curated.json", DS, "minio", "lake", "warehouse") == 2
    assert hook.get_first("SELECT COUNT(*) FROM fact_orders")[0] == 2

    hook.run(orders.DAILY_KPIS_SQL, parameters={"ds": DS})
    hook.run(orders.DAILY_KPIS_SQL, parameters={"ds": DS})  # idempotent
    kpis = hook.get_records(
        "SELECT country, orders, customers, gross_revenue_usd, net_revenue_usd, cancel_rate "
        "FROM daily_sales_kpis"
    )
    assert [(c, o, cu, float(g), float(n), float(r)) for c, o, cu, g, n, r in kpis] == [
        ("NL", 2, 2, 20.0, 10.0, 0.5)
    ]
