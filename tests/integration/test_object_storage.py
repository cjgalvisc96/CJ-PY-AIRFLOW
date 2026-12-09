import pytest

from airflow_pipelines.orders import pipeline as orders
from airflow_pipelines.recipes import pipeline as recipes

pytestmark = pytest.mark.integration
DS = "2026-12-08"


def test_orders_landing_to_curated(connections, s3_conn):
    connections(minio=s3_conn)
    keys = orders.seed_landing(DS, "minio", "landing", files=2, rows_per_file=50)
    assert orders.list_order_files(DS, "minio", "landing") == keys
    stats = [orders.validate_file(k, DS, "minio", "landing", "lake") for k in keys]
    assert sum(s["valid"] + s["invalid"] for s in stats) == 100
    curated = orders.enrich_with_fx(
        [s["valid_key"] for s in stats],
        {"USD": 1.0, "EUR": 0.9, "GBP": 0.8, "MXN": 18.0, "BRL": 5.0},
        DS,
        "minio",
        "lake",
    )
    assert curated["rows"] == sum(s["valid"] for s in stats)


def test_recipes_upload_and_preprocess(connections, s3_conn):
    connections(minio=s3_conn)
    keys = recipes.upload_recipes(DS, "minio", "recipes")
    stats = recipes.preprocess(DS, "minio", "recipes")
    assert stats["recipes"] == len(keys)
    assert stats["chunks"] == 2 * len(keys)
    assert stats["rejected"] == []
