import csv
import io
import json

import pytest

from airflow_pipelines.orders import pipeline as orders
from airflow_pipelines.orders.validation import REQUIRED_COLUMNS

DS = "2026-12-08"
RATES = {"USD": 1.0, "EUR": 0.5, "GBP": 0.8, "MXN": 20.0, "BRL": 5.0}


def put_csv(fake_s3, key, rows):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=REQUIRED_COLUMNS)
    writer.writeheader()
    writer.writerows(rows)
    fake_s3.load_string(buf.getvalue(), key=key, bucket_name="landing")


def order(i, **kw):
    return {
        "order_id": f"o{i}",
        "customer_id": "c1",
        "order_ts": f"{DS}T01:00:00",
        "status": "paid",
        "currency": "EUR",
        "amount": "5.00",
        "country": "NL",
        **kw,
    }


def test_list_order_files_filters_csv(fake_s3):
    fake_s3.load_string("", key=f"orders/{DS}/_SUCCESS", bucket_name="landing")
    fake_s3.load_string("x", key=f"orders/{DS}/b.csv", bucket_name="landing")
    fake_s3.load_string("x", key=f"orders/{DS}/a.csv", bucket_name="landing")
    assert orders.list_order_files(DS, "minio", "landing") == [
        f"orders/{DS}/a.csv",
        f"orders/{DS}/b.csv",
    ]


def test_list_order_files_empty(fake_s3):
    with pytest.raises(FileNotFoundError):
        orders.list_order_files(DS, "minio", "landing")


def test_validate_file_splits_valid_and_quarantine(fake_s3):
    put_csv(fake_s3, f"orders/{DS}/orders_00.csv", [order(1), order(2, amount="-3")])
    stats = orders.validate_file(f"orders/{DS}/orders_00.csv", DS, "minio", "landing", "lake")
    assert stats == {
        "key": f"orders/{DS}/orders_00.csv",
        "valid": 1,
        "invalid": 1,
        "valid_key": f"staging/orders/{DS}/orders_00.json",
        "invalid_key": f"quarantine/orders/{DS}/orders_00.json",
    }
    assert fake_s3.json("lake", stats["valid_key"])[0]["order_id"] == "o1"
    assert fake_s3.json("lake", stats["invalid_key"])[0]["errors"] == ["amount must be positive"]


def test_validate_file_without_invalid_rows(fake_s3):
    put_csv(fake_s3, f"orders/{DS}/x.csv", [order(1)])
    stats = orders.validate_file(f"orders/{DS}/x.csv", DS, "minio", "landing", "lake")
    assert stats["invalid_key"] is None
    assert ("lake", f"quarantine/orders/{DS}/x.json") not in fake_s3.objects


def test_enrich_with_fx(fake_s3):
    staged = [{"order_id": "o1", "amount": "5.00", "currency": "EUR"}]
    fake_s3.load_string(json.dumps(staged), key="staging/a.json", bucket_name="lake")
    result = orders.enrich_with_fx(["staging/a.json"], RATES, DS, "minio", "lake")
    assert result == {"key": f"curated/orders/{DS}/orders.json", "rows": 1}
    (curated,) = fake_s3.json("lake", result["key"])
    assert curated["amount_usd"] == "10.00"
    assert curated["fx_rate"] == 0.5


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        self.conn.statements.append((sql, params))

    def executemany(self, sql, rows):
        if self.conn.fail:
            raise RuntimeError("db down")
        self.conn.statements.append((sql, list(rows)))


class FakeConnection:
    def __init__(self, fail=False):
        self.fail = fail
        self.statements = []
        self.events = []

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.events.append("commit")

    def rollback(self):
        self.events.append("rollback")

    def close(self):
        self.events.append("close")


@pytest.fixture
def curated(fake_s3):
    records = [
        {
            "order_id": "o1",
            "customer_id": "c1",
            "order_ts": f"{DS}T01:00:00",
            "order_date": DS,
            "status": "paid",
            "country": "NL",
            "currency": "EUR",
            "amount": "5.00",
            "amount_usd": "10.00",
            "fx_rate": 0.5,
        }
    ]
    fake_s3.load_string(json.dumps(records), key="curated.json", bucket_name="lake")
    return "curated.json"


def test_load_partition_replaces_partition_atomically(mocker, curated):
    conn = FakeConnection()
    mocker.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook"
    ).return_value.get_conn.return_value = conn
    assert orders.load_partition(curated, DS, "minio", "lake", "warehouse") == 1
    delete, insert = conn.statements
    assert delete == ("DELETE FROM fact_orders WHERE order_date = %s", (DS,))
    assert "ON CONFLICT (order_id) DO UPDATE" in insert[0]
    assert insert[1][0][0] == "o1"
    assert conn.events == ["commit", "close"]


def test_load_partition_rolls_back_on_error(mocker, curated):
    conn = FakeConnection(fail=True)
    mocker.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook"
    ).return_value.get_conn.return_value = conn
    with pytest.raises(RuntimeError):
        orders.load_partition(curated, DS, "minio", "lake", "warehouse")
    assert conn.events == ["rollback", "close"]


def test_load_partition_empty_day_only_deletes(mocker, fake_s3):
    fake_s3.load_string("[]", key="empty.json", bucket_name="lake")
    conn = FakeConnection()
    mocker.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook"
    ).return_value.get_conn.return_value = conn
    assert orders.load_partition("empty.json", DS, "minio", "lake", "warehouse") == 0
    assert len(conn.statements) == 1


def test_generate_orders_csv_is_deterministic_and_valid_shape():
    first = orders.generate_orders_csv(DS, n=50, seed="s")
    assert first == orders.generate_orders_csv(DS, n=50, seed="s")
    rows = list(csv.DictReader(io.StringIO(first)))
    assert len(rows) == 50
    assert all(r["order_ts"].startswith(DS) for r in rows)
    assert orders.generate_orders_csv(DS, n=5) == orders.generate_orders_csv(
        DS, n=5
    )  # seeded by ds


def test_generate_orders_csv_injects_invalid_rows():
    rows = list(
        csv.DictReader(io.StringIO(orders.generate_orders_csv(DS, n=20, invalid_ratio=1.0)))
    )
    assert {r["amount"] for r in rows} == {"-1"}


def test_seed_landing_uploads_files_and_marker(fake_s3):
    keys = orders.seed_landing(DS, "minio", "landing", files=2, rows_per_file=10)
    assert keys == [f"orders/{DS}/orders_00.csv", f"orders/{DS}/orders_01.csv"]
    assert fake_s3.read_key(f"orders/{DS}/_SUCCESS", "landing") == ""
    ids = [
        r["order_id"]
        for k in keys
        for r in csv.DictReader(io.StringIO(fake_s3.read_key(k, "landing")))
    ]
    assert len(ids) == len(set(ids)) == 20


def test_daily_kpis_sql_is_two_parameterised_statements():
    delete, insert = orders.DAILY_KPIS_SQL
    assert delete.startswith("DELETE") and "%(ds)s" in delete
    assert "INSERT INTO daily_sales_kpis" in insert and "%(ds)s" in insert


def test_s3_helper_builds_hook(mocker):
    hook = mocker.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook")
    assert orders._s3("minio") is hook.return_value
    hook.assert_called_once_with(aws_conn_id="minio")
