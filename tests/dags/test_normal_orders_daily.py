import pytest
from airflow.sdk.exceptions import AirflowFailException

import normal_orders_daily as module
from tests.dags.conftest import asset_event


@pytest.fixture
def dag():
    return module.normal_orders_daily()


@pytest.fixture
def report():
    return module.normal_sales_report()


def call(dag, task_id, *args, **kwargs):
    return dag.get_task(task_id).python_callable(*args, **kwargs)


def test_structure(dag):
    assert dag.get_task("list_files").upstream_task_ids == {"wait_for_partner_drop"}
    assert dag.get_task("quality_gate").downstream_task_ids == {
        "fetch_fx_rates",
        "quarantine_batch",
    }
    assert dag.get_task("publish").upstream_task_ids == {
        "quality_checks.column_checks",
        "quality_checks.table_checks",
    }
    sensor = dag.get_task("wait_for_partner_drop")
    assert sensor.bucket_key == "orders/{{ data_interval_start | ds }}/_SUCCESS"
    assert sensor.mode == "reschedule"
    checks = dag.get_task("quality_checks.column_checks")
    assert checks.partition_clause == "order_date = '{{ data_interval_start | ds }}'"


def test_library_delegation(dag, monkeypatch):
    o = module.orders
    monkeypatch.setattr(o, "list_order_files", lambda day, conn, bucket: [f"{day}/{conn}/{bucket}"])
    monkeypatch.setattr(o, "validate_file", lambda key, day, *a: {"key": key, "day": day})
    monkeypatch.setattr(
        o, "enrich_with_fx", lambda keys, rates, day, *a: {"keys": keys, "rates": rates}
    )
    monkeypatch.setattr(o, "load_partition", lambda key, day, *a: f"{key}@{day}")
    monkeypatch.setattr(
        module.fx, "fetch_fx_rates", lambda day, conn, symbols: {"USD": 1.0, "n": len(symbols)}
    )

    assert call(dag, "list_files", "d") == ["d/minio/landing"]
    assert call(dag, "validate", "k", "d") == {"key": "k", "day": "d"}
    assert call(dag, "fetch_fx_rates", "d")["n"] == 5
    assert call(dag, "enrich", {"valid_keys": ["a"]}, {"USD": 1.0}, "d") == {
        "keys": ["a"],
        "rates": {"USD": 1.0},
    }
    assert call(dag, "warehouse.load_partition", {"key": "c"}, "d") == "c@d"


def test_quality_summary_and_gate(dag):
    summary = call(dag, "quality_summary", iter([{"valid": 9, "invalid": 1, "valid_key": "k"}]))
    assert summary["invalid_ratio"] == 0.1
    assert call(dag, "quality_gate", {"healthy": True}) == "fetch_fx_rates"
    assert call(dag, "quality_gate", {"healthy": False}) == "quarantine_batch"


def test_quarantine_fails_the_run(dag):
    summary = {"invalid": 10, "total": 100, "invalid_ratio": 0.1, "max_invalid_ratio": 0.05}
    with pytest.raises(AirflowFailException, match="10/100 invalid rows"):
        call(dag, "quarantine_batch", summary)


def test_publish_announces_partition(dag, outlet_events):
    assert call(dag, "publish", "2026-12-08", outlet_events=outlet_events) == "2026-12-08"
    assert outlet_events[module.FACT_ORDERS].extra == {"order_date": "2026-12-08"}


def test_report_resolve_dates(report):
    resolve = report.get_task("resolve_dates").python_callable
    assert resolve(params={"order_date": "2026-01-01"}) == ["2026-01-01"]
    events = {
        module.FACT_ORDERS: [
            asset_event(order_date="b"),
            asset_event(order_date="a"),
            asset_event(),
        ]
    }
    events["other"] = [asset_event(order_date="a")]
    assert resolve(params={"order_date": None}, triggering_asset_events=events) == ["a", "b"]
    with pytest.raises(AirflowFailException):
        resolve(params=None, triggering_asset_events=None)


def test_report_maps_dates_to_sql_parameters(report):
    build_kpis = report.get_task("build_kpis")
    (to_params,) = build_kpis.expand_input.value["parameters"].callables
    assert to_params("2026-12-08") == {"ds": "2026-12-08"}
    assert report.get_task("create_tables").downstream_task_ids == {"build_kpis"}
