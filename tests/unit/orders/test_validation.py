import pytest

from airflow_pipelines.orders.validation import (
    REQUIRED_COLUMNS,
    parse_csv,
    summarize,
    validate_batch,
    validate_record,
)

DS = "2026-12-08"


def raw(**overrides):
    record = {
        "order_id": "o1",
        "customer_id": "c1",
        "order_ts": f"{DS}T10:00:00",
        "status": "Paid",
        "currency": "eur",
        "amount": "10.50",
        "country": "nl",
    }
    return {**record, **overrides}


def test_parse_csv():
    rows = parse_csv(",".join(REQUIRED_COLUMNS) + "\n1,2,3,4,5,6,7\n")
    assert rows == [dict(zip(REQUIRED_COLUMNS, "1234567", strict=True))]


def test_parse_csv_missing_columns():
    with pytest.raises(ValueError, match="missing required columns"):
        parse_csv("order_id,amount\n1,2\n")


def test_valid_record_is_normalised():
    clean, errors = validate_record(raw(), DS)
    assert errors == []
    assert clean == {
        "order_id": "o1",
        "customer_id": "c1",
        "order_ts": f"{DS}T10:00:00",
        "order_date": DS,
        "status": "paid",
        "currency": "EUR",
        "amount": "10.50",
        "country": "NL",
    }


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"order_id": " "}, "missing order_id"),
        ({"order_ts": "yesterday"}, "invalid order_ts"),
        ({"order_ts": "2026-12-07T23:59:59"}, "order_ts outside partition"),
        ({"amount": "0"}, "amount must be positive"),
        ({"amount": "abc"}, "invalid amount"),
        ({"status": "lost"}, "unknown status"),
        ({"currency": "XYZ"}, "unsupported currency"),
    ],
)
def test_invalid_records(overrides, error):
    clean, errors = validate_record(raw(**overrides), DS)
    assert clean is None
    assert any(error in e for e in errors)


def test_batch_rejects_duplicates():
    result = validate_batch([raw(), raw(), raw(order_id="o2", amount="-1")], DS)
    assert [r["order_id"] for r in result.valid] == ["o1"]
    assert next(i["errors"] for i in result.invalid) == ["duplicate order_id"]
    assert result.total == 3


def test_summarize_healthy_and_unhealthy():
    stats = [
        {"valid": 95, "invalid": 5, "valid_key": "a"},
        {"valid": 0, "invalid": 0, "valid_key": "b"},
    ]
    summary = summarize(stats, 0.05)
    assert summary["healthy"] is True
    assert summary["invalid_ratio"] == 0.05
    assert summary["valid_keys"] == ["a"]
    assert summarize(stats, 0.01)["healthy"] is False


def test_summarize_empty_drop_is_unhealthy():
    summary = summarize([], 0.05)
    assert summary["total"] == 0
    assert summary["invalid_ratio"] == 1.0
    assert summary["healthy"] is False
