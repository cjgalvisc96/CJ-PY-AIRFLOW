from types import SimpleNamespace

import pytest

from airflow_pipelines.orders import fx


def test_parse_rates_adds_base():
    assert fx.parse_rates({"rates": {"EUR": 0.9}}, ["EUR"]) == {"USD": 1.0, "EUR": 0.9}


def test_parse_rates_missing():
    with pytest.raises(ValueError, match="misses rates"):
        fx.parse_rates({}, ["EUR"])


@pytest.mark.parametrize(
    ("amount", "currency", "expected"),
    [("10", "USD", "10.00"), ("9", "EUR", "10.00"), ("1.005", "USD", "1.01")],
)
def test_to_usd(amount, currency, expected):
    assert fx.to_usd(amount, currency, {"USD": 1.0, "EUR": 0.9}) == expected


def test_to_usd_unknown_currency():
    with pytest.raises(KeyError):
        fx.to_usd("1", "JPY", {"USD": 1.0})


def test_fetch_fx_rates(mocker):
    hook = mocker.patch("airflow.providers.http.hooks.http.HttpHook")
    hook.return_value.run.return_value = SimpleNamespace(
        json=lambda: {"rates": {"EUR": 0.5, "GBP": 0.25}}
    )
    rates = fx.fetch_fx_rates("2026-12-08", "fx_api", frozenset({"USD", "EUR", "GBP"}))
    assert rates == {"USD": 1.0, "EUR": 0.5, "GBP": 0.25}
    call = hook.return_value.run.call_args.kwargs
    assert call["endpoint"] == "v1/2026-12-08"
    assert call["data"] == {"base": "USD", "symbols": "EUR,GBP"}
