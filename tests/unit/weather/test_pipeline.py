from types import SimpleNamespace

import pytest

from airflow_pipelines.weather import pipeline as weather


def payload(days=("2026-12-08",), t_max=(20.0,), t_min=(10.0,), rain=(2.5,), wind=(12.0,)):
    return {
        "daily": {
            "time": list(days),
            "temperature_2m_max": list(t_max),
            "temperature_2m_min": list(t_min),
            "precipitation_sum": list(rain),
            "wind_speed_10m_max": list(wind),
        }
    }


def test_build_query():
    query = weather.build_query(weather.CITIES[0], "2026-12-08")
    assert query["start_date"] == query["end_date"] == "2026-12-08"
    assert query["latitude"] == weather.CITIES[0].latitude
    assert query["daily"].split(",") == list(weather.DAILY_VARIABLES)


def test_parse_daily_derives_columns():
    (row,) = weather.parse_daily("Bogota", payload())
    assert row == {
        "city": "Bogota",
        "day": "2026-12-08",
        "temp_max_c": 20.0,
        "temp_min_c": 10.0,
        "temp_range_c": 10.0,
        "precipitation_mm": 2.5,
        "wind_max_kmh": 12.0,
        "is_rainy": True,
    }


def test_parse_daily_handles_missing_values():
    (row,) = weather.parse_daily("X", payload(t_max=(None,), rain=(None,)))
    assert row["temp_range_c"] is None
    assert row["is_rainy"] is False


def test_parse_daily_dry_day():
    (row,) = weather.parse_daily("X", payload(rain=(0.2,)))
    assert row["is_rainy"] is False


@pytest.mark.parametrize("bad", [{}, {"daily": {}}, {"daily": {"temperature_2m_max": []}}])
def test_parse_daily_rejects_unexpected_payload(bad):
    with pytest.raises(ValueError, match=r"missing 'daily\.time'"):
        weather.parse_daily("X", bad)


def test_parse_daily_rejects_missing_variables():
    data = payload()
    del data["daily"]["wind_speed_10m_max"]
    with pytest.raises(ValueError, match="misses variables"):
        weather.parse_daily("X", data)


def test_transform_flattens_all_cities():
    rows = weather.transform(
        [{"city": "A", "payload": payload()}, {"city": "B", "payload": payload()}]
    )
    assert [r["city"] for r in rows] == ["A", "B"]


def test_fetch_daily_weather_calls_api_per_city(mocker):
    hook = mocker.patch("airflow.providers.http.hooks.http.HttpHook")
    hook.return_value.run.return_value = SimpleNamespace(json=lambda: payload())
    result = weather.fetch_daily_weather("2026-12-08", "open_meteo", cities=weather.CITIES[:2])
    hook.assert_called_once_with(method="GET", http_conn_id="open_meteo")
    assert [r["city"] for r in result] == ["Bogota", "Medellin"]
    endpoint = hook.return_value.run.call_args.kwargs["endpoint"]
    assert endpoint == "v1/forecast"


def test_load_upserts_rows(mocker):
    hook = mocker.patch("airflow.providers.postgres.hooks.postgres.PostgresHook")
    rows = weather.parse_daily("Bogota", payload())
    assert weather.load(rows, "warehouse") == 1
    kwargs = hook.return_value.insert_rows.call_args.kwargs
    assert kwargs["replace"] is True
    assert kwargs["replace_index"] == ["city", "day"]
    assert kwargs["rows"][0][0] == "Bogota"


def test_load_nothing():
    assert weather.load([], "warehouse") == 0
