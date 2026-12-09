"""Extract → transform → load daily weather for a handful of cities.

Real-life use case: an operations / logistics team wants yesterday's weather per city
in the warehouse to correlate it with deliveries and sales.

Source API: https://open-meteo.com (free, no key). The connection ``open_meteo``
points to ``https://api.open-meteo.com``; in Whirl it points to a MockServer.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from airflow_pipelines.common.observability import record_rows, traced

PIPELINE = "weather"
TABLE = "weather_daily"
DAILY_VARIABLES = (
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "wind_speed_10m_max",
)
RAINY_DAY_MM = 1.0

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    city            TEXT        NOT NULL,
    day             DATE        NOT NULL,
    temp_max_c      NUMERIC(5,2),
    temp_min_c      NUMERIC(5,2),
    temp_range_c    NUMERIC(5,2),
    precipitation_mm NUMERIC(6,2),
    wind_max_kmh    NUMERIC(6,2),
    is_rainy        BOOLEAN,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, day)
);
"""

TARGET_FIELDS = (
    "city",
    "day",
    "temp_max_c",
    "temp_min_c",
    "temp_range_c",
    "precipitation_mm",
    "wind_max_kmh",
    "is_rainy",
)


@dataclass(frozen=True)
class City:
    name: str
    latitude: float
    longitude: float


CITIES: tuple[City, ...] = (
    City("Bogota", 4.711, -74.0721),
    City("Medellin", 6.2442, -75.5812),
    City("Amsterdam", 52.3676, 4.9041),
    City("New York", 40.7128, -74.006),
)


def build_query(city: City, day: str) -> dict[str, Any]:
    return {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": "UTC",
        "start_date": day,
        "end_date": day,
    }


@traced("weather.fetch")
def fetch_daily_weather(
    day: str, http_conn_id: str, cities: tuple[City, ...] = CITIES
) -> list[dict]:
    """Call the API once per city. Returns raw payloads tagged with the city name."""
    from airflow.providers.http.hooks.http import HttpHook

    hook = HttpHook(method="GET", http_conn_id=http_conn_id)
    payloads = []
    for city in cities:
        response = hook.run(endpoint="v1/forecast", data=build_query(city, day))
        payloads.append({"city": city.name, "payload": response.json()})
    record_rows(PIPELINE, "extract", len(payloads))
    return payloads


def parse_daily(city: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten Open-Meteo's column-oriented ``daily`` block into one row per day."""
    daily = payload.get("daily")
    if not daily or "time" not in daily:
        raise ValueError(f"Unexpected Open-Meteo payload for {city}: missing 'daily.time'")
    missing = [v for v in DAILY_VARIABLES if v not in daily]
    if missing:
        raise ValueError(f"Open-Meteo payload for {city} misses variables {missing}")

    rows = []
    for i, day in enumerate(daily["time"]):
        t_max = daily["temperature_2m_max"][i]
        t_min = daily["temperature_2m_min"][i]
        precipitation = daily["precipitation_sum"][i]
        rows.append(
            {
                "city": city,
                "day": day,
                "temp_max_c": t_max,
                "temp_min_c": t_min,
                "temp_range_c": round(t_max - t_min, 2)
                if t_max is not None and t_min is not None
                else None,
                "precipitation_mm": precipitation,
                "wind_max_kmh": daily["wind_speed_10m_max"][i],
                "is_rainy": precipitation is not None and precipitation >= RAINY_DAY_MM,
            }
        )
    return rows


def transform(payloads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = [row for item in payloads for row in parse_daily(item["city"], item["payload"])]
    record_rows(PIPELINE, "transform", len(rows))
    return rows


@traced("weather.load")
def load(rows: list[dict[str, Any]], postgres_conn_id: str) -> int:
    """Idempotent upsert on (city, day): re-running a day never duplicates data."""
    if not rows:
        return 0
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    hook.insert_rows(
        table=TABLE,
        rows=[tuple(row[f] for f in TARGET_FIELDS) for row in rows],
        target_fields=list(TARGET_FIELDS),
        replace=True,
        replace_index=["city", "day"],
    )
    record_rows(PIPELINE, "load", len(rows))
    return len(rows)
