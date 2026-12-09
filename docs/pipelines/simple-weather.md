# Simple — `simple_weather_daily`

Daily weather facts for four cities (Bogotá, Medellín, Amsterdam, New York) from the public
[Open-Meteo](https://open-meteo.com) API into the warehouse. It is the "hello world" of a real
pipeline: one source, one transformation, one idempotent load.

![Graph](../assets/screenshots/airflow-simple_weather_daily-graph.png)

| Aspect | Choice |
|--------|--------|
| Schedule | `CronDataIntervalTimetable("0 1 * * *", "UTC")` — each run owns one day (`data_interval_start`) |
| Extract | `HttpHook` (`open_meteo` connection) per city, `start_date = end_date = partition` |
| Transform | `weather.pipeline.parse_daily` validates the payload, derives `temp_range` and `is_rainy` |
| Load | `insert_rows(..., replace=True, replace_index=["city", "day"])` → `ON CONFLICT DO UPDATE` |
| Output | Asset `postgres://warehouse:5432/warehouse/public/weather_daily` |
| Owner | `weather-team` |

```python
create_table >> load(transform(extract(day="{{ data_interval_start | ds }}")))
```

**Why it is safe to re-run**: the primary key `(city, day)` plus upsert means a backfill or a
manual clear rewrites the same rows. The task gets the partition as an argument, so no task logic
reads the wall clock.

![Grid](../assets/screenshots/airflow-simple_weather_daily-grid.png)
