import simple_weather_daily as module


def test_structure():
    dag = module.simple_weather_daily()
    assert {t.task_id for t in dag.tasks} == {"create_table", "extract", "transform", "load"}
    assert dag.get_task("load").upstream_task_ids == {"create_table", "transform"}
    assert dag.get_task("load").outlets == [module.WEATHER_ASSET]
    assert dag.get_task("extract").op_args == ("{{ data_interval_start | ds }}",)


def test_callables_delegate_to_library(monkeypatch):
    calls = {}
    monkeypatch.setattr(
        module.weather,
        "fetch_daily_weather",
        lambda day, http_conn_id: calls.setdefault("f", (day, http_conn_id)) and ["p"],
    )
    monkeypatch.setattr(
        module.weather, "transform", lambda payloads: ["row"] if payloads == ["p"] else []
    )
    monkeypatch.setattr(module.weather, "load", lambda rows, postgres_conn_id: len(rows))
    dag = module.simple_weather_daily()
    assert dag.get_task("extract").python_callable("2026-12-08") == ["p"]
    assert calls["f"] == ("2026-12-08", "open_meteo")
    assert dag.get_task("transform").python_callable(["p"]) == ["row"]
    assert dag.get_task("load").python_callable(["row"]) == 1
