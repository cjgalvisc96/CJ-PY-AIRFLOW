from airflow_pipelines.common.config import get_settings


def test_defaults(monkeypatch):
    for var in (
        "PIPELINES_WAREHOUSE_CONN_ID",
        "PIPELINES_MAX_INVALID_RATIO",
        "PIPELINES_EMBEDDING_PROVIDER",
    ):
        monkeypatch.delenv(var, raising=False)
    settings = get_settings()
    assert settings.warehouse_conn_id == "warehouse"
    assert settings.s3_conn_id == "minio"
    assert settings.max_invalid_ratio == 0.05
    assert settings.embedding_provider == "hashing"
    assert settings.recipes_collection == "Recipes"


def test_env_overrides_are_read_at_call_time(monkeypatch):
    monkeypatch.setenv("PIPELINES_WAREHOUSE_CONN_ID", "dwh")
    monkeypatch.setenv("PIPELINES_MAX_INVALID_RATIO", "0.2")
    settings = get_settings()
    assert settings.warehouse_conn_id == "dwh"
    assert settings.max_invalid_ratio == 0.2
