import pytest
from airflow.sdk.exceptions import AirflowFailException

import complex_recipes_rag as module
from tests.dags.conftest import asset_event
from tests.support.fakes import FakeCollection, FakeCollections, fake_client_ctx


@pytest.fixture
def ingestion():
    return module.complex_recipes_ingestion()


@pytest.fixture
def client(monkeypatch):
    from types import SimpleNamespace

    fake = SimpleNamespace(collections=FakeCollections(FakeCollection(), exists=False))
    monkeypatch.setattr(module, "weaviate_client", fake_client_ctx(fake))
    return fake


def call(dag, task_id, *args, **kwargs):
    return dag.get_task(task_id).python_callable(*args, **kwargs)


def test_upload_announces_partition(monkeypatch, outlet_events):
    monkeypatch.setattr(module.recipes, "upload_recipes", lambda day, conn, bucket: ["a", "b"])
    dag = module.complex_recipes_upload()
    assert call(dag, "upload", "2026-12-08", outlet_events=outlet_events) == ["a", "b"]
    assert outlet_events[module.RAW_RECIPES].extra == {"ds": "2026-12-08", "files": 2}


def test_structure(ingestion):
    assert ingestion.get_task("compare").upstream_task_ids == {
        "resolve_partition",
        "preprocess",
        "ensure_collection",
    }
    assert ingestion.get_task("validate").trigger_rule == "none_failed"
    assert ingestion.get_task("embed_and_upsert").max_active_tis_per_dagrun == 4


def test_resolve_partition_precedence(ingestion):
    resolve = ingestion.get_task("resolve_partition").python_callable
    events = {
        module.RAW_RECIPES: [
            asset_event(ds="2026-12-01"),
            asset_event(ds="2026-12-05"),
            asset_event(),
        ]
    }
    assert resolve(params={"ds": "2026-01-01"}, triggering_asset_events=events) == "2026-01-01"
    assert resolve(params={"ds": None}, triggering_asset_events=events) == "2026-12-05"
    assert resolve(params={}, triggering_asset_events={}, ds="2026-12-09") == "2026-12-09"
    with pytest.raises(AirflowFailException):
        resolve()


def test_tasks_use_vector_store(ingestion, client, monkeypatch):
    seen = {}
    r = module.recipes
    monkeypatch.setattr(r, "preprocess", lambda day, conn, bucket: {"day": day, "bucket": bucket})
    monkeypatch.setattr(
        r, "compare", lambda day, conn, bucket, store: seen.setdefault("compare", store.name)
    )
    monkeypatch.setattr(
        r,
        "embed_and_upsert",
        lambda name, day, conn, bucket, store, embedder: (name, type(embedder).__name__),
    )
    monkeypatch.setattr(
        r, "validate_ingestion", lambda day, conn, bucket, store, embedder: {"ok": day}
    )

    assert call(ingestion, "preprocess", "d") == {"day": "d", "bucket": "recipes"}
    assert call(ingestion, "ensure_collection") is True
    assert client.collections.created[0]["name"] == "Recipes"
    assert call(ingestion, "compare", "d") == "Recipes"
    assert call(ingestion, "delete_outdated", {"update": []}) == 0
    assert call(ingestion, "recipes_to_index", {"create": ["a"], "update": ["b"]}) == ["a", "b"]
    assert call(ingestion, "embed_and_upsert", "soup", "d") == ("soup", "HashingEmbedder")
    assert call(ingestion, "validate", "d") == {"ok": "d"}
