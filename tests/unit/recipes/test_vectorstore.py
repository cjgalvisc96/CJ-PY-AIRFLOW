import uuid
from types import SimpleNamespace

import pytest

from airflow_pipelines.recipes import vectorstore
from airflow_pipelines.recipes.vectorstore import RecipeVectorStore
from tests.support.fakes import FakeCollection, FakeCollections, fake_weaviate_object


def store_with(collection, exists=True):
    client = SimpleNamespace(collections=FakeCollections(collection, exists=exists))
    return RecipeVectorStore(client, "Recipes"), client


def chunk(name="soup", text="t"):
    return {
        "recipe_uuid": str(uuid.uuid4()),
        "chunk_uuid": str(uuid.uuid4()),
        "recipe_name": name,
        "title": name,
        "cuisine": "x",
        "chunk_type": "ingredients",
        "chunk": text,
        "extra": "ignored",
    }


def test_ensure_collection_existing():
    store, client = store_with(FakeCollection(), exists=True)
    assert store.ensure_collection() is False
    assert client.collections.created == []


def test_ensure_collection_creates_self_provided_vectors():
    store, client = store_with(FakeCollection(), exists=False)
    assert store.ensure_collection() is True
    (created,) = client.collections.created
    assert created["name"] == "Recipes"
    assert {p.name for p in created["properties"]} == set(
        vectorstore.TEXT_PROPERTIES + vectorstore.UUID_PROPERTIES
    )


def test_chunk_ids_by_recipe():
    a1, a2 = str(uuid.uuid4()), str(uuid.uuid4())
    collection = FakeCollection(
        objects=[
            fake_weaviate_object("a", a1),
            fake_weaviate_object("a", a2),
            fake_weaviate_object("z"),
        ]
    )
    store, _ = store_with(collection)
    found = store.chunk_ids_by_recipe(["a", "b"])
    assert found["a"] == {a1, a2}
    assert found["b"] == set()
    assert "z" in found
    assert collection.calls["fetch_objects"]["limit"] == vectorstore.MAX_FETCH


def test_chunk_ids_by_recipe_empty():
    store, _ = store_with(FakeCollection())
    assert store.chunk_ids_by_recipe([]) == {}


def test_delete_recipes():
    collection = FakeCollection(objects=[fake_weaviate_object("a")] * 2)
    store, _ = store_with(collection)
    assert store.delete_recipes([]) == 0
    assert store.delete_recipes(["a"]) == 2
    assert "delete_many" in collection.calls


def test_upsert_success():
    collection = FakeCollection()
    store, _ = store_with(collection)
    chunks = [chunk(), chunk()]
    assert store.upsert(chunks, [[0.1], [0.2]]) == 2
    first = collection.added[0]
    assert first["uuid"] == chunks[0]["chunk_uuid"]
    assert first["vector"] == {"default": [0.1]}
    assert "extra" not in first["properties"]


def test_upsert_length_mismatch():
    store, _ = store_with(FakeCollection())
    with pytest.raises(ValueError, match="same length"):
        store.upsert([chunk()], [])


def test_upsert_failed_objects():
    store, _ = store_with(FakeCollection(failed=[SimpleNamespace(message="bad vector")]))
    with pytest.raises(RuntimeError, match="bad vector"):
        store.upsert([chunk()], [[1.0]])


def test_count_with_and_without_filter():
    collection = FakeCollection(total=7)
    store, _ = store_with(collection)
    assert store.count(["a"]) == 7
    assert collection.calls["over_all"] is not None
    assert store.count() == 7
    assert collection.calls["over_all"] is None


def test_count_handles_none_total():
    store, _ = store_with(FakeCollection(total=None))
    assert store.count() == 0


def test_search():
    hit = fake_weaviate_object("soup", distance=0.1, chunk="text")
    collection = FakeCollection(search_objects=[hit])
    store, _ = store_with(collection)
    (result,) = store.search([0.0, 1.0], limit=1)
    assert result["recipe_name"] == "soup"
    assert result["distance"] == 0.1
    assert result["uuid"] == str(hit.uuid)
    assert collection.calls["near_vector"]["target_vector"] == "default"


def _conn(**kwargs):
    defaults = {"host": "weaviate", "port": 8080, "password": None, "extra_dejson": {}}
    return SimpleNamespace(**{**defaults, **kwargs})


def test_weaviate_client_from_connection(mocker):
    mocker.patch(
        "airflow.sdk.BaseHook.get_connection", return_value=_conn(extra_dejson={"grpc_port": 6000})
    )
    connect = mocker.patch("weaviate.connect_to_custom")
    with vectorstore.weaviate_client("weaviate_default") as client:
        assert client is connect.return_value
    kwargs = connect.call_args.kwargs
    assert (kwargs["http_host"], kwargs["http_port"], kwargs["grpc_port"]) == (
        "weaviate",
        8080,
        6000,
    )
    assert kwargs["grpc_host"] == "weaviate"
    assert kwargs["auth_credentials"] is None
    connect.return_value.close.assert_called_once()


def test_weaviate_client_with_api_key_and_defaults(mocker):
    mocker.patch(
        "airflow.sdk.BaseHook.get_connection", return_value=_conn(port=None, password="key")
    )
    connect = mocker.patch("weaviate.connect_to_custom")
    with pytest.raises(RuntimeError), vectorstore.weaviate_client("c"):
        raise RuntimeError("task failed")
    kwargs = connect.call_args.kwargs
    assert kwargs["http_port"] == 8080
    assert kwargs["grpc_port"] == 50051
    assert kwargs["auth_credentials"] is not None
    connect.return_value.close.assert_called_once()  # closed even on failure


def test_weaviate_client_requires_host(mocker):
    mocker.patch("airflow.sdk.BaseHook.get_connection", return_value=_conn(host=None))
    with pytest.raises(ValueError, match="has no host"), vectorstore.weaviate_client("c"):
        pass
