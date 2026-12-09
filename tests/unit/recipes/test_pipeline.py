import json

import pytest

from airflow_pipelines.recipes import pipeline as recipes
from airflow_pipelines.recipes.chunking import create_chunks
from tests.support.fakes import FakeEmbedder, FakeVectorStore

DS = "2026-12-08"
BUCKET = "recipes"


def test_load_sample_recipes():
    samples = recipes.load_sample_recipes()
    assert len(samples) >= 5
    assert all("name" in r and "ingredients" in r for r in samples.values())


def test_upload_recipes_default_samples(fake_s3):
    keys = recipes.upload_recipes(DS, "minio", BUCKET)
    assert len(keys) == len(recipes.load_sample_recipes())
    assert all(k.startswith(f"raw/{DS}/") for k in keys)


def test_upload_recipes_custom(fake_s3):
    keys = recipes.upload_recipes(DS, "minio", BUCKET, recipes={"Ñame Soup": {"name": "Ñame"}})
    assert keys == [f"raw/{DS}/ame-soup.json"]
    assert fake_s3.json(BUCKET, keys[0]) == {"name": "Ñame"}


def put(fake_s3, name, body):
    fake_s3.load_string(body, key=f"raw/{DS}/{name}", bucket_name=BUCKET)


def test_preprocess_chunks_and_rejects(fake_s3):
    put(
        fake_s3,
        "soup.json",
        json.dumps({"name": "Soup", "ingredients": ["water"], "instructions": ["boil"]}),
    )
    put(fake_s3, "broken.json", "{not json")
    put(fake_s3, "empty.json", json.dumps({"name": "Empty"}))
    put(fake_s3, "notes.txt", "ignored")
    stats = recipes.preprocess(DS, "minio", BUCKET)
    assert stats == {
        "recipes": 1,
        "chunks": 2,
        "rejected": [f"raw/{DS}/broken.json", f"raw/{DS}/empty.json"],
    }
    assert len(fake_s3.json(BUCKET, recipes.chunks_key(DS))) == 2


def test_preprocess_no_files(fake_s3):
    with pytest.raises(FileNotFoundError):
        recipes.preprocess(DS, "minio", BUCKET)


def test_preprocess_all_rejected(fake_s3):
    put(fake_s3, "broken.json", "nope")
    with pytest.raises(ValueError, match="All 1 recipe files were rejected"):
        recipes.preprocess(DS, "minio", BUCKET)


def _chunks(*names_and_texts):
    return [
        c
        for name, text in names_and_texts
        for c in create_chunks({"name": name, "ingredients": text})
    ]


def test_plan_changes():
    chunks = _chunks(("New", "a"), ("Changed", "b"), ("Same", "c"))
    existing = {
        "changed": {"stale-id"},
        "same": {c["chunk_uuid"] for c in chunks if c["recipe_name"] == "same"},
    }
    assert recipes.plan_changes(chunks, existing) == {
        "create": ["new"],
        "update": ["changed"],
        "unchanged": ["same"],
    }


def test_compare_writes_only_changed_chunks(fake_s3):
    chunks = _chunks(("New", "a"), ("Same", "c"))
    fake_s3.load_string(json.dumps(chunks), key=recipes.chunks_key(DS), bucket_name=BUCKET)
    store = FakeVectorStore(existing={"same": {chunks[1]["chunk_uuid"]}})
    plan = recipes.compare(DS, "minio", BUCKET, store)
    assert plan == {"create": ["new"], "update": [], "unchanged": ["same"]}
    assert [c["recipe_name"] for c in fake_s3.json(BUCKET, recipes.compared_key(DS))] == ["new"]


def test_embed_and_upsert(fake_s3):
    chunks = _chunks(("A", "x"), ("B", "y"))
    fake_s3.load_string(json.dumps(chunks), key=recipes.compared_key(DS), bucket_name=BUCKET)
    store, embedder = FakeVectorStore(), FakeEmbedder()
    assert recipes.embed_and_upsert("a", DS, "minio", BUCKET, store, embedder) == 1
    assert embedder.calls == [[chunks[0]["chunk"]]]
    assert list(store.objects) == [chunks[0]["chunk_uuid"]]
    assert recipes.embed_and_upsert("missing", DS, "minio", BUCKET, store, embedder) == 0


def _indexed(fake_s3):
    chunks = _chunks(("A", "x"), ("B", "yy"))
    fake_s3.load_string(json.dumps(chunks), key=recipes.chunks_key(DS), bucket_name=BUCKET)
    store, embedder = FakeVectorStore(), FakeEmbedder()
    store.upsert(chunks, embedder.embed([c["chunk"] for c in chunks]))
    return store, embedder


def test_validate_ingestion_success(fake_s3):
    store, embedder = _indexed(fake_s3)
    assert recipes.validate_ingestion(DS, "minio", BUCKET, store, embedder) == {
        "indexed": 2,
        "probe": "a",
        "top_hit": "a",
    }


def test_validate_ingestion_missing_chunks(fake_s3):
    store, embedder = _indexed(fake_s3)
    store.objects.popitem()
    with pytest.raises(ValueError, match="Only 1/2 chunks"):
        recipes.validate_ingestion(DS, "minio", BUCKET, store, embedder)


@pytest.mark.parametrize("hits", [[], [{"recipe_name": "b"}]])
def test_validate_ingestion_bad_retrieval(fake_s3, hits):
    store, embedder = _indexed(fake_s3)
    store.search_result = hits
    with pytest.raises(ValueError, match="Retrieval smoke test failed"):
        recipes.validate_ingestion(DS, "minio", BUCKET, store, embedder)


def test_s3_helper(mocker):
    hook = mocker.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook")
    assert recipes._s3("minio") is hook.return_value
