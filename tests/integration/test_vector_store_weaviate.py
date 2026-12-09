import pytest

from airflow_pipelines.recipes.chunking import create_chunks
from airflow_pipelines.recipes.embeddings import HashingEmbedder
from airflow_pipelines.recipes.pipeline import load_sample_recipes, plan_changes
from airflow_pipelines.recipes.vectorstore import RecipeVectorStore, weaviate_client

pytestmark = pytest.mark.integration


def test_vector_store_roundtrip(connections, weaviate_conn):
    connections(weaviate_default=weaviate_conn)
    embedder = HashingEmbedder()
    chunks = [c for r in load_sample_recipes().values() for c in create_chunks(r)]
    names = sorted({c["recipe_name"] for c in chunks})

    with weaviate_client("weaviate_default") as client:
        store = RecipeVectorStore(client, "RecipesIT")
        assert store.ensure_collection() is True
        assert store.ensure_collection() is False

        assert plan_changes(chunks, store.chunk_ids_by_recipe(names))["create"] == names
        assert store.upsert(chunks, embedder.embed([c["chunk"] for c in chunks])) == len(chunks)
        assert store.count() == store.count(names) == len(chunks)
        assert plan_changes(chunks, store.chunk_ids_by_recipe(names))["unchanged"] == names

        probe = chunks[0]
        (top, *_) = store.search(embedder.embed([probe["chunk"]])[0], limit=3)
        assert top["recipe_name"] == probe["recipe_name"]
        assert top["uuid"] == probe["chunk_uuid"]

        assert store.delete_recipes([probe["recipe_name"]]) == 2
        assert store.count([probe["recipe_name"]]) == 0
