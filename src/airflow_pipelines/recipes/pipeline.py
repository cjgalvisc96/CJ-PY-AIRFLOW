"""Steps of the recipe RAG ingestion (book chapter 14), as plain functions.

Book flow (DockerOperator + vectorvault CLI)  ->  this implementation (TaskFlow + library):

    upload               -> upload_recipes            raw/<ds>/<slug>.json
    preprocess           -> preprocess                processed/<ds>/chunks.json
    create collection    -> ensure_collection
    compare              -> compare                   processed/<ds>/compared.json (+ plan)
    delete outdated      -> delete_outdated
    save to weaviate     -> embed_and_upsert          (dynamically mapped per recipe)
    (new) validation     -> validate_ingestion        retrieval smoke test
"""

from __future__ import annotations

import json
import posixpath
from importlib import resources
from typing import Any

from airflow_pipelines.common.observability import record_rows, span, traced
from airflow_pipelines.recipes.chunking import create_chunks, slugify
from airflow_pipelines.recipes.embeddings import Embedder
from airflow_pipelines.recipes.vectorstore import RecipeVectorStore

PIPELINE = "recipes"


def _s3(conn_id: str):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=conn_id)


def raw_prefix(ds: str) -> str:
    return f"raw/{ds}/"


def chunks_key(ds: str) -> str:
    return f"processed/{ds}/chunks.json"


def compared_key(ds: str) -> str:
    return f"processed/{ds}/compared.json"


def load_sample_recipes() -> dict[str, dict[str, Any]]:
    folder = resources.files("airflow_pipelines.recipes") / "samples"
    return {
        entry.name.removesuffix(".json"): json.loads(entry.read_text(encoding="utf-8"))
        for entry in sorted(folder.iterdir(), key=lambda e: e.name)
        if entry.name.endswith(".json")
    }


@traced("recipes.upload")
def upload_recipes(
    ds: str, conn_id: str, bucket: str, recipes: dict[str, dict] | None = None
) -> list[str]:
    """Simulates the "Recipe Vault" upload UI: drop recipe documents in ``raw/<ds>/``."""
    hook = _s3(conn_id)
    recipes = recipes if recipes is not None else load_sample_recipes()
    keys = []
    for slug, recipe in recipes.items():
        key = f"{raw_prefix(ds)}{slugify(slug)}.json"
        hook.load_string(
            json.dumps(recipe, ensure_ascii=False), key=key, bucket_name=bucket, replace=True
        )
        keys.append(key)
    record_rows(PIPELINE, "uploaded", len(keys))
    return keys


@traced("recipes.preprocess")
def preprocess(ds: str, conn_id: str, bucket: str) -> dict[str, Any]:
    hook = _s3(conn_id)
    keys = sorted(
        k
        for k in (hook.list_keys(bucket_name=bucket, prefix=raw_prefix(ds)) or [])
        if k.endswith(".json")
    )
    if not keys:
        raise FileNotFoundError(f"No recipes found in s3://{bucket}/{raw_prefix(ds)}")
    chunks: list[dict[str, str]] = []
    rejected: list[str] = []
    for key in keys:
        try:
            recipe = json.loads(hook.read_key(key=key, bucket_name=bucket))
            chunks.extend(
                create_chunks(recipe, fallback_name=posixpath.basename(key).removesuffix(".json"))
            )
        except (ValueError, json.JSONDecodeError):
            rejected.append(key)
    if not chunks:
        raise ValueError(f"All {len(keys)} recipe files were rejected: {rejected}")
    hook.load_string(json.dumps(chunks), key=chunks_key(ds), bucket_name=bucket, replace=True)
    record_rows(PIPELINE, "chunked", len(chunks))
    record_rows(PIPELINE, "rejected", len(rejected))
    return {"recipes": len(keys) - len(rejected), "chunks": len(chunks), "rejected": rejected}


def plan_changes(
    chunks: list[dict[str, str]], existing: dict[str, set[str]]
) -> dict[str, list[str]]:
    """Classify recipes: brand new (create), changed content (update) or unchanged."""
    by_recipe: dict[str, set[str]] = {}
    for chunk in chunks:
        by_recipe.setdefault(chunk["recipe_name"], set()).add(chunk["chunk_uuid"])
    plan: dict[str, list[str]] = {"create": [], "update": [], "unchanged": []}
    for recipe, chunk_ids in sorted(by_recipe.items()):
        in_db = existing.get(recipe, set())
        if not in_db:
            plan["create"].append(recipe)
        elif in_db != chunk_ids:
            plan["update"].append(recipe)
        else:
            plan["unchanged"].append(recipe)
    return plan


@traced("recipes.compare")
def compare(ds: str, conn_id: str, bucket: str, store: RecipeVectorStore) -> dict[str, list[str]]:
    hook = _s3(conn_id)
    chunks = json.loads(hook.read_key(key=chunks_key(ds), bucket_name=bucket))
    recipe_names = sorted({c["recipe_name"] for c in chunks})
    plan = plan_changes(chunks, store.chunk_ids_by_recipe(recipe_names))
    to_write = set(plan["create"]) | set(plan["update"])
    hook.load_string(
        json.dumps([c for c in chunks if c["recipe_name"] in to_write]),
        key=compared_key(ds),
        bucket_name=bucket,
        replace=True,
    )
    return plan


def embed_and_upsert(
    recipe_name: str,
    ds: str,
    conn_id: str,
    bucket: str,
    store: RecipeVectorStore,
    embedder: Embedder,
) -> int:
    hook = _s3(conn_id)
    chunks = [
        c
        for c in json.loads(hook.read_key(key=compared_key(ds), bucket_name=bucket))
        if c["recipe_name"] == recipe_name
    ]
    if not chunks:
        return 0
    with span("recipes.embed", recipe=recipe_name, chunks=len(chunks)):
        vectors = embedder.embed([c["chunk"] for c in chunks])
    written = store.upsert(chunks, vectors)
    record_rows(PIPELINE, "indexed", written)
    return written


@traced("recipes.validate")
def validate_ingestion(
    ds: str, conn_id: str, bucket: str, store: RecipeVectorStore, embedder: Embedder
) -> dict:
    """Post-load checks: every chunk is in the index and retrieval returns the right recipe."""
    chunks = json.loads(_s3(conn_id).read_key(key=chunks_key(ds), bucket_name=bucket))
    recipe_names = sorted({c["recipe_name"] for c in chunks})
    indexed = store.count(recipe_names)
    if indexed < len(chunks):
        raise ValueError(f"Only {indexed}/{len(chunks)} chunks of this batch are indexed")

    probe = chunks[0]
    hits = store.search(embedder.embed([probe["chunk"]])[0], limit=3)
    if not hits or hits[0]["recipe_name"] != probe["recipe_name"]:
        raise ValueError(f"Retrieval smoke test failed for {probe['recipe_name']!r}: {hits}")
    return {"indexed": indexed, "probe": probe["recipe_name"], "top_hit": hits[0]["recipe_name"]}
