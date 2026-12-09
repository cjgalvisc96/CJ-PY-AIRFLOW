# 0004 — Embeddings computed in Airflow, self-provided vectors

**Status:** Accepted

## Context

Weaviate can vectorize on insert with modules (e.g. `text2vec-openai`), which hides the embedding
call inside the database. Tests and offline runs (CI, Whirl) must not call paid APIs.

## Decision

- The Recipes collection uses **self-provided** named vectors (`Configure.Vectors.self_provided`).
- Embeddings are computed in the `embed_and_upsert` task through the `Embedder` protocol:
  `HashingEmbedder` (deterministic feature hashing, default for local/CI/Whirl) or `OpenAIEmbedder`
  (HTTP connection `openai_default`), selected by `PIPELINES_EMBEDDING_PROVIDER`.

## Consequences

- Embedding calls are visible as spans, retried by Airflow, throttled with
  `max_active_tis_per_dagrun`, and swappable without touching Weaviate.
- The hashing embedder is not semantically strong; it is good enough for the retrieval smoke test
  (exact recipe found top-1) but production must use a real model.
- Changing the embedding model requires re-indexing (new vectors for unchanged chunks): drop the
  collection or version the collection name.
