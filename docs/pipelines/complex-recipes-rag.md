# Complex — recipes RAG ingestion (book chapter 14)

Chapter 14 of *Data Pipelines with Apache Airflow* builds the ingestion side of a
retrieval-augmented generation (RAG) system: recipes land in object storage, are split into
chunks, embedded and upserted into **Weaviate**, keeping the index in sync with the source.
This implementation follows the same flow with production concerns added.

## `complex_recipes_upload`

Daily; uploads new recipe JSON files to `s3://recipes/raw/{ds}/` and publishes the
`s3://recipes/raw` asset with `extra={"ds": day, "files": n}`. In real life this is the app
or a partner; here it reads the 8 sample recipes packaged with the library.

## `complex_recipes_ingestion`

![Graph](../assets/screenshots/airflow-complex_recipes_ingestion-graph.png)

| Step | Task | What happens |
|------|------|--------------|
| Partition | `resolve_partition` | `params.ds` > latest asset event `ds` > run `ds`, else `AirflowFailException` |
| Preprocess | `preprocess` | `recipes.chunking.create_chunks`: one chunk for ingredients, one for instructions; deterministic `uuid5` ids from content (`stable_uuid`) |
| Collection | `ensure_collection` | creates `Recipes` with **self-provided vectors** (`Configure.Vectors.self_provided`) if missing |
| Change detection | `compare` | compares chunk ids per recipe in Weaviate vs. new chunks → `create`, `update`, `unchanged` |
| Delete | `delete_outdated` | removes old chunks of updated recipes |
| Fan-out | `recipes_to_index` → `embed_and_upsert` ×N | **mapped per recipe** (`max_active_tis_per_dagrun=4`, 4 retries) — embed + batch upsert, failed objects raise |
| Validate | `validate` | object count matches + top-1 retrieval smoke test, `trigger_rule="none_failed"`, outlet `weaviate://Recipes` |

Re-running is a no-op for unchanged recipes (same content → same UUIDs → `unchanged`), and an edited
recipe replaces exactly its own chunks.

## Embeddings

`PIPELINES_EMBEDDING_PROVIDER` selects the embedder:

| Provider | Use | Notes |
|----------|-----|-------|
| `hashing` (default) | local, CI, Whirl | deterministic 384-d feature hashing (tokens + bigrams), no network, no API key |
| `openai` | production | `POST /v1/embeddings` via the `openai_default` HTTP connection, batched, order-checked |

See [ADR 0004](../adr/0004-self-provided-vectors.md) for why vectors are computed in Airflow instead of a
Weaviate vectorizer module.

## Trace of one run

Airflow's own `dag_run` / `task_run` spans and our `recipes.*` business spans share one trace:

![Jaeger trace](../assets/screenshots/jaeger-trace.png)
