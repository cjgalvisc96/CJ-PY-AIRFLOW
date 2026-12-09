"""
### COMPLEX — Recipe Vault RAG ingestion (book chapter 14)

Two DAGs connected by an **asset** (`s3://recipes/raw`):

1. `complex_recipes_upload` simulates the Recipe Vault upload UI: family recipes land in
   `raw/<ds>/` in MinIO/S3 and the asset event carries the partition date.
2. `complex_recipes_ingestion` keeps the Weaviate vector database in sync:

```
partition ─► preprocess (chunk) ─► ensure collection ─► compare ─► delete outdated
          ─► embed+upsert[recipe] (mapped) ─► validate (retrieval smoke test)
```

* Chunk ids are content hashes, so **only new or changed recipes** are re-embedded (saves API cost).
* `embed_and_upsert` is **dynamically mapped per recipe** and throttled with
  `max_active_tis_per_dagrun` to respect embedding API rate limits.
* Embeddings are computed in Airflow (`hashing` offline provider or any OpenAI-compatible API)
  and stored as self-provided vectors.
* A retrieval smoke test ("the R in RAG") gates the run.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, Param, dag, task
from airflow.sdk.exceptions import AirflowFailException

from airflow_pipelines.common.config import get_settings
from airflow_pipelines.common.observability import default_args, on_dag_run_finished
from airflow_pipelines.recipes import pipeline as recipes
from airflow_pipelines.recipes.embeddings import get_embedder
from airflow_pipelines.recipes.vectorstore import RecipeVectorStore, weaviate_client

settings = get_settings()
RAW_RECIPES = Asset(f"s3://{settings.recipes_bucket}/raw", group="recipes")
VECTOR_INDEX = Asset(
    f"weaviate://{settings.weaviate_conn_id}/{settings.recipes_collection}", group="recipes"
)
CALLBACKS = {"on_success_callback": on_dag_run_finished, "on_failure_callback": on_dag_run_finished}


def _embedder():
    return get_embedder(
        settings.embedding_provider, settings.embeddings_conn_id, settings.embedding_model
    )


@dag(
    dag_id="complex_recipes_upload",
    description="Simulated Recipe Vault upload: family recipes land in the raw zone",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args(owner="genai-platform"),
    tags=["complex", "genai", "rag", "s3"],
    doc_md=__doc__,
    **CALLBACKS,
)
def complex_recipes_upload():
    @task(outlets=[RAW_RECIPES])
    def upload(day: str, *, outlet_events=None) -> list[str]:
        keys = recipes.upload_recipes(day, settings.s3_conn_id, settings.recipes_bucket)
        outlet_events[RAW_RECIPES].extra = {"ds": day, "files": len(keys)}
        return keys

    upload("{{ ds }}")


@dag(
    dag_id="complex_recipes_ingestion",
    description="Chunk, embed and index recipes into Weaviate for retrieval-augmented generation",
    schedule=[RAW_RECIPES],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={**default_args(owner="genai-platform"), "execution_timeout": timedelta(hours=1)},
    params={
        "ds": Param(
            None, type=["null", "string"], format="date", description="Re-index a partition"
        )
    },
    tags=["complex", "genai", "rag", "weaviate"],
    doc_md=__doc__,
    **CALLBACKS,
)
def complex_recipes_ingestion():
    @task
    def resolve_partition(*, params=None, triggering_asset_events=None, ds=None) -> str:
        """Partition to index: explicit param > latest asset event > the run's own date."""
        if params and params.get("ds"):
            return params["ds"]
        partitions = sorted(
            event.extra["ds"]
            for events in (triggering_asset_events or {}).values()
            for event in events
            if (event.extra or {}).get("ds")
        )
        if partitions:
            return partitions[-1]
        if ds:
            return ds
        raise AirflowFailException("No partition: trigger via the asset or pass params.ds")

    @task
    def preprocess(day: str) -> dict:
        return recipes.preprocess(day, settings.s3_conn_id, settings.recipes_bucket)

    @task
    def ensure_collection() -> bool:
        with weaviate_client(settings.weaviate_conn_id) as client:
            return RecipeVectorStore(client, settings.recipes_collection).ensure_collection()

    @task
    def compare(day: str) -> dict[str, list[str]]:
        with weaviate_client(settings.weaviate_conn_id) as client:
            store = RecipeVectorStore(client, settings.recipes_collection)
            return recipes.compare(day, settings.s3_conn_id, settings.recipes_bucket, store)

    @task
    def delete_outdated(plan: dict[str, list[str]]) -> int:
        with weaviate_client(settings.weaviate_conn_id) as client:
            return RecipeVectorStore(client, settings.recipes_collection).delete_recipes(
                plan["update"]
            )

    @task
    def recipes_to_index(plan: dict[str, list[str]]) -> list[str]:
        return plan["create"] + plan["update"]

    @task(max_active_tis_per_dagrun=4, retries=4)
    def embed_and_upsert(recipe_name: str, day: str) -> int:
        with weaviate_client(settings.weaviate_conn_id) as client:
            store = RecipeVectorStore(client, settings.recipes_collection)
            return recipes.embed_and_upsert(
                recipe_name, day, settings.s3_conn_id, settings.recipes_bucket, store, _embedder()
            )

    @task(trigger_rule="none_failed", outlets=[VECTOR_INDEX])
    def validate(day: str) -> dict:
        with weaviate_client(settings.weaviate_conn_id) as client:
            store = RecipeVectorStore(client, settings.recipes_collection)
            return recipes.validate_ingestion(
                day, settings.s3_conn_id, settings.recipes_bucket, store, _embedder()
            )

    partition = resolve_partition()
    stats = preprocess(partition)
    collection = ensure_collection()
    plan = compare(partition)
    [stats, collection] >> plan
    deleted = delete_outdated(plan)
    indexed = embed_and_upsert.partial(day=partition).expand(recipe_name=recipes_to_index(plan))
    deleted >> indexed >> validate(partition)


complex_recipes_upload()
complex_recipes_ingestion()
