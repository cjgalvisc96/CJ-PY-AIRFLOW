"""Thin, testable wrapper around the Weaviate v4 client.

Connection (``weaviate_default``) fields used::

    host / port                 -> HTTP endpoint (e.g. weaviate:8080)
    password                    -> optional API key
    extra.grpc_host / grpc_port -> gRPC endpoint (defaults: host / 50051)
    extra.http_secure / grpc_secure
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from airflow_pipelines.common.observability import traced

VECTOR_NAME = "default"
TEXT_PROPERTIES = ("recipe_name", "title", "cuisine", "chunk_type", "chunk")
UUID_PROPERTIES = ("recipe_uuid", "chunk_uuid")
MAX_FETCH = 10_000


@contextmanager
def weaviate_client(conn_id: str) -> Iterator[Any]:
    import weaviate
    from airflow.sdk import BaseHook
    from weaviate.classes.init import AdditionalConfig, Auth, Timeout

    conn = BaseHook.get_connection(conn_id)
    if not conn.host:
        raise ValueError(f"Connection {conn_id!r} has no host")
    extra = conn.extra_dejson
    client = weaviate.connect_to_custom(
        http_host=conn.host,
        http_port=int(conn.port or 8080),
        http_secure=bool(extra.get("http_secure", False)),
        grpc_host=extra.get("grpc_host", conn.host),
        grpc_port=int(extra.get("grpc_port", 50051)),
        grpc_secure=bool(extra.get("grpc_secure", False)),
        auth_credentials=Auth.api_key(conn.password) if conn.password else None,
        additional_config=AdditionalConfig(timeout=Timeout(init=30, query=60, insert=120)),
    )
    try:
        yield client
    finally:
        client.close()


class RecipeVectorStore:
    def __init__(self, client: Any, collection_name: str) -> None:
        self.client = client
        self.name = collection_name

    @property
    def collection(self) -> Any:
        return self.client.collections.get(self.name)

    def ensure_collection(self) -> bool:
        """Create the collection if missing. Returns True when it was created."""
        from weaviate.classes.config import Configure, DataType, Property

        if self.client.collections.exists(self.name):
            return False
        self.client.collections.create(
            name=self.name,
            description="Family recipes chunked for retrieval-augmented generation",
            vector_config=Configure.Vectors.self_provided(name=VECTOR_NAME),
            properties=[
                *(
                    Property(name=p, data_type=DataType.UUID, skip_vectorization=True)
                    for p in UUID_PROPERTIES
                ),
                *(Property(name=p, data_type=DataType.TEXT) for p in TEXT_PROPERTIES),
            ],
        )
        return True

    def chunk_ids_by_recipe(self, recipe_names: list[str]) -> dict[str, set[str]]:
        from weaviate.classes.query import Filter

        if not recipe_names:
            return {}
        response = self.collection.query.fetch_objects(
            filters=Filter.by_property("recipe_name").contains_any(recipe_names),
            return_properties=["recipe_name"],
            limit=MAX_FETCH,
        )
        found: dict[str, set[str]] = {name: set() for name in recipe_names}
        for obj in response.objects:
            found.setdefault(obj.properties["recipe_name"], set()).add(str(obj.uuid))
        return found

    @traced("recipes.weaviate.delete")
    def delete_recipes(self, recipe_names: list[str]) -> int:
        from weaviate.classes.query import Filter

        if not recipe_names:
            return 0
        result = self.collection.data.delete_many(
            where=Filter.by_property("recipe_name").contains_any(recipe_names)
        )
        return int(getattr(result, "successful", 0))

    @traced("recipes.weaviate.upsert")
    def upsert(self, chunks: list[dict[str, Any]], vectors: list[list[float]]) -> int:
        if len(chunks) != len(vectors):
            raise ValueError("chunks and vectors must have the same length")
        collection = self.collection
        with collection.batch.fixed_size(batch_size=100) as batch:
            for chunk, vector in zip(chunks, vectors, strict=True):
                batch.add_object(
                    properties={k: chunk[k] for k in (*UUID_PROPERTIES, *TEXT_PROPERTIES)},
                    uuid=chunk["chunk_uuid"],
                    vector={VECTOR_NAME: vector},
                )
        failed = list(collection.batch.failed_objects)
        if failed:
            raise RuntimeError(
                f"{len(failed)} objects failed to import, first error: {failed[0].message}"
            )
        return len(chunks)

    def count(self, recipe_names: list[str] | None = None) -> int:
        from weaviate.classes.query import Filter

        filters = (
            Filter.by_property("recipe_name").contains_any(recipe_names) if recipe_names else None
        )
        return int(
            self.collection.aggregate.over_all(filters=filters, total_count=True).total_count or 0
        )

    def search(self, vector: list[float], limit: int = 3) -> list[dict[str, Any]]:
        from weaviate.classes.query import MetadataQuery

        response = self.collection.query.near_vector(
            near_vector=vector,
            target_vector=VECTOR_NAME,
            limit=limit,
            return_metadata=MetadataQuery(distance=True),
        )
        return [
            {"uuid": str(o.uuid), "distance": o.metadata.distance, **o.properties}
            for o in response.objects
        ]
