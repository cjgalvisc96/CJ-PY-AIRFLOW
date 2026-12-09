"""In-memory fakes implementing the same surface as the production adapters."""

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any


class FakeS3Hook:
    """Subset of ``S3Hook`` used by the pipelines, backed by a dict."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], str] = {}

    def list_keys(self, bucket_name: str, prefix: str = "") -> list[str]:
        return sorted(k for b, k in self.objects if b == bucket_name and k.startswith(prefix))

    def read_key(self, key: str, bucket_name: str) -> str:
        return self.objects[(bucket_name, key)]

    def load_string(
        self, string_data: str, key: str, bucket_name: str, replace: bool = False
    ) -> None:
        if not replace and (bucket_name, key) in self.objects:
            raise ValueError(f"{key} exists")
        self.objects[(bucket_name, key)] = string_data

    def json(self, bucket: str, key: str) -> Any:
        return json.loads(self.read_key(key, bucket))


class FakeEmbedder:
    dimensions = 3

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def embed(self, texts):
        self.calls.append(list(texts))
        return [[float(len(t)), 1.0, 0.0] for t in texts]


@dataclass
class FakeVectorStore:
    """Fake of ``RecipeVectorStore`` (same public methods)."""

    existing: dict[str, set[str]] = field(default_factory=dict)
    objects: dict[str, dict] = field(default_factory=dict)
    deleted: list[list[str]] = field(default_factory=list)
    search_result: list[dict] | None = None

    def chunk_ids_by_recipe(self, recipe_names):
        return {n: set(self.existing.get(n, set())) for n in recipe_names}

    def delete_recipes(self, names):
        self.deleted.append(list(names))
        return len(names)

    def upsert(self, chunks, vectors):
        for chunk, vector in zip(chunks, vectors, strict=True):
            self.objects[chunk["chunk_uuid"]] = {**chunk, "vector": vector}
        return len(chunks)

    def count(self, recipe_names=None):
        return sum(
            1 for o in self.objects.values() if not recipe_names or o["recipe_name"] in recipe_names
        )

    def search(self, vector, limit=3):
        if self.search_result is not None:
            return self.search_result
        hits = [o for o in self.objects.values() if o["vector"] == vector]
        return hits[:limit]

    def ensure_collection(self):
        return True


# ------------------------------------------------------------------ fake weaviate client objects
class FakeBatch:
    def __init__(self, collection: FakeCollection) -> None:
        self.collection = collection

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def add_object(self, properties, uuid, vector):
        self.collection.added.append({"properties": properties, "uuid": uuid, "vector": vector})


class FakeCollection:
    def __init__(self, objects=None, failed=None, total=0, search_objects=None):
        self.added: list[dict] = []
        self.calls: dict[str, Any] = {}
        self._objects = objects or []
        self._failed = failed or []
        self._total = total
        self._search_objects = search_objects or []
        parent = self

        class _Batch:
            failed_objects = self._failed

            @staticmethod
            def fixed_size(batch_size):
                parent.calls["batch_size"] = batch_size
                return FakeBatch(parent)

        class _Query:
            @staticmethod
            def fetch_objects(**kwargs):
                parent.calls["fetch_objects"] = kwargs
                return SimpleNamespace(objects=parent._objects)

            @staticmethod
            def near_vector(**kwargs):
                parent.calls["near_vector"] = kwargs
                return SimpleNamespace(objects=parent._search_objects)

        class _Data:
            @staticmethod
            def delete_many(where):
                parent.calls["delete_many"] = where
                return SimpleNamespace(successful=len(parent._objects))

        class _Aggregate:
            @staticmethod
            def over_all(filters, total_count):
                parent.calls["over_all"] = filters
                return SimpleNamespace(total_count=parent._total)

        self.batch = _Batch()
        self.query = _Query()
        self.data = _Data()
        self.aggregate = _Aggregate()


class FakeCollections:
    def __init__(self, collection: FakeCollection, exists: bool = True):
        self.collection = collection
        self._exists = exists
        self.created: list[dict] = []

    def exists(self, name):
        return self._exists

    def create(self, **kwargs):
        self.created.append(kwargs)

    def get(self, name):
        return self.collection


def fake_weaviate_object(
    recipe_name: str, chunk_uuid: str | None = None, distance: float = 0.0, **props
):
    return SimpleNamespace(
        uuid=uuid.UUID(chunk_uuid) if chunk_uuid else uuid.uuid4(),
        properties={"recipe_name": recipe_name, **props},
        metadata=SimpleNamespace(distance=distance),
    )


def fake_client_ctx(store_or_client):
    """Replacement for ``weaviate_client`` (a context manager factory)."""

    @contextmanager
    def _ctx(conn_id):
        yield store_or_client

    return _ctx
