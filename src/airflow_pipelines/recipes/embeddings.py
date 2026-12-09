"""Embedding providers.

* ``hashing``: deterministic feature-hashing embedder. No network, no API key. Used in
  CI, Whirl and local docker so the whole pipeline is runnable offline.
* ``openai``: OpenAI-compatible ``/v1/embeddings`` endpoint (OpenAI, Azure OpenAI via
  a compatible gateway, vLLM, Ollama...). Credentials come from an Airflow connection.

Vectors are computed in Airflow and stored in Weaviate as *self-provided* vectors, so the
vector database needs no model module and no secrets.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Sequence
from itertools import pairwise
from typing import Protocol

from airflow_pipelines.common.observability import traced

TOKEN_RE = re.compile(r"\w+", re.UNICODE)


class Embedder(Protocol):
    dimensions: int

    def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


class HashingEmbedder:
    def __init__(self, dimensions: int = 384) -> None:
        if dimensions <= 0:
            raise ValueError("dimensions must be positive")
        self.dimensions = dimensions

    def _features(self, text: str) -> list[str]:
        tokens = TOKEN_RE.findall(text.lower())
        return tokens + [f"{a}_{b}" for a, b in pairwise(tokens)]

    def embed_one(self, text: str) -> list[float]:
        vector = [0.0] * self.dimensions
        for feature in self._features(text):
            digest = hashlib.blake2b(feature.encode(), digest_size=8).digest()
            value = int.from_bytes(digest, "big")
            sign = 1.0 if value & 1 else -1.0
            vector[(value >> 1) % self.dimensions] += sign
        norm = math.sqrt(sum(v * v for v in vector))
        return [v / norm for v in vector] if norm else vector

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [self.embed_one(t) for t in texts]


class OpenAIEmbedder:
    """Calls ``POST {host}/v1/embeddings``; API key is the connection password."""

    def __init__(
        self, http_conn_id: str, model: str, batch_size: int = 64, dimensions: int | None = None
    ):
        self.http_conn_id = http_conn_id
        self.model = model
        self.batch_size = batch_size
        self.dimensions = dimensions or 0

    @traced("recipes.embed.openai")
    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        from airflow.providers.http.hooks.http import HttpHook

        hook = HttpHook(method="POST", http_conn_id=self.http_conn_id)
        api_key = hook.get_connection(self.http_conn_id).password
        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        vectors: list[list[float]] = []
        for start in range(0, len(texts), self.batch_size):
            batch = list(texts[start : start + self.batch_size])
            payload = {"model": self.model, "input": batch}
            if self.dimensions:
                payload["dimensions"] = self.dimensions
            data = hook.run(endpoint="v1/embeddings", json=payload, headers=headers).json()["data"]
            if len(data) != len(batch):
                raise ValueError(
                    f"Embedding API returned {len(data)} vectors for {len(batch)} inputs"
                )
            vectors.extend(item["embedding"] for item in sorted(data, key=lambda d: d["index"]))
        return vectors


def get_embedder(provider: str, conn_id: str, model: str) -> Embedder:
    if provider == "hashing":
        return HashingEmbedder()
    if provider == "openai":
        return OpenAIEmbedder(http_conn_id=conn_id, model=model)
    raise ValueError(f"Unknown embedding provider {provider!r} (expected 'hashing' or 'openai')")
