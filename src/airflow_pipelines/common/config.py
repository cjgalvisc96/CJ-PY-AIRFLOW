"""Central configuration: connection ids, buckets and tunables.

Everything can be overridden with environment variables, so the same code runs
in docker compose, Whirl, CI and Kubernetes without changes.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # Connection ids (defined as AIRFLOW_CONN_* env vars / secrets backend)
    warehouse_conn_id: str = field(
        default_factory=lambda: _env("PIPELINES_WAREHOUSE_CONN_ID", "warehouse")
    )
    s3_conn_id: str = field(default_factory=lambda: _env("PIPELINES_S3_CONN_ID", "minio"))
    weather_api_conn_id: str = field(
        default_factory=lambda: _env("PIPELINES_WEATHER_CONN_ID", "open_meteo")
    )
    fx_api_conn_id: str = field(default_factory=lambda: _env("PIPELINES_FX_CONN_ID", "fx_api"))
    weaviate_conn_id: str = field(
        default_factory=lambda: _env("PIPELINES_WEAVIATE_CONN_ID", "weaviate_default")
    )
    embeddings_conn_id: str = field(
        default_factory=lambda: _env("PIPELINES_EMBEDDINGS_CONN_ID", "openai_default")
    )

    # Buckets
    landing_bucket: str = field(default_factory=lambda: _env("PIPELINES_LANDING_BUCKET", "landing"))
    lake_bucket: str = field(default_factory=lambda: _env("PIPELINES_LAKE_BUCKET", "lake"))
    recipes_bucket: str = field(default_factory=lambda: _env("PIPELINES_RECIPES_BUCKET", "recipes"))

    # RAG / embeddings
    embedding_provider: str = field(
        default_factory=lambda: _env("PIPELINES_EMBEDDING_PROVIDER", "hashing")
    )
    embedding_model: str = field(
        default_factory=lambda: _env("PIPELINES_EMBEDDING_MODEL", "text-embedding-3-small")
    )
    recipes_collection: str = field(
        default_factory=lambda: _env("PIPELINES_RECIPES_COLLECTION", "Recipes")
    )

    # Data quality
    max_invalid_ratio: float = field(
        default_factory=lambda: float(_env("PIPELINES_MAX_INVALID_RATIO", "0.05"))
    )


def get_settings() -> Settings:
    """Read settings at call time (never at import time: DAG parsing must stay cheap)."""
    return Settings()
