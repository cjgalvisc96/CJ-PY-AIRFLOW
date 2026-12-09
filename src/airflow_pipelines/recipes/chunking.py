"""Turn a recipe document into retrievable chunks with deterministic ids.

Chunk ids are UUIDv5 of the chunk *content*: if a recipe's text changes, its chunk ids
change too, which is how the pipeline detects updated recipes (book section 14.7).
"""

from __future__ import annotations

import re
import uuid
from typing import Any

NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "airflow-pipelines/recipes")


def stable_uuid(value: str) -> str:
    return str(uuid.uuid5(NAMESPACE, value))


def slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    if not slug:
        raise ValueError(f"Cannot build a slug from {name!r}")
    return slug


def _as_text(value: Any) -> str:
    if isinstance(value, list | tuple):
        return "\n".join(f"- {str(v).strip()}" for v in value if str(v).strip())
    return str(value or "").strip()


def create_chunks(recipe: dict[str, Any], fallback_name: str | None = None) -> list[dict[str, str]]:
    """One chunk for ingredients and one for instructions (same strategy as the book)."""
    name = str(recipe.get("name") or fallback_name or "").strip()
    if not name:
        raise ValueError("Recipe has no name")
    ingredients = _as_text(recipe.get("ingredients"))
    instructions = _as_text(recipe.get("instructions"))
    if not ingredients and not instructions:
        raise ValueError(f"Recipe {name!r} has neither ingredients nor instructions")

    recipe_name = slugify(name)
    recipe_uuid = stable_uuid(recipe_name)
    chunks = []
    for chunk_type, body in (("ingredients", ingredients), ("instructions", instructions)):
        if not body:
            continue
        text = f"{name}\n{chunk_type.capitalize()}:\n{body}"
        chunks.append(
            {
                "recipe_uuid": recipe_uuid,
                "recipe_name": recipe_name,
                "title": name,
                "cuisine": str(recipe.get("cuisine") or "unknown"),
                "chunk_type": chunk_type,
                "chunk": text,
                "chunk_uuid": stable_uuid(text),
            }
        )
    return chunks
