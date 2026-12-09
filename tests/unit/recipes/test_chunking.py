import pytest

from airflow_pipelines.recipes.chunking import create_chunks, slugify, stable_uuid


def test_slugify():
    assert slugify("  Grandma's Corn-Bread!! ") == "grandma-s-corn-bread"


def test_slugify_rejects_empty():
    with pytest.raises(ValueError):
        slugify("!!!")


def test_stable_uuid_is_deterministic():
    assert stable_uuid("a") == stable_uuid("a") != stable_uuid("b")


def test_chunks_for_list_fields():
    chunks = create_chunks(
        {
            "name": "Arepa",
            "cuisine": "Colombian",
            "ingredients": ["corn", " ", "salt"],
            "instructions": "Mix",
        }
    )
    ingredients, instructions = chunks
    assert ingredients["chunk_type"] == "ingredients"
    assert ingredients["chunk"] == "Arepa\nIngredients:\n- corn\n- salt"
    assert instructions["chunk"] == "Arepa\nInstructions:\nMix"
    assert ingredients["recipe_name"] == "arepa"
    assert ingredients["recipe_uuid"] == instructions["recipe_uuid"] == stable_uuid("arepa")
    assert ingredients["chunk_uuid"] == stable_uuid(ingredients["chunk"])
    assert ingredients["cuisine"] == "Colombian"


def test_changed_content_changes_chunk_ids():
    before = create_chunks({"name": "A", "ingredients": "x"})
    after = create_chunks({"name": "A", "ingredients": "y"})
    assert before[0]["chunk_uuid"] != after[0]["chunk_uuid"]
    assert before[0]["recipe_uuid"] == after[0]["recipe_uuid"]


def test_fallback_name_and_single_chunk():
    (chunk,) = create_chunks({"instructions": ["boil"]}, fallback_name="soup")
    assert chunk["title"] == "soup"
    assert chunk["cuisine"] == "unknown"
    assert chunk["chunk_type"] == "instructions"


def test_missing_name():
    with pytest.raises(ValueError, match="no name"):
        create_chunks({"ingredients": "x"})


def test_missing_body():
    with pytest.raises(ValueError, match="neither"):
        create_chunks({"name": "Empty", "ingredients": [], "instructions": None})
