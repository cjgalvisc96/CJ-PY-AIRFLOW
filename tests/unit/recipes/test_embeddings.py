import math
from types import SimpleNamespace

import pytest

from airflow_pipelines.recipes.embeddings import (
    HashingEmbedder,
    OpenAIEmbedder,
    get_embedder,
)


def test_hashing_embedder_is_deterministic_and_normalised():
    embedder = HashingEmbedder(dimensions=64)
    first, second = embedder.embed(["corn soup with chicken", "corn soup with chicken"])
    assert first == second
    assert len(first) == 64
    assert math.isclose(math.sqrt(sum(v * v for v in first)), 1.0)


def test_hashing_embedder_similarity_reflects_overlap():
    embedder = HashingEmbedder()
    soup, soup2, cookies = embedder.embed(
        [
            "chicken potato corn soup",
            "potato corn chicken soup guascas",
            "chocolate chip cookies butter",
        ]
    )

    def dot(a, b):
        return sum(x * y for x, y in zip(a, b, strict=True))

    assert dot(soup, soup2) > dot(soup, cookies)


def test_hashing_embedder_empty_text_is_zero_vector():
    assert HashingEmbedder(dimensions=4).embed_one("  ") == [0.0] * 4


def test_hashing_embedder_rejects_bad_dimensions():
    with pytest.raises(ValueError):
        HashingEmbedder(dimensions=0)


def _http_hook(mocker, responses):
    hook_cls = mocker.patch("airflow.providers.http.hooks.http.HttpHook")
    hook = hook_cls.return_value
    hook.get_connection.return_value = SimpleNamespace(password="sk-test")
    hook.run.side_effect = [SimpleNamespace(json=lambda r=r: r) for r in responses]
    return hook


def test_openai_embedder_batches_and_orders(mocker):
    hook = _http_hook(
        mocker,
        [
            {"data": [{"index": 1, "embedding": [2.0]}, {"index": 0, "embedding": [1.0]}]},
            {"data": [{"index": 0, "embedding": [3.0]}]},
        ],
    )
    embedder = OpenAIEmbedder(
        "openai_default", "text-embedding-3-small", batch_size=2, dimensions=256
    )
    assert embedder.embed(["a", "b", "c"]) == [[1.0], [2.0], [3.0]]
    first_call = hook.run.call_args_list[0].kwargs
    assert first_call["endpoint"] == "v1/embeddings"
    assert first_call["json"] == {
        "model": "text-embedding-3-small",
        "input": ["a", "b"],
        "dimensions": 256,
    }
    assert first_call["headers"]["Authorization"] == "Bearer sk-test"


def test_openai_embedder_without_dimensions(mocker):
    hook = _http_hook(mocker, [{"data": [{"index": 0, "embedding": [1.0]}]}])
    OpenAIEmbedder("c", "m").embed(["a"])
    assert "dimensions" not in hook.run.call_args.kwargs["json"]


def test_openai_embedder_detects_missing_vectors(mocker):
    _http_hook(mocker, [{"data": []}])
    with pytest.raises(ValueError, match="returned 0 vectors for 1 inputs"):
        OpenAIEmbedder("c", "m").embed(["a"])


def test_get_embedder():
    assert isinstance(get_embedder("hashing", "c", "m"), HashingEmbedder)
    openai = get_embedder("openai", "conn", "model")
    assert isinstance(openai, OpenAIEmbedder)
    assert (openai.http_conn_id, openai.model) == ("conn", "model")
    with pytest.raises(ValueError, match="Unknown embedding provider"):
        get_embedder("bert", "c", "m")
