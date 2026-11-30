"""Tests for the in-process sentence-transformers embeddings backend."""

from __future__ import annotations

import sys
from types import ModuleType
from typing import Any

import pytest

from gaussia_brains_mcp_server.config import EmbeddingsMode, Settings
from gaussia_brains_mcp_server.embeddings import (
    OpenAICompatibleEmbeddings,
    get_embeddings,
)
from gaussia_brains_mcp_server.embeddings_local import (
    LocalEmbeddings,
    LocalEmbeddingsError,
)


@pytest.fixture(autouse=True)
def _reset_embeddings_cache() -> Any:
    """Start each test with a fresh embeddings client cache."""
    import gaussia_brains_mcp_server.embeddings as embeddings_module

    previous = embeddings_module._cached
    embeddings_module._cached = None
    yield
    embeddings_module._cached = previous


def _make_fake_sentence_transformers(
    *, encode_result: list[list[float]] | None = None
) -> ModuleType:
    """Return a fake ``sentence_transformers`` module for unit tests."""
    calls: list[dict[str, Any]] = []

    class FakeModel:
        def __init__(self, model_name: str, **kwargs: Any) -> None:
            self.model_name = model_name
            self.kwargs = kwargs
            calls.append({"model_name": model_name, "kwargs": dict(kwargs)})

        def encode(
            self, texts: list[str], *, convert_to_numpy: bool = True, normalize_embeddings: bool = False
        ) -> list[list[float]]:
            calls.append({"texts": texts, "convert_to_numpy": convert_to_numpy, "normalize_embeddings": normalize_embeddings})
            if encode_result is not None:
                return encode_result[: len(texts)]
            return [[float(i + 1), float(i + 2)] for i in range(len(texts))]

    fake = ModuleType("sentence_transformers")
    fake.SentenceTransformer = FakeModel  # type: ignore[attr-defined]
    fake._calls = calls  # type: ignore[attr-defined]
    return fake


def test_local_embeddings_model_tag() -> None:
    assert Settings(
        embeddings_mode=EmbeddingsMode.LOCAL,
        embeddings_model="all-MiniLM-L6-v2",
    ).effective_embeddings_model_tag() == "sentence-transformers/all-MiniLM-L6-v2"
    assert Settings(
        embeddings_mode=EmbeddingsMode.LOCAL,
        embeddings_model="sentence-transformers/all-MiniLM-L6-v2",
    ).effective_embeddings_model_tag() == "sentence-transformers/all-MiniLM-L6-v2"
    assert Settings(
        embeddings_mode=EmbeddingsMode.LOCAL,
        embeddings_model="custom-model",
        embeddings_model_tag="my-org/custom-model",
    ).effective_embeddings_model_tag() == "my-org/custom-model"


def test_local_embeddings_requires_model() -> None:
    with pytest.raises(ValueError, match="GBMS_EMBEDDINGS_MODE=local requires"):
        Settings(embeddings_mode=EmbeddingsMode.LOCAL)


def test_local_embeddings_encodes_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _make_fake_sentence_transformers()
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake)

    client = LocalEmbeddings(
        "all-MiniLM-L6-v2",
        model_tag="sentence-transformers/all-MiniLM-L6-v2",
        device="cpu",
        batch_size=2,
    )
    vectors = client.embed_documents(["hello", "world", ""])

    assert vectors == [[1.0, 2.0], [2.0, 3.0], [1.0, 2.0]]
    assert fake._calls[-2]["texts"] == ["hello", "world"]
    assert fake._calls[-1]["texts"] == [" "]  # empty string normalised to a space


def test_local_embeddings_passes_settings_to_model(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _make_fake_sentence_transformers()
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake)

    LocalEmbeddings(
        "model-name",
        model_tag="sentence-transformers/model-name",
        device="cpu",
        cache_dir="/models/cache",
        trust_remote_code=True,
        batch_size=8,
    )

    init_call = fake._calls[0]
    assert init_call["model_name"] == "model-name"
    assert init_call["kwargs"]["trust_remote_code"] is True
    assert init_call["kwargs"]["cache_folder"] == "/models/cache"


def test_local_embeddings_sets_torch_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_st = _make_fake_sentence_transformers()
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_st)

    set_threads_calls: list[int] = []

    class FakeTorch:
        @staticmethod
        def set_num_threads(n: int) -> None:
            set_threads_calls.append(n)

    monkeypatch.setitem(sys.modules, "torch", FakeTorch())  # type: ignore[arg-type]

    LocalEmbeddings(
        "model-name",
        model_tag="sentence-transformers/model-name",
        threads=4,
    )
    assert set_threads_calls == [4]


def test_get_embeddings_dispatches_to_local(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_st = _make_fake_sentence_transformers()
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_st)

    settings = Settings(
        embeddings_mode=EmbeddingsMode.LOCAL,
        embeddings_model="all-MiniLM-L6-v2",
        embeddings_warm_up=False,
    )
    client = get_embeddings(settings)

    assert isinstance(client, LocalEmbeddings)
    assert client.model_tag == "sentence-transformers/all-MiniLM-L6-v2"


def test_get_embeddings_cache_rebuilds_on_mode_change(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_st = _make_fake_sentence_transformers()
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_st)

    local_settings = Settings(
        embeddings_mode=EmbeddingsMode.LOCAL,
        embeddings_model="all-MiniLM-L6-v2",
        embeddings_warm_up=False,
    )
    local_client = get_embeddings(local_settings)
    assert isinstance(local_client, LocalEmbeddings)

    openai_settings = Settings(
        embeddings_mode=EmbeddingsMode.OPENAI,
        embeddings_url="http://emb/v1",
        embeddings_model="m",
    )
    openai_client = get_embeddings(openai_settings)
    assert isinstance(openai_client, OpenAICompatibleEmbeddings)


def test_get_embeddings_reuses_local_client(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_st = _make_fake_sentence_transformers()
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_st)

    settings = Settings(
        embeddings_mode=EmbeddingsMode.LOCAL,
        embeddings_model="all-MiniLM-L6-v2",
        embeddings_warm_up=False,
    )
    assert get_embeddings(settings) is get_embeddings(settings)


def test_local_embeddings_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    with pytest.raises(LocalEmbeddingsError, match="\\[local-embeddings\\]"):
        LocalEmbeddings(
            "all-MiniLM-L6-v2",
            model_tag="sentence-transformers/all-MiniLM-L6-v2",
        )


def test_local_embeddings_load_failure_raises_local_error(monkeypatch: pytest.MonkeyPatch) -> None:
    class BrokenModel:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("no space left on device")

    fake = ModuleType("sentence_transformers")
    fake.SentenceTransformer = BrokenModel  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake)

    with pytest.raises(LocalEmbeddingsError, match="Failed to load local embeddings model"):
        LocalEmbeddings(
            "all-MiniLM-L6-v2",
            model_tag="sentence-transformers/all-MiniLM-L6-v2",
        )
