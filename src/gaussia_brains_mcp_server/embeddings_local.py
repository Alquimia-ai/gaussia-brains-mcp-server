"""In-process embeddings using a sentence-transformers model.

This module is kept optional: it only imports ``sentence_transformers`` when a
``LocalEmbeddings`` instance is constructed. The base package can be installed
without ``torch`` or ``sentence-transformers``; use the ``[local-embeddings]``
extra to run local models.
"""

from __future__ import annotations

from pathlib import Path


class LocalEmbeddingsError(RuntimeError):
    """A local embeddings model could not be loaded or encode text."""


def _import_sentence_transformers() -> type:
    """Import sentence-transformers, giving a helpful error if it is missing."""
    try:
        from sentence_transformers import SentenceTransformer  # type: ignore[import-not-found]

        return SentenceTransformer  # type: ignore[return-value]
    except ImportError as exc:
        raise LocalEmbeddingsError(
            "Local embeddings require the [local-embeddings] extra: "
            "pip install 'gaussia-brains-mcp-server[local-embeddings]'"
        ) from exc


class LocalEmbeddings:
    """Blocking in-process embeddings backed by sentence-transformers.

    Vectors are returned as ordinary Python ``float`` lists so the caller
    (``VectorIndex``) can apply its own cosine-similarity scoring, matching the
    behaviour of ``OpenAICompatibleEmbeddings``.
    """

    model_tag: str

    def __init__(
        self,
        model_name: str,
        *,
        model_tag: str,
        device: str = "cpu",
        cache_dir: str | Path | None = None,
        trust_remote_code: bool = False,
        threads: int | None = None,
        batch_size: int = 64,
    ) -> None:
        self.model_tag = model_tag
        self._batch = batch_size

        SentenceTransformer = _import_sentence_transformers()

        if threads is not None:
            try:
                import torch  # type: ignore[import-not-found]

                torch.set_num_threads(threads)
            except ImportError:
                pass  # torch may not be importable even though sentence-transformers is present

        load_device: str | None = device
        if load_device == "auto":
            load_device = None

        kwargs: dict[str, object] = {
            "trust_remote_code": trust_remote_code,
        }
        if load_device is not None:
            kwargs["device"] = load_device
        if cache_dir is not None:
            kwargs["cache_folder"] = str(cache_dir)

        try:
            self._model = SentenceTransformer(model_name, **kwargs)
        except Exception as exc:
            raise LocalEmbeddingsError(
                f"Failed to load local embeddings model {model_name!r}: {exc}"
            ) from exc

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        """Encode *texts* in batches, returning one vector per document."""
        if not texts:
            return []

        vectors: list[list[float]] = []
        for start in range(0, len(texts), self._batch):
            batch = texts[start : start + self._batch]
            # Empty strings are rejected by several servers and produce zero
            # vectors from some models; a single space is a safe placeholder.
            batch = [t or " " for t in batch]
            try:
                encoded = self._model.encode(
                    batch,
                    convert_to_numpy=True,
                    normalize_embeddings=False,
                )
            except Exception as exc:
                raise LocalEmbeddingsError(
                    f"Local embeddings failed for batch of {len(batch)} text(s): {exc}"
                ) from exc
            vectors.extend([float(x) for x in vec] for vec in encoded)
        return vectors
