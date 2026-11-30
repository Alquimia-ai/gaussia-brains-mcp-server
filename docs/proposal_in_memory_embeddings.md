# Proposal: In-Memory Embedding Models for Gaussia Brains MCP Server

## 1. Executive Summary

**Current state:** Semantic search is implemented exclusively through an OpenAI-compatible HTTP embeddings API (`GBMS_EMBEDDINGS_URL` + `GBMS_EMBEDDINGS_MODEL`).

**Proposal:** Add first-class support for running an embedding model **inside the same Python process**, while keeping the existing service/API path intact. The deployment chooses the backend via a single new setting, `GBMS_EMBEDDINGS_MODE` (`openai` | `local`).

**Why:** Some deployments (single-node, edge, air-gapped, cost-sensitive) prefer not to operate a separate embeddings service. Others still want the scale and isolation of a dedicated API. The architecture should support both without duplicating the vector index logic.

---

## 2. Current State Analysis

### 2.1 What works today

- `src/gaussia_brains_mcp_server/embeddings.py` exposes an `Embeddings` protocol:

  ```python
  class Embeddings(Protocol):
      model_tag: str
      def embed_documents(self, texts: list[str]) -> list[list[float]]: ...
  ```

- `OpenAICompatibleEmbeddings` implements this protocol for any `/v1/embeddings` endpoint.
- `get_embeddings(settings)` builds and caches that client from:
  - `GBMS_EMBEDDINGS_URL`
  - `GBMS_EMBEDDINGS_MODEL`
  - `GBMS_EMBEDDINGS_API_KEY`
  - `GBMS_EMBEDDINGS_MODEL_TAG` (defaults to `openai/<model>`)
- `indices/engines.py:VectorIndex` consumes the protocol synchronously (`embed_documents`). It already guards against async-only providers.
- `VectorIndex` tags travelling vector layers with `model_tag`, so mismatched models are rejected at query time.

### 2.2 What is missing for in-memory models

| Area | Current | Needed |
|------|---------|--------|
| Backend choice | Only HTTP/OpenAI | A local-model backend implementing `Embeddings` |
| Settings | `embeddings_url`, `embeddings_model`, etc. | A mode selector + local-model knobs (device, cache dir, threads, trust-remote-code, quantization) |
| Dependencies | `httpx` only for embeddings | Optional dependency group for local inference (e.g. `sentence-transformers`, `torch`) |
| Model-tag semantics | `openai/<model>` or user-supplied tag | Stable tag for local models (e.g. `sentence-transformers/<model>`) used in travelling layers |
| Loading lifecycle | Lazy HTTP client creation | Eager/lazy model load, warm-up logging, failure handling |
| Docker image | No model weights, no heavy ML stack | Optional build-time model cache or runtime download strategy |
| k8s deployment | Read replicas scale horizontally | Memory per replica increases by model size; resource limits + optional shared model volume |
| Threading | HTTP client is thread-safe | Local inference may hold GIL/lock state; needs controlled concurrency |

### 2.3 Conclusion from current state

The codebase is already abstraction-friendly: the `Embeddings` protocol, the `VectorIndex`, and the `Settings`/`configure_engines` wiring can all accommodate a second backend with minimal surgery. The bulk of the work is (a) implementing the local backend, (b) extending settings, and (c) packaging/deployment.

---

## 3. Goals and Constraints

### 3.1 Goals

1. **Both paths coexist.** A deployment can use either OpenAI-compatible API or a local model by changing config.
2. **Same vector semantics.** Travelling vector layers still carry a `model_tag`; mismatches are still rejected.
3. **No code change for callers.** `VectorIndex` continues to call `embed_documents` synchronously.
4. **Optional dependencies.** The base image and base package do not pull in `torch` / `sentence-transformers` unless requested.
5. **Testable without a service.** Unit tests can use a tiny local model or a mocked local backend.

### 3.2 Constraints

- Python 3.13, FastAPI, Pydantic v2 settings.
- `VectorIndex.build` is synchronous and is invoked from SDK brain operations. Local inference must therefore expose a synchronous `embed_documents`.
- The service may run as a single writer replica plus multiple read replicas. Each replica that does semantic search needs the model loaded or an API reachable.
- The process runs as `nobody` in the container; model cache directories must be writable (preferably pre-populated at build time or mounted read-only).

---

## 4. Proposed Architecture

### 4.1 New abstraction: `EmbeddingsMode`

```python
class EmbeddingsMode(StrEnum):
    OPENAI = "openai"
    LOCAL = "local"
```

`GBMS_EMBEDDINGS_MODE` selects the backend. When unset, it defaults to `openai` to preserve current behavior.

### 4.2 New local backend: `LocalEmbeddings`

```python
class LocalEmbeddings:
    """In-process embeddings using a sentence-transformers / transformers model."""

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
    ) -> None: ...

    def embed_documents(self, texts: list[str]) -> list[list[float]]: ...
```

Implementation details:

- Use `sentence-transformers` as the primary backend; it is the de-facto standard and provides a simple `encode()` API.
- Wrap `encode(..., convert_to_numpy=True, normalize_embeddings=False)` so that `VectorIndex` still computes cosine similarity itself (keeps parity with the OpenAI path).
- Translate empty strings to a single space, mirroring `OpenAICompatibleEmbeddings`.
- Respect `GBMS_EMBEDDINGS_BATCH_SIZE`.
- Hold the model as an instance attribute; load on first use (lazy) or during `configure_engines` (eager), configurable via `GBMS_EMBEDDINGS_WARM_UP`.

### 4.3 Settings changes

Add to `config.py` under the existing search-engines block:

```python
embeddings_mode: EmbeddingsMode = EmbeddingsMode.OPENAI

# Local-model settings (only read when embeddings_mode == "local")
embeddings_device: Literal["cpu", "cuda", "mps", "auto"] = "auto"
embeddings_cache_dir: str | None = None  # defaults to HF_HOME / sentence_transformers cache
embeddings_local_threads: int | None = None  # torch/OpenMP intra-op threads
embeddings_trust_remote_code: bool = False
embeddings_warm_up: bool = True
```

`effective_embeddings_model_tag()` behavior:

- `openai` mode: unchanged.
- `local` mode: if `embeddings_model_tag` is set, use it; otherwise derive `sentence-transformers/<embeddings_model>` when `embeddings_model` contains a slash or `local/<embeddings_model>` as a fallback. A concrete convention should be chosen and documented.

### 4.4 `get_embeddings()` dispatch

```python
def get_embeddings(settings: Settings) -> Embeddings | None:
    if settings.embeddings_mode is EmbeddingsMode.LOCAL:
        return _get_local_embeddings(settings)
    return _get_openai_embeddings(settings)
```

The cache key must include all new local settings.

### 4.5 Dependency strategy

Add an optional extra in `pyproject.toml`:

```toml
[project.optional-dependencies]
local-embeddings = [
    "sentence-transformers>=3.0,<4",
    "torch>=2.4,<3",
]
```

- Base install keeps the current lightweight footprint.
- Docker can build both variants or use a build arg to include the extra.
- If `embeddings_mode=local` and the extra is not installed, startup fails with a clear message telling the operator to install `gaussia-brains-mcp-server[local-embeddings]`.

### 4.6 Model-tag convention for travelling layers

This is critical for interoperability: a brain published from a local-model replica must be queryable by another replica using the same model.

**Recommendation:**

- Default tag for local mode: `sentence-transformers/<model_name_or_path>`.
- If the operator sets `GBMS_EMBEDDINGS_MODEL_TAG`, use it verbatim.
- Document that operators who customize the tag must ensure every replica uses an embeddings implementation that produces vectors in the **same vector space**.
- Reject local mode if `embeddings_model` is not set, just as OpenAI mode rejects missing `embeddings_url`.

---

## 5. Implementation Plan

| # | Task | Files | Acceptance |
|---|------|-------|------------|
| 1 | Add `EmbeddingsMode` enum and settings | `src/gaussia_brains_mcp_server/config.py` | `Settings(embeddings_mode="local")` validates; defaults preserve current behavior |
| 2 | Implement `LocalEmbeddings` backend | `src/gaussia_brains_mcp_server/embeddings_local.py` | Implements `Embeddings`; batches; handles empty strings; lazy/eager load |
| 3 | Wire dispatch in `embeddings.py` | `src/gaussia_brains_mcp_server/embeddings.py` | Mode switch chooses OpenAI or local; cache key covers all settings |
| 4 | Add optional dependencies | `pyproject.toml`, `uv.lock` | `[local-embeddings]` extra installs cleanly |
| 5 | Add unit tests | `tests/test_embeddings_local.py`, update `tests/test_engines.py` | Local backend embeds text; model tag is stable; cache key changes rebuild client |
| 6 | Add startup guard | `embeddings.py` or `main.py` | Clear error when mode=local but extra not installed |
| 7 | Update Docker image | `Dockerfile` | Optional stage / build arg that bakes model weights; default image unchanged |
| 8 | Update k8s manifests | `k8s/base/*.yaml` | Resource requests/limits documented; optional shared model-volume example |
| 9 | Update proposal docs / README | `docs/proposal.md`, `README.md` | New settings table, deployment notes |

---

## 6. Deployment Implications

### 6.1 Resource footprint

| Backend | Per-replica memory | Notes |
|---------|--------------------|-------|
| OpenAI API | ~baseline | Network latency per batch |
| Local, CPU, `all-MiniLM-L6-v2` | ~200–400 MB | Good fit for edge / small clusters |
| Local, CPU, larger models | 500 MB–2 GB | Requires careful resource limits |
| Local, GPU | Base + GPU memory | Needs CUDA runtime in image |

### 6.2 Multi-replica behavior

- **Each replica loads its own copy.** There is no shared model server in this design. For large models, consider a small sidecar or a dedicated embeddings API to amortize memory.
- **Recommended:** Set `requests`/`limits` for CPU and memory on read-replica deployments. Use `HorizontalPodAutoscaler` scaled on CPU/memory, not request rate alone.
- **Optional optimization:** Mount a read-only `emptyDir` or PVC pre-populated with the model weights so replicas do not each download from Hugging Face.

### 6.3 Docker strategy

Add a build argument, e.g.:

```dockerfile
ARG LOCAL_EMBEDDINGS=false
ARG MODEL_NAME=sentence-transformers/all-MiniLM-L6-v2

RUN if [ "$LOCAL_EMBEDDINGS" = "true" ]; then \
        uv pip install --system --no-cache "gaussia-brains-mcp-server[local-embeddings]" && \
        python - <<'PY'
from sentence_transformers import SentenceTransformer
SentenceTransformer("${MODEL_NAME}", cache_folder="/models")
PY
    ; fi

ENV SENTENCE_TRANSFORMERS_HOME=/models
```

- Default build remains small.
- An operator who wants a self-contained image builds with `--build-arg LOCAL_EMBEDDINGS=true`.

### 6.4 Air-gapped / offline

- Pre-bake weights into the image (see above) or mount them from a read-only volume.
- Set `GBMS_EMBEDDINGS_CACHE_DIR` to the mounted path.
- Disable Hugging Face hub checks via standard env vars (`HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`).

---

## 7. Risks and Mitigations

| Risk | Mitigation |
|------|------------|
| Model-tag drift causes published vector layers to be unusable elsewhere | Default tag derives from model name; operators who override it must document the contract; `VectorIndex.accepts` already rejects mismatches |
| First request latency (cold model load) | Warm-up at startup behind `GBMS_EMBEDDINGS_WARM_UP=true`; log load time |
| Torch/OMP thread explosion starves the event loop | Set intra-op threads from `GBMS_EMBEDDINGS_LOCAL_THREADS`; run embedding inside `anyio.to_thread.run_sync` where already used |
| Base image size balloons | Local embeddings are an optional extra; default image unchanged |
| Security: `trust_remote_code` | Off by default; operator opts in explicitly |
| Memory pressure on read replicas | Resource limits, HPA, optional shared model volume |
| Python 3.13 compatibility with torch/sentence-transformers | Pin versions in `[local-embeddings]` extra; gate CI matrix |

---

## 8. Acceptance Criteria

1. With `GBMS_EMBEDDINGS_MODE=openai` (or unset), behavior is byte-for-byte identical to today.
2. With `GBMS_EMBEDDINGS_MODE=local` and `GBMS_EMBEDDINGS_MODEL=sentence-transformers/all-MiniLM-L6-v2`:
   - Semantic search returns ranked results.
   - `VectorIndex.build` produces a travelling layer tagged with `sentence-transformers/all-MiniLM-L6-v2`.
   - Another replica with the same config can load and query that layer.
3. Missing optional dependency produces a clear startup error, not an import-time stack trace.
4. Unit tests cover local backend embedding, batching, cache-key invalidation, and model-tag derivation.
5. Default Docker image still builds and passes smoke tests without `[local-embeddings]`.

---

## 9. Open Questions

1. **Which library is the default?** `sentence-transformers` is recommended, but should we also support `transformers` directly or an ONNX runtime backend for smaller footprints?
2. **Quantization support?** `sentence-transformers` supports `sentence-transformers/all-MiniLM-L6-v2` quantized via `optimum`/`onnx`; do we expose that as a setting now or later?
3. **GPU image variant?** Provide a separate CUDA-based image tag, or document how to extend the base image?
4. **Should local mode support multiple models per process?** The current `ENV.embeddings` is process-wide. Out of scope initially; one model per replica matches the existing API model.

---

## 10. Recommendation

**Proceed.** The project already has the right abstraction (`Embeddings` protocol) and configuration seam (`Settings` + `configure_engines`). Adding a local-model backend is additive and low-risk if:

- local embeddings remain an optional extra,
- model-tag semantics are strict and documented,
- the default path stays unchanged.

This gives operators a true choice between "lean, API-driven deployment" and "self-contained, in-process inference" without forking the vector index code.
