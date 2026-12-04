"""Per-agent views of a brain: ``/mcp/<ref>?modules=…&k=…&about=…``."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import anyio
import pytest
from boltzmann import MemoryType
from fastapi.testclient import TestClient

from gaussia_brains_mcp_server import search
from gaussia_brains_mcp_server.auth import Principal, scopes
from gaussia_brains_mcp_server.config import get_settings
from gaussia_brains_mcp_server.guidance import (
    BrainContext,
    build_instructions,
    build_tools,
)
from gaussia_brains_mcp_server.main import create_app
from gaussia_brains_mcp_server.mcp_server import (
    BrainMcpAsgiApp,
    _handle_read_block,
    _handle_search,
)
from gaussia_brains_mcp_server.view import (
    DEFAULT_VIEW,
    MAX_LIMIT,
    AgentView,
    ViewError,
)
from test_search_reporting import _brain, _seed, no_embeddings  # noqa: F401 - fixture

ISSUER = "https://issuer.example.com"


# --------------------------------------------------------------------------- parse


def test_empty_query_is_the_default_view() -> None:
    view = AgentView.parse(b"")
    assert view == DEFAULT_VIEW
    assert view.is_default
    assert view.key() == ""


def test_parse_modules_k_and_about() -> None:
    view = AgentView.parse(
        b"modules=semantic,procedural&k=5&about=Argentine%20insurance%20law"
    )
    assert view.modules == {MemoryType.SEMANTIC, MemoryType.PROCEDURAL}
    assert view.k == 5
    assert view.about == "Argentine insurance law"
    assert not view.is_default


def test_repeated_modules_and_unknown_params() -> None:
    view = AgentView.parse("modules=semantic&modules=canonical&future=1")
    assert view.modules == {MemoryType.SEMANTIC, MemoryType.CANONICAL}


def test_key_is_stable_and_order_independent() -> None:
    a = AgentView.parse("modules=semantic,procedural&k=5")
    b = AgentView.parse("k=5&modules=procedural,semantic")
    assert a.key() == b.key()
    assert a.key() != AgentView.parse("modules=semantic&k=5").key()


@pytest.mark.parametrize(
    "query",
    [
        "modules=",
        "modules=nonsense",
        "k=0",
        f"k={MAX_LIMIT + 1}",
        "k=five",
        "k=1&k=2",
        "about=" + "x" * 3001,
    ],
)
def test_invalid_views_are_refused(query: str) -> None:
    with pytest.raises(ViewError):
        AgentView.parse(query)


def test_max_limit_matches_search() -> None:
    assert MAX_LIMIT == search.MAX_LIMIT


def test_effective_limit() -> None:
    assert DEFAULT_VIEW.effective_limit(None) == 10
    assert DEFAULT_VIEW.effective_limit(30) == 30
    capped = AgentView(k=5)
    assert capped.effective_limit(None) == 5
    assert capped.effective_limit(30) == 5
    assert capped.effective_limit(2) == 2


# --------------------------------------------------------------------------- enforcement


def _ctx(view: AgentView, statements: int = 20) -> BrainContext:
    brain = _brain()
    _seed(brain, [f"Guanciale fact number {i}." for i in range(statements)])
    manifest = SimpleNamespace(
        modules=[MemoryType.CANONICAL, MemoryType.SEMANTIC], annotations={}
    )
    return BrainContext(
        reference="registry.example.com/brains/b",
        tag="latest",
        digest="sha256:" + "0" * 64,
        manifest=manifest,  # type: ignore[arg-type]
        brain=brain,
        view=view,
    )


def _payload(result) -> dict:
    return json.loads(result.content[0].text)


@pytest.mark.usefixtures("no_embeddings")
async def test_k_caps_what_the_model_asks_for() -> None:
    ctx = _ctx(AgentView(k=3))
    found = _payload(await _handle_search(ctx, {"query": "guanciale", "limit": 50}))
    assert len(found["results"]) == 3


@pytest.mark.usefixtures("no_embeddings")
async def test_modules_outside_the_view_are_refused() -> None:
    ctx = _ctx(AgentView(modules=frozenset({MemoryType.CANONICAL})))
    result = await _handle_search(
        ctx, {"query": "guanciale", "memory_types": ["semantic"]}
    )
    assert result.is_error
    assert _payload(result)["code"] == "MEMORY_TYPE_NOT_ALLOWED"


@pytest.mark.usefixtures("no_embeddings")
async def test_search_without_a_filter_stays_in_the_view() -> None:
    ctx = _ctx(AgentView(modules=frozenset({MemoryType.CANONICAL})))
    found = _payload(await _handle_search(ctx, {"query": "guanciale"}))
    assert all(r["memory_type"] == "canonical" for r in found["results"])
    assert found["narrowing"]["requested_memory_types"] == ["canonical"]


@pytest.mark.usefixtures("no_embeddings")
async def test_reading_a_block_outside_the_view_is_refused() -> None:
    open_ctx = _ctx(DEFAULT_VIEW)
    found = _payload(await _handle_search(open_ctx, {"query": "guanciale"}))
    semantic_id = next(
        r["block_id"] for r in found["results"] if r["memory_type"] == "semantic"
    )

    narrowed = BrainContext(
        **{
            **open_ctx.__dict__,
            "view": AgentView(modules=frozenset({MemoryType.CANONICAL})),
        }
    )
    result = await _handle_read_block(narrowed, {"block_id": semantic_id})
    assert result.is_error
    assert _payload(result)["code"] == "MEMORY_TYPE_NOT_ALLOWED"
    ok = await _handle_read_block(open_ctx, {"block_id": semantic_id})
    assert not ok.is_error


def test_guidance_follows_the_view() -> None:
    view = AgentView(
        modules=frozenset({MemoryType.SEMANTIC}), k=4, about="Argentine insurance law"
    )
    ctx = _ctx(view, statements=1)
    search_tool = build_tools(ctx)[0]
    assert "Argentine insurance law" in search_tool["description"]
    schema = search_tool["inputSchema"]["properties"]
    assert schema["memory_types"]["items"]["enum"] == ["semantic"]
    assert schema["limit"]["maximum"] == 4
    assert schema["limit"]["default"] == 4
    instructions = build_instructions(ctx)
    assert "Use this brain for: Argentine insurance law" in instructions
    assert "Canonical" not in instructions


# --------------------------------------------------------------------------- dispatcher


def _configure(monkeypatch: pytest.MonkeyPatch) -> None:
    get_settings.cache_clear()
    monkeypatch.setenv("GBMS_AUTH_RESOURCE", "https://brains.example.com")
    monkeypatch.setenv("GBMS_AUTH_ISSUERS", json.dumps([{"issuer": ISSUER}]))


def test_each_view_gets_its_own_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    _configure(monkeypatch)
    views: list[AgentView] = []
    original_init = BrainMcpAsgiApp.__init__

    def _init(self, *args, **kwargs) -> None:
        views.append(kwargs.get("view", DEFAULT_VIEW))
        original_init(self, *args, **kwargs)

    async def _no_content(self, scope, receive, send) -> None:
        await send({"type": "http.response.start", "status": 204, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    async def _start(self, task_group) -> None:
        cancel = self._cancel

        async def _run(*, task_status=anyio.TASK_STATUS_IGNORED) -> None:
            with cancel:
                task_status.started()
                await anyio.sleep_forever()

        await task_group.start(_run)

    monkeypatch.setattr(BrainMcpAsgiApp, "__init__", _init)
    monkeypatch.setattr(BrainMcpAsgiApp, "__call__", _no_content)
    monkeypatch.setattr(BrainMcpAsgiApp, "start", _start)
    app = create_app()
    with TestClient(app) as client:
        app.state.token_verifier.verify = AsyncMock(
            return_value=Principal(subject="u", issuer=ISSUER, scopes={scopes.READ})
        )
        headers = {"Authorization": "Bearer t", "Accept": "application/json"}
        for query in ("", "?modules=semantic&k=5", "?k=5&modules=semantic", "?k=3"):
            response = client.get(f"/mcp/brains/a:latest{query}", headers=headers)
            assert response.status_code == 204

        bad = client.get("/mcp/brains/a:latest?modules=nonsense", headers=headers)
        assert bad.status_code == 400
        assert "Invalid brain view" in bad.json()["detail"]

        keys = list(app.state.mcp_apps)
        assert keys[0] == "registry.alquimia.ai/brains/a:latest"
        assert len(keys) == 3  # default, {semantic, k=5} (twice), {k=3}
        assert views[1] == AgentView(modules=frozenset({MemoryType.SEMANTIC}), k=5)
    get_settings.cache_clear()
