"""Entry point: FastAPI + per-brain MCP dispatcher, and stdio mode."""

from __future__ import annotations

import asyncio
import json
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import anyio
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from loguru import logger
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from gaussia_brains_mcp_server import __version__
from gaussia_brains_mcp_server.api.brains import router as brains_router
from gaussia_brains_mcp_server.api.lifecycle import jobs_router
from gaussia_brains_mcp_server.api.lifecycle import router as lifecycle_router
from gaussia_brains_mcp_server.auth.http import (
    AuthError,
    metadata_router,
    resource_metadata_url,
)
from gaussia_brains_mcp_server.auth.scopes import READ
from gaussia_brains_mcp_server.auth.verifier import TokenVerifier
from gaussia_brains_mcp_server.cache import BrainCache
from gaussia_brains_mcp_server.config import Settings, get_settings
from gaussia_brains_mcp_server.indices import EngineIndexProvider, configure_engines
from gaussia_brains_mcp_server.lifecycle.errors import LifecycleError
from gaussia_brains_mcp_server.lifecycle.jobs import JobRunner
from gaussia_brains_mcp_server.lifecycle.service import LifecycleService
from gaussia_brains_mcp_server.lifecycle.workstore import WorkingStore
from gaussia_brains_mcp_server.mcp_server import (
    BrainMcpAsgiApp,
    McpAuthGate,
    create_brain_server,
)
from gaussia_brains_mcp_server.store import set_index_provider
from gaussia_brains_mcp_server.view import AgentView, ViewError


def _parse_brain_ref(brain_ref: str, settings: Settings) -> tuple[str, str]:
    """Expand short refs and split a brain reference into (reference, tag-or-digest)."""
    from gaussia_brains_mcp_server.cache import split_reference

    expanded = settings.expand_brain_ref(brain_ref)
    return split_reference(expanded)


async def _send_json(
    send: Send,
    status_code: int,
    body: dict[str, Any],
    headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    payload = json.dumps(body).encode()
    all_headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(payload)).encode()),
    ]
    if headers:
        all_headers.extend(headers)
    await send(
        {"type": "http.response.start", "status": status_code, "headers": all_headers}
    )
    await send({"type": "http.response.body", "body": payload})


ROLE_HEADER = b"x-gbms-role"
#: Where job records live under the store root (one JSON file per job).
JOBS_DIR = ".jobs"


class RoleHeaderMiddleware:
    """Adds ``X-GBMS-Role: writer|reader`` to every HTTP response.

    ``writer`` when this replica holds the working store (``GBMS_STORE_ROOT``),
    ``reader`` otherwise, so a client can tell which replica answered. Pure
    ASGI, so streamed MCP responses pass through untouched.
    """

    def __init__(self, app: ASGIApp, fastapi_app: FastAPI) -> None:
        self.app = app
        self.fastapi_app = fastapi_app

    def _role(self) -> bytes:
        state = self.fastapi_app.state
        if getattr(state, "lifecycle", None) is not None:
            return b"writer"
        settings = getattr(state, "settings", None)
        return b"writer" if settings is not None and settings.store_root else b"reader"

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        role = self._role()

        async def send_with_role(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [
                    (k, v)
                    for k, v in message.get("headers", [])
                    if k.lower() != ROLE_HEADER
                ]
                headers.append((ROLE_HEADER, role))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_role)


class McpDispatchApp:
    """ASGI app mounted under ``/mcp`` that dispatches each brain to its own manager.

    Using a mounted ASGI app instead of a FastAPI route keeps the raw
    ``scope``/``receive``/``send`` channels intact, which the MCP SDK's
    StreamableHTTP manager needs.
    """

    def __init__(self, fastapi_app: FastAPI) -> None:
        self.fastapi_app = fastapi_app

    def _gate(self) -> McpAuthGate:
        # Built per request (it is three attributes): the verifier and
        # settings live on app.state and are replaced on each lifespan.
        state = self.fastapi_app.state
        settings: Settings = state.settings
        return McpAuthGate(
            state.token_verifier.verify,
            resource_metadata_url(settings.auth_resource)
            if settings.auth_enabled
            else None,
            dev_mode=not settings.auth_enabled and settings.allow_insecure_dev,
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await _send_json(send, 404, {"detail": "Not found"})
            return

        settings: Settings = self.fastapi_app.state.settings
        root_path = scope.get("root_path", "")
        path = scope["path"]
        prefix = root_path.rstrip("/") + "/"
        brain_ref = path[len(prefix) :] if path.startswith(prefix) else path.lstrip("/")
        if not brain_ref:
            await _send_json(send, 404, {"detail": "Brain reference required"})
            return

        # Authenticate before parsing the reference or creating anything for
        # it: the reference is the caller's to choose, so per-brain state made
        # first would let an anonymous client grow this replica with made-up
        # names.
        gate = self._gate()
        if not await gate.authenticate(scope, receive, send):
            return

        try:
            reference, tag = _parse_brain_ref(brain_ref, settings)
        except ValueError as exc:
            await _send_json(send, 400, {"detail": f"Invalid brain reference: {exc}"})
            return
        if not settings.source_allowed(reference):
            await _send_json(
                send, 403, {"detail": f"Brain source not allowed: {reference}"}
            )
            return

        try:
            view = AgentView.parse(scope.get("query_string", b""))
        except ViewError as exc:
            await _send_json(send, 400, {"detail": f"Invalid brain view: {exc}"})
            return

        # One session manager per brain *and* view: each agent's connection
        # sees its own modules, k and guidance. The brain itself is opened once
        # (BrainCache) and shared.
        key = f"{reference}:{tag}"
        if not view.is_default:
            key = f"{key}?view={view.key()}"
        apps: OrderedDict[str, BrainMcpAsgiApp] = self.fastapi_app.state.mcp_apps
        app_obj = apps.get(key)

        if app_obj is None:
            async with self.fastapi_app.state.mcp_apps_lock:
                app_obj = apps.get(key)
                if app_obj is None:
                    app_obj = BrainMcpAsgiApp(
                        reference=reference,
                        tag=tag,
                        settings=settings,
                        cache=self.fastapi_app.state.brain_cache,
                        verify_token=self.fastapi_app.state.token_verifier.verify,
                        resource_metadata_url=gate.resource_metadata_url,
                        json_response=False,
                        stateless=False,
                        dev_mode=gate.dev_mode,
                        view=view,
                    )
                    await app_obj.start(self.fastapi_app.state.mcp_task_group)
                    apps[key] = app_obj
                    while len(apps) > settings.mcp_max_brains:
                        evicted_key, evicted = apps.popitem(last=False)
                        logger.info("Stopping idle MCP brain {}", evicted_key)
                        evicted.stop()
        apps.move_to_end(key)

        await app_obj(scope, receive, send)


@asynccontextmanager
async def lifespan(app: FastAPI) -> Any:
    """Start shared resources and keep a task group open for MCP managers."""
    settings = get_settings()
    app.state.settings = settings
    # Refuse to start rather than come up Ready and answer 401 to everything.
    settings.raise_for_startup()
    app.state.token_verifier = TokenVerifier(settings)
    install_engines(settings)
    app.state.brain_cache = BrainCache(settings)
    app.state.mcp_apps = OrderedDict()  # type: ignore[misc]
    app.state.mcp_apps_lock = asyncio.Lock()
    # Job records persist on the writer's volume; a read replica keeps none.
    jobs = JobRunner(
        max_retained=settings.jobs_max_retained,
        directory=Path(settings.store_root) / JOBS_DIR if settings.store_root else None,
    )
    jobs.recover()
    app.state.jobs = jobs
    app.state.lifecycle = None
    if settings.store_root:
        app.state.lifecycle = LifecycleService(
            settings,
            WorkingStore(settings),
            jobs,
            cache=app.state.brain_cache,
        )
        logger.info("Working store at {} (writes enabled)", settings.store_root)
    else:
        logger.info("No GBMS_STORE_ROOT: read-only replica, lifecycle writes disabled")

    for problem in settings.startup_problems():
        logger.warning("Startup problem: {}", problem)

    try:
        async with anyio.create_task_group() as tg:
            app.state.mcp_task_group = tg
            try:
                yield
            finally:
                # Refuse new jobs, cancel those before their point of no
                # return, give the rest the grace period (decision: jobs
                # survive a restart as records).
                await jobs.aclose(settings.shutdown_grace_seconds)
                # The per-brain MCP managers run until cancelled; without
                # this the task group would wait on them forever.
                tg.cancel_scope.cancel()
    finally:
        await jobs.aclose()


def install_engines(settings: Settings) -> None:
    """Open every brain with the ported search engines (MCP and REST alike)."""
    configure_engines(settings)
    set_index_provider(EngineIndexProvider())


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the FastAPI application."""
    settings = settings or get_settings()
    mcp_path = settings.mcp_path
    if not mcp_path.startswith("/"):
        mcp_path = "/" + mcp_path

    app = FastAPI(
        title="Gaussia Brains MCP Server",
        version=__version__,
        lifespan=lifespan,
    )
    app.state.settings = settings

    app.include_router(metadata_router(settings))
    # Lifecycle routes first: the discovery router ends in a catch-all
    # ``GET /v1/brains/{brain_ref:path}`` that would shadow them.
    app.include_router(lifecycle_router)
    app.include_router(jobs_router)
    app.include_router(brains_router)
    app.mount(mcp_path, McpDispatchApp(app))
    app.add_middleware(RoleHeaderMiddleware, fastapi_app=app)

    @app.get("/healthz")
    async def _healthz() -> dict[str, Any]:
        """Liveness/readiness probe."""
        return {"status": "ok", "version": __version__}

    @app.exception_handler(LifecycleError)
    async def _lifecycle_error_handler(
        _request: Any, exc: LifecycleError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status,
            content={"code": exc.code, "message": exc.message, "detail": exc.detail},
        )

    @app.exception_handler(HTTPException)
    async def _http_exception_handler(
        _request: Any, exc: HTTPException
    ) -> JSONResponse:
        headers = dict(exc.headers) if exc.headers else None
        if isinstance(exc, AuthError):
            # The REST error contract; MCP's own 401s come from its transport
            # (mounted under the MCP path) and never reach this handler.
            return JSONResponse(
                status_code=exc.status_code,
                content={"code": exc.code, "message": exc.message, "detail": {}},
                headers=headers,
            )
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.detail},
            headers=headers,
        )

    return app


async def _run_stdio(settings: Settings) -> None:
    """Run a single-brain MCP server over stdio."""
    brain_ref = settings.stdio_brain
    if not brain_ref:
        raise SystemExit("GBMS_STDIO_BRAIN must be set when GBMS_MCP_TRANSPORT=stdio")

    try:
        reference, tag = _parse_brain_ref(brain_ref, settings)
    except ValueError as exc:
        raise SystemExit(f"Invalid brain reference: {exc}") from exc
    if not settings.source_allowed(reference):
        raise SystemExit(f"Brain source not allowed: {reference}")

    token: str | None = None
    if settings.stdio_bearer_token is not None:
        token = settings.stdio_bearer_token.get_secret_value()

    verifier = TokenVerifier(settings)
    if token:
        principal = await verifier.verify(token)
        if not principal.has_scope(READ):
            raise SystemExit("Token is missing the brains:read scope")
    elif settings.auth_enabled or not settings.allow_insecure_dev:
        raise SystemExit(
            "GBMS_STDIO_BEARER_TOKEN is required unless GBMS_ALLOW_INSECURE_DEV=true"
        )

    install_engines(settings)
    cache = BrainCache(settings)
    server = create_brain_server(reference, tag, settings, cache)
    init_options = server.create_initialization_options()

    logger.info("Starting stdio MCP server for {}@{}", reference, tag)
    from mcp.server import stdio

    async with stdio.stdio_server() as (read_stream, write_stream):
        await server.run(
            read_stream,
            write_stream,
            init_options,
            raise_exceptions=True,
        )


def main() -> None:
    """CLI entry point."""
    settings = get_settings()
    if settings.mcp_transport == "stdio":
        anyio.run(_run_stdio, settings)
    else:
        import uvicorn

        app = create_app(settings)
        uvicorn.run(
            app,
            host=settings.host,
            port=settings.port,
            log_level=settings.log_level.lower(),
        )


if __name__ == "__main__":
    main()
