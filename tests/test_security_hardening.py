"""Hardening for exposure to the internet: Keycloak issuer config, verified-email
actors, unauthenticated MCP requests creating no state, and the MCP app cap."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock

import anyio
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from conftest import ISSUER, RESOURCE, FakeIdp
from gaussia_brains_mcp_server.auth import Principal, scopes
from gaussia_brains_mcp_server.auth.verifier import InvalidTokenError, TokenVerifier
from gaussia_brains_mcp_server.config import Settings, TrustedIssuer, get_settings
from gaussia_brains_mcp_server.lifecycle.identity import actor_for
from gaussia_brains_mcp_server.main import create_app
from gaussia_brains_mcp_server.mcp_server import BrainMcpAsgiApp

BRAINS = "alquimia-brains"

#: The platform Keycloak entry, as k8s/base/configmap.yaml writes it (issuer aside):
#: validated the way alquimia-runtime validates Keycloak tokens.
KEYCLOAK_ISSUER = {
    "issuer": ISSUER,
    "audiences": [BRAINS],
    "required_claims": {"typ": "Bearer"},
    "claims": {
        "scopes": [],
        "roles": ["realm_access.roles", f"resource_access.{BRAINS}.roles"],
    },
    "role_scopes": {
        "platform-admin": list(scopes.ALL),
        "brain-admin": list(scopes.ALL),
        "brain-publisher": [scopes.PUBLISH, scopes.CATALOG, scopes.READ],
        "brain-writer": [scopes.WRITE, scopes.CATALOG, scopes.READ],
        "brain-reader": [scopes.READ, scopes.CATALOG],
    },
}


def keycloak_verifier(idp: FakeIdp) -> TokenVerifier:
    settings = Settings(
        auth_resource=RESOURCE,
        auth_issuers=[TrustedIssuer(**KEYCLOAK_ISSUER)],
        auth_jwks_min_refresh_seconds=0,
    )
    return TokenVerifier(settings, http=idp.client())


def keycloak_token(idp: FakeIdp, **claims) -> str:
    return idp.token(**{"aud": [BRAINS, "account"], "typ": "Bearer", **claims})


# -- Keycloak, configured as a plain issuer ----------------------------------- #


def test_generic_account_audience_is_refused() -> None:
    with pytest.raises(ValidationError, match="account"):
        TrustedIssuer(issuer=ISSUER, audiences=["account"])


async def test_keycloak_roles_map_to_scopes(idp: FakeIdp) -> None:
    principal = await keycloak_verifier(idp).verify(
        keycloak_token(
            idp,
            realm_access={"roles": ["default-roles-production"]},
            resource_access={BRAINS: {"roles": ["brain-writer"]}},
        )
    )
    assert principal.scopes == {scopes.WRITE, scopes.CATALOG, scopes.READ}


async def test_platform_admin_is_brains_admin(idp: FakeIdp) -> None:
    principal = await keycloak_verifier(idp).verify(
        keycloak_token(idp, realm_access={"roles": ["platform-admin"]})
    )
    assert principal.has_scope(scopes.ADMIN)


async def test_roles_of_other_clients_and_scope_claim_are_ignored(
    idp: FakeIdp,
) -> None:
    principal = await keycloak_verifier(idp).verify(
        keycloak_token(
            idp,
            scope="openid brains:admin",
            resource_access={"some-other-client": {"roles": ["brain-admin"]}},
        )
    )
    assert principal.scopes == frozenset()


async def test_keycloak_id_token_is_rejected(idp: FakeIdp) -> None:
    with pytest.raises(InvalidTokenError, match="typ"):
        await keycloak_verifier(idp).verify(keycloak_token(idp, typ="ID"))


async def test_token_without_the_brains_audience_is_rejected(idp: FakeIdp) -> None:
    with pytest.raises(InvalidTokenError, match="not issued for this resource"):
        await keycloak_verifier(idp).verify(
            idp.token(aud=["alquimia-runtime", "account"], typ="Bearer")
        )


def test_configmap_issuer_matches_the_tested_one() -> None:
    from pathlib import Path

    text = (Path(__file__).parents[1] / "k8s/base/configmap.yaml").read_text()
    raw = text.split("GBMS_AUTH_ISSUERS: |", 1)[1]
    lines = []
    for line in raw.splitlines()[1:]:
        if line.strip() and not line.startswith("    "):
            break
        lines.append(line)
    (entry,) = json.loads("\n".join(lines))
    assert entry["issuer"] == "https://auth.alquimia.ai/realms/production"

    def normalized(issuer: dict) -> dict:
        roles = {r: set(v) for r, v in issuer["role_scopes"].items()}
        return {**issuer, "issuer": ISSUER, "role_scopes": roles}

    assert normalized(entry) == normalized(KEYCLOAK_ISSUER)


# -- actors -------------------------------------------------------------------- #


def test_unverified_email_is_not_used_as_the_actor() -> None:
    principal = Principal(
        subject="2f6c-sub", issuer=ISSUER, claims={"email": "ana@example.com"}
    )
    assert actor_for(principal, Settings()).id == "idp.example.com/2f6c-sub"
    principal = Principal(
        subject="2f6c-sub",
        issuer=ISSUER,
        claims={"email": "ana@example.com", "email_verified": "true"},
    )
    assert actor_for(principal, Settings()).id == "idp.example.com/2f6c-sub"


def test_verified_email_requirement_can_be_turned_off() -> None:
    principal = Principal(
        subject="2f6c-sub", issuer=ISSUER, claims={"email": "ana@example.com"}
    )
    settings = Settings(actor_require_verified_email=False)
    assert actor_for(principal, settings).id == "ana@example.com"


# -- MCP dispatch ---------------------------------------------------------------- #


def _configure(monkeypatch: pytest.MonkeyPatch, **env: str) -> None:
    get_settings.cache_clear()
    monkeypatch.setenv("GBMS_AUTH_RESOURCE", RESOURCE)
    monkeypatch.setenv("GBMS_AUTH_ISSUERS", json.dumps([{"issuer": ISSUER}]))
    for name, value in env.items():
        monkeypatch.setenv(name, value)


def test_unauthenticated_mcp_request_creates_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch)
    app = create_app()
    with TestClient(app) as client:
        for n in range(5):
            response = client.post(f"/mcp/brains/made-up-{n}:latest", json={})
            assert response.status_code == 401
            assert "resource_metadata=" in response.headers["www-authenticate"]
        # An unknown source is no longer told apart from a bad token.
        response = client.post("/mcp/evil.example.com/x/y:latest", json={})
        assert response.status_code == 401
        assert len(app.state.mcp_apps) == 0
    get_settings.cache_clear()


def test_mcp_apps_are_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    _configure(monkeypatch, GBMS_MCP_MAX_BRAINS="2")
    finished: list[int] = []

    async def _no_content(self, scope, receive, send) -> None:
        await send({"type": "http.response.start", "status": 204, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    async def _start(self, task_group) -> None:
        # The real start resolves the brain in the registry; keep the
        # cancel-scope wiring, skip the network.
        cancel = self._cancel

        async def _run(*, task_status=anyio.TASK_STATUS_IGNORED) -> None:
            with cancel:
                task_status.started()
                await anyio.sleep_forever()
            finished.append(1)

        await task_group.start(_run)

    monkeypatch.setattr(BrainMcpAsgiApp, "__call__", _no_content)
    monkeypatch.setattr(BrainMcpAsgiApp, "start", _start)
    app = create_app()
    with TestClient(app) as client:
        app.state.token_verifier.verify = AsyncMock(
            return_value=Principal(subject="u", issuer=ISSUER, scopes={scopes.READ})
        )
        headers = {"Authorization": "Bearer t", "Accept": "application/json"}
        for name in ("a", "b", "a", "c"):
            response = client.get(f"/mcp/brains/{name}:latest", headers=headers)
            assert response.status_code == 204
        # "b" was least recently used when "c" arrived.
        assert list(app.state.mcp_apps) == [
            "registry.alquimia.ai/brains/a:latest",
            "registry.alquimia.ai/brains/c:latest",
        ]
        client.get("/healthz")  # let the cancelled task run to its end
        assert finished == [1]
    get_settings.cache_clear()


def test_catalog_links_use_the_public_base_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gaussia_brains_mcp_server.api.brains import _mcp_base_url

    request = type("R", (), {"base_url": "http://attacker.example/"})()
    settings = Settings(public_base_url="https://brains.alquimia.ai/")
    assert _mcp_base_url(request, settings) == "https://brains.alquimia.ai/mcp"
    assert _mcp_base_url(request, Settings()) == "http://attacker.example/mcp"
