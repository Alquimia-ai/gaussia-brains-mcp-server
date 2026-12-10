"""Pydantic settings for the Gaussia Brains MCP Server.

Every variable carries the ``GBMS_`` prefix. The service deliberately reads no
``ALQUIMIA_*`` / ``BRAIN_*`` runtime variables and no SPIFFE settings: it has
its own configuration surface and its own lifecycle. The one exception is
``ALQUIMIA_OCI_REGISTRY_PREFIX``, read only as a fallback for
``GBMS_REGISTRY_PREFIX`` so a pod sharing the platform's environment publishes
under the same registry base path.

Nested values (the trusted issuer list) are given as JSON, e.g.::

    GBMS_AUTH_ISSUERS='[{"issuer": "https://idp.example.com/realms/acme",
                         "claims": {"roles": ["realm_access.roles"]},
                         "role_scopes": {"brain-reader": ["brains:read", "brains:catalog"],
                                         "brain-editor": ["brains:write", "brains:publish"]}}]'

The scopes this service authorizes on are ``brains:read``, ``brains:catalog``,
``brains:write``, ``brains:publish`` and ``brains:admin``.
"""

from __future__ import annotations

import re
from enum import StrEnum
from functools import lru_cache
from typing import TYPE_CHECKING, Literal

from pydantic import (
    AliasChoices,
    BaseModel,
    Field,
    PrivateAttr,
    SecretStr,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

if TYPE_CHECKING:
    from gaussia_brains_mcp_server.repo import BrainRef

#: JOSE algorithms never accepted, whatever an issuer entry says. ``none`` is
#: unsigned; HS* would need a secret shared with every issuer, which defeats
#: verifying tokens from an issuer this service does not control.
FORBIDDEN_ALGORITHMS = frozenset({"none", "HS256", "HS384", "HS512"})
DEFAULT_ALGORITHMS = ("RS256", "PS256", "ES256", "EdDSA")
#: Keycloak's built-in audience, present in almost every token of a realm.
GENERIC_KEYCLOAK_AUDIENCE = "account"


class UnsignedPolicy(StrEnum):
    """Verification policy for unsigned brain snapshots."""

    WARN = "warn"
    REFUSE = "refuse"
    PERMIT = "permit"


class SignaturePolicy(StrEnum):
    """Cosign publisher-signature policy applied when resolving a manifest."""

    OFF = "off"
    WARN = "warn"
    REQUIRED = "required"


class EmbeddingsMode(StrEnum):
    """Where vector embeddings come from."""

    OPENAI = "openai"
    LOCAL = "local"


class ClaimMapping(BaseModel):
    """Where an issuer puts the claims this service authorizes on.

    Each entry is a dotted path into the token payload (``realm_access.roles``,
    ``resource_access.my-client.roles``). Lists are tried in order and merged,
    so one mapping can serve issuers that use ``scope`` and ones that use ``scp``.
    """

    subject: str = "sub"
    scopes: list[str] = Field(default_factory=lambda: ["scope", "scp"])
    roles: list[str] = Field(default_factory=lambda: ["roles"])
    client_id: list[str] = Field(default_factory=lambda: ["client_id", "azp"])


class TrustedSigner(BaseModel):
    """A keyless (Sigstore/Fulcio) signer whose brains are trusted.

    A brain's signing certificate carries the OIDC issuer that authenticated
    the publisher and the identity it authenticated (an email, or a CI
    workflow URI). Both must match one entry. ``subject`` is an exact match,
    ``subject_regex`` a full-match regular expression; give exactly one.
    """

    issuer: str
    subject: str | None = None
    subject_regex: str | None = None

    @model_validator(mode="after")
    def _exactly_one_subject_form(self) -> TrustedSigner:
        if (self.subject is None) == (self.subject_regex is None):
            raise ValueError("give exactly one of subject or subject_regex")
        if self.subject_regex is not None:
            re.compile(self.subject_regex)
        return self

    def matches(self, issuer: str | None, subject: str | None) -> bool:
        if issuer != self.issuer or not subject:
            return False
        if self.subject is not None:
            return subject == self.subject
        return re.fullmatch(self.subject_regex or "", subject) is not None


class TrustedIssuer(BaseModel):
    """One OAuth 2.0 / OIDC issuer whose JWT access tokens are accepted."""

    issuer: str = Field(
        ..., description="Exact `iss` value (RFC 8414 / OIDC Discovery)."
    )
    #: Accepted `aud` values. Empty means ``[Settings.auth_resource]`` (RFC 8707).
    audiences: list[str] = Field(default_factory=list)
    #: Explicit JWKS URL. Unset means discovered from the issuer's metadata.
    jwks_uri: str | None = None
    algorithms: list[str] = Field(default_factory=lambda: list(DEFAULT_ALGORITHMS))
    #: Required JOSE ``typ`` header, e.g. ``at+jwt`` (RFC 9068). Unset skips the check.
    required_typ: str | None = None
    #: Payload claims that must equal these values exactly. Keycloak marks
    #: access tokens ``"typ": "Bearer"`` (ID tokens say ``"ID"``) in the
    #: payload rather than the JOSE header, so ``{"typ": "Bearer"}`` keeps an
    #: ID token that happens to carry the right audience from being accepted.
    required_claims: dict[str, str] = Field(default_factory=dict)
    claims: ClaimMapping = Field(default_factory=ClaimMapping)
    #: Scopes granted by role, for issuers that express permissions as roles
    #: (Keycloak realm roles, Kubernetes groups) instead of OAuth scopes.
    role_scopes: dict[str, list[str]] = Field(default_factory=dict)

    @field_validator("issuer")
    @classmethod
    def _issuer_is_https_url(cls, value: str) -> str:
        if not value.startswith(("https://", "http://")):
            raise ValueError(f"issuer must be an http(s) URL, got {value!r}")
        return value

    @field_validator("audiences")
    @classmethod
    def _no_generic_audience(cls, value: list[str]) -> list[str]:
        # Same rule as alquimia-runtime's KEYCLOAK_ACCEPTED_AUDIENCES: Keycloak
        # puts `account` in nearly every token of a realm, so accepting it
        # would let any client of the realm call this service.
        if GENERIC_KEYCLOAK_AUDIENCE in value:
            raise ValueError(
                f"audience {GENERIC_KEYCLOAK_AUDIENCE!r} is not accepted: it is in "
                "almost every token of a Keycloak realm. Use a dedicated audience "
                "(e.g. 'alquimia-brains') added by an audience mapper"
            )
        return value

    @field_validator("algorithms")
    @classmethod
    def _no_forbidden_algorithms(cls, value: list[str]) -> list[str]:
        bad = sorted(set(value) & FORBIDDEN_ALGORITHMS)
        if bad:
            raise ValueError(
                f"algorithms {bad} are not accepted; use asymmetric algorithms"
            )
        if not value:
            raise ValueError("algorithms must not be empty")
        return value


class Settings(BaseSettings):
    """Server configuration (environment first, then ``.env``)."""

    model_config = SettingsConfigDict(
        env_prefix="GBMS_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    # ── Server ───────────────────────────────────────────────────────────
    app_name: str = "gaussia-brains-mcp-server"
    log_level: str = "INFO"
    #: One listener serves REST (``/v1``), the RFC 9728 metadata and MCP
    #: (Streamable HTTP under ``mcp_path``), so both share one OAuth resource.
    host: str = "0.0.0.0"
    port: int = 8000
    mcp_path: str = "/mcp"
    mcp_transport: Literal["stdio", "streamable-http"] = "streamable-http"
    #: Brains (``reference:tag``) with a live MCP session manager on this
    #: replica. Past it the least recently used one is shut down, so a
    #: stream of distinct references cannot grow memory without bound.
    mcp_max_brains: int = Field(default=64, ge=1)
    #: Public origin clients reach this service at (``https://brains.example.com``),
    #: used for the MCP links the catalog returns. Unset means the request's
    #: own base URL, which trusts the ``Host`` header and, behind a TLS
    #: terminating proxy, comes out as ``http://``.
    public_base_url: str | None = None
    #: stdio only: the brain the process serves, and the token identifying the caller.
    stdio_brain: str | None = None
    stdio_bearer_token: SecretStr | None = None

    # ── Registry defaults for short brain refs ───────────────────────────
    #: Default registry host (``host[:port]``, no path) used when a brain
    #: reference does not include one (e.g. ``brains/my-brain:latest`` expands
    #: to ``registry.alquimia.ai/brains/my-brain:latest``). A value with a path
    #: is split: the path becomes :attr:`registry_prefix` (unless one is set)
    #: and a startup warning is logged.
    registry_default: str = "registry.alquimia.ai"
    #: Base path under :attr:`registry_default` (``alquimia/production``). It
    #: goes in front of the brain namespace and of short refs, so brains live
    #: at ``<host>/<prefix>/<namespace>/<repo>:<tag>``. Empty keeps the old
    #: layout. Falls back to ``ALQUIMIA_OCI_REGISTRY_PREFIX`` (alquimia-core#350).
    registry_prefix: str = Field(
        default="",
        validation_alias=AliasChoices(
            "GBMS_REGISTRY_PREFIX", "ALQUIMIA_OCI_REGISTRY_PREFIX", "registry_prefix"
        ),
    )
    #: Default publishing namespace for short brain references, relative to
    #: :attr:`registry_prefix` (a value already starting with the prefix is not
    #: prefixed twice).
    registry_namespace_brains: str = "brains"

    #: Path that was split off ``GBMS_REGISTRY_DEFAULT`` (startup warning).
    _registry_default_path: str = PrivateAttr(default="")

    @model_validator(mode="after")
    def _split_registry_default_path(self) -> Settings:
        """Move a path in ``registry_default`` into ``registry_prefix``.

        Several code paths use ``registry_default`` as a bare host, so a value
        like ``host/alquimia/production`` is split into host + prefix. An
        explicitly configured prefix wins over the path.
        """
        self.registry_prefix = self.registry_prefix.strip().strip("/")
        host, sep, path = self.registry_default.strip().rstrip("/").partition("/")
        if sep:
            self.registry_default = host
            self._registry_default_path = path.strip("/")
            if not self.registry_prefix:
                self.registry_prefix = self._registry_default_path
        return self

    def effective_namespace_brains(self) -> str:
        """The brain namespace under the registry base path (``<prefix>/<ns>``)."""
        from gaussia_brains_mcp_server.repo import join_prefix

        return join_prefix(self.registry_prefix, self.registry_namespace_brains)

    def default_brain_source(self) -> str:
        """``<registry_default>/<prefix>/<namespace>``: where short refs land."""
        return (
            f"{self.registry_default.rstrip('/')}/{self.effective_namespace_brains()}"
        )

    def parse_brain_ref(self, ref: str) -> BrainRef:
        """Parse *ref*, expanding short forms with the configured defaults."""
        from gaussia_brains_mcp_server.repo import parse_brain_ref

        return parse_brain_ref(
            ref,
            registry_default=self.registry_default,
            namespace_default=self.registry_namespace_brains,
            registry_prefix=self.registry_prefix,
        )

    def expand_namespace(self, namespace: str) -> str:
        """Expand a short namespace (``brains``) to ``<host>/<prefix>/brains``."""
        from gaussia_brains_mcp_server.repo import expand_namespace

        return expand_namespace(
            namespace,
            registry_default=self.registry_default,
            registry_prefix=self.registry_prefix,
        )

    # ── Discovery (namespace indexes) ────────────────────────────────────
    #: ``registry/namespace`` pairs whose index (``<ns>/index:v1``) is listed.
    catalog_namespaces: list[str] = Field(default_factory=list)
    #: ``registry/namespace`` prefixes brains may be served from. Empty means
    #: ``catalog_namespaces``. Both empty refuses every brain: a headless
    #: server must not pull from any registry a caller happens to name.
    allowed_sources: list[str] = Field(default_factory=list)
    #: Seconds a namespace index listing is reused before the anchor is read
    #: again. Publishing through this server invalidates it at once; ``0``
    #: reads the anchor on every request.
    catalog_index_ttl_seconds: float = Field(default=10.0, ge=0)
    #: Index entries enriched in parallel (legacy manifest reads, signatures).
    catalog_concurrency: int = Field(default=8, ge=1)

    def effective_catalog_namespaces(self) -> list[str]:
        """Return configured catalog namespaces, defaulting to the brain namespace."""
        if self.catalog_namespaces:
            return [s.rstrip("/") for s in self.catalog_namespaces]
        return [self.default_brain_source()]

    def effective_sources(self) -> list[str]:
        sources = self.allowed_sources or self.catalog_namespaces
        if sources:
            return [s.rstrip("/") for s in sources]
        return [self.default_brain_source()]

    def source_allowed(self, reference: str) -> bool:
        """Whether *reference* (``registry/ns/repo``, no tag) is in an allowed source."""
        try:
            expanded = self.parse_brain_ref(reference)
            candidates = {reference, expanded.reference}
        except ValueError:
            candidates = {reference}
        return any(
            candidate == source or candidate.startswith(source + "/")
            for source in self.effective_sources()
            for candidate in candidates
        )

    def expand_brain_ref(self, ref: str) -> str:
        """Expand a short reference using the configured registry defaults."""
        return self.parse_brain_ref(ref).target

    # ── Brain cache ──────────────────────────────────────────────────────
    cache_ttl_seconds: float = Field(default=300.0, ge=0)
    cache_max_brains: int = Field(default=4, ge=1)
    cache_failure_backoff_seconds: float = Field(default=30.0, ge=0)
    cache_failure_backoff_max_seconds: float = Field(default=300.0, ge=0)

    # ── Working store (the write path) ───────────────────────────────────
    #: Directory holding one OCI image layout per brain this service writes
    #: (a persistent volume). Unset makes this replica read-only: every
    #: lifecycle endpoint answers 503 and only MCP and discovery are served.
    store_root: str | None = None
    #: Seconds a write waits for another write to the same brain to finish
    #: before it is refused (``brain_busy``).
    store_lock_timeout_seconds: float = Field(default=30.0, ge=0)
    #: Read handles kept open per brain (one per branch head being browsed).
    store_max_read_handles: int = Field(default=8, ge=1)
    #: Largest evidence upload accepted, in bytes.
    store_max_evidence_bytes: int = Field(default=50 * 1024 * 1024, ge=1)
    #: Largest uploaded OCI layout (tar or tar.gz) accepted for import, in bytes.
    store_max_import_bytes: int = Field(default=2 * 1024 * 1024 * 1024, ge=1)
    #: Finished jobs kept for ``GET /v1/jobs/{id}``, oldest dropped first.
    #: Job records are persisted under ``<store_root>/.jobs`` and survive a restart.
    jobs_max_retained: int = Field(default=500, ge=1)
    #: On shutdown, seconds to wait for jobs already past their point of no
    #: return before they are cancelled (jobs before it are cancelled at once).
    #: Keep it below the pod's ``terminationGracePeriodSeconds``.
    shutdown_grace_seconds: float = Field(default=25.0, ge=0)
    #: Who may write a brain in the working store. ``owners``: its creator and
    #: the writers it lists (``PUT /v1/brains/{ref}/writers``), or a
    #: ``brains:admin`` token. ``open``: any ``brains:write`` holder.
    brain_access: Literal["owners", "open"] = "owners"

    # ── Who a write is attributed to ─────────────────────────────────────
    #: Token claim holding the human's address (lower-cased before use).
    actor_claim: str = "email"
    #: Use the address only when the token also says ``email_verified: true``;
    #: otherwise the actor is ``<namespace>/<sub>``. Ownership is keyed on the
    #: actor, so an unverified address someone typed in would otherwise let
    #: them act as -- and own the brains of -- whoever really has it.
    actor_require_verified_email: bool = True
    #: Namespace for actors whose token carries no usable address: the actor
    #: becomes ``<namespace>/<sub>``. Empty means the issuer's host name.
    actor_namespace: str = ""

    # ── Search engines (shared by MCP and REST) ──────────────────────────
    #: OpenAI-compatible embeddings endpoint (``.../v1``; ``/embeddings`` is
    #: appended). Unset disables the vector index: search then runs on the
    #: structural indices (hash map, B+ tree, inverted, graph). Core registers
    #: no bitmap index either; ``BitmapIndex`` is ported but not registered.
    embeddings_url: str | None = None
    embeddings_model: str | None = None
    embeddings_api_key: SecretStr | None = None
    #: The tag travelling vector layers are compared against, as publishers
    #: write it (``provider/model``, e.g. ``openai/text-embedding-3-small``).
    #: Defaults to ``openai/<embeddings_model>``.
    embeddings_model_tag: str | None = None
    embeddings_timeout_seconds: float = Field(default=30.0, gt=0)
    embeddings_batch_size: int = Field(default=64, ge=1)
    #: Retries after a transport error, 429 or 5xx (0 disables). Backoff is
    #: exponential from ``embeddings_backoff_seconds`` with full jitter, capped
    #: at ``embeddings_backoff_max_seconds``; a ``Retry-After`` is honoured up
    #: to that cap.
    embeddings_max_retries: int = Field(default=3, ge=0, le=10)
    embeddings_backoff_seconds: float = Field(default=0.5, ge=0)
    embeddings_backoff_max_seconds: float = Field(default=8.0, ge=0)
    #: Backend for vector embeddings: ``openai`` (an OpenAI-compatible HTTP
    #: endpoint) or ``local`` (a sentence-transformers model loaded in-process).
    embeddings_mode: EmbeddingsMode = EmbeddingsMode.OPENAI
    #: Device for local embeddings: ``auto`` lets sentence-transformers pick.
    embeddings_device: Literal["cpu", "cuda", "mps", "auto"] = "auto"
    #: Directory for cached model weights. Unset uses the library default.
    embeddings_cache_dir: str | None = None
    #: Torch/OpenMP intra-op threads for local embeddings. Unset leaves the
    #: library default.
    embeddings_local_threads: int | None = Field(default=None, ge=1)
    #: Allow custom model code when loading a local model. Off by default.
    embeddings_trust_remote_code: bool = False
    #: Encode a dummy sentence at startup so the first real query is not slow.
    embeddings_warm_up: bool = True
    #: Characters of a block's text that are indexed.
    index_max_chars: int = Field(default=1_000_000, ge=1)
    #: Characters of a block's named content read for search and display.
    content_max_chars: int = Field(default=8192, ge=1)

    def effective_embeddings_model_tag(self) -> str | None:
        if not self.embeddings_model:
            return None
        if self.embeddings_model_tag:
            return self.embeddings_model_tag
        if self.embeddings_mode is EmbeddingsMode.LOCAL:
            model = self.embeddings_model
            prefix = "sentence-transformers/"
            if model.startswith(prefix):
                return model
            return f"{prefix}{model}"
        if "/" in self.embeddings_model:
            return self.embeddings_model
        return f"openai/{self.embeddings_model}"

    @model_validator(mode="after")
    def _local_embeddings_has_model(self) -> Settings:
        if self.embeddings_mode is EmbeddingsMode.LOCAL and not self.embeddings_model:
            raise ValueError(
                "GBMS_EMBEDDINGS_MODE=local requires GBMS_EMBEDDINGS_MODEL"
            )
        return self

    # ── Snapshot authorship verification (pyboltzmann) ───────────────────
    #: ``warn``, not ``refuse``: brains this service creates are ungoverned
    #: until keyless signing lands (decision D10), and must stay servable.
    verify_unsigned: UnsignedPolicy = UnsignedPolicy.WARN
    required_signatures: int = Field(default=1, ge=1)
    allow_propose_head: bool = False
    #: Actor id the read-only brain handle is opened as. Must be an address or
    #: a namespaced name (pyboltzmann refuses anything else).
    reader_actor_id: str = "gaussia/brains-reader"

    # ── OCI registry (via the `oras` CLI) ────────────────────────────────
    oras_bin: str = "oras"
    oras_timeout_seconds: int = Field(default=120, ge=1)
    oras_insecure: bool = False
    oras_plain_http: bool = False
    #: Docker-style credentials file (``config.json``) passed to oras.
    registry_config: str | None = None
    registry_username: str | None = None
    registry_password: SecretStr | None = None

    # ── Publisher signatures (cosign, feature-flagged) ───────────────────
    #: ``off``: never checked. ``warn``: served, untrusted ones logged.
    #: ``required``: only brains signed by a trusted signer are served.
    signature_policy: SignaturePolicy = SignaturePolicy.OFF
    #: Keyless signers (OIDC issuer + identity) whose brains are trusted.
    trusted_signers: list[TrustedSigner] = Field(default_factory=list)
    #: Optional key-based alternative (path or KMS URI) for non-Sigstore estates.
    cosign_key: str | None = None
    cosign_bin: str = "cosign"

    # ── Authentication: OAuth 2.0 resource server ────────────────────────
    auth_enabled: bool = True
    #: Must be set alongside ``auth_enabled=false``; refuses to start otherwise.
    allow_insecure_dev: bool = False
    #: This service's resource identifier (RFC 8707 / RFC 9728), e.g.
    #: ``https://brains.example.com``. Default audience for every issuer.
    auth_resource: str = "http://localhost:8000"
    auth_issuers: list[TrustedIssuer] = Field(default_factory=list)
    auth_leeway_seconds: int = Field(default=30, ge=0, le=300)
    auth_jwks_cache_ttl_seconds: int = Field(default=600, ge=1)
    #: Minimum interval between JWKS refetches triggered by an unknown ``kid``.
    auth_jwks_min_refresh_seconds: int = Field(default=30, ge=0)
    auth_http_timeout_seconds: float = Field(default=5.0, gt=0)
    #: Optional link advertised as ``resource_documentation`` (RFC 9728).
    auth_resource_documentation: str | None = None

    @model_validator(mode="after")
    def _insecure_dev_is_explicit(self) -> Settings:
        if not self.auth_enabled and not self.allow_insecure_dev:
            raise ValueError(
                "GBMS_AUTH_ENABLED=false requires GBMS_ALLOW_INSECURE_DEV=true; "
                "authentication is never disabled by accident"
            )
        return self

    @model_validator(mode="after")
    def _signature_policy_has_a_verifier(self) -> Settings:
        if self.signature_policy is SignaturePolicy.OFF:
            return self
        if not self.trusted_signers and not self.cosign_key:
            raise ValueError(
                f"GBMS_SIGNATURE_POLICY={self.signature_policy.value} needs "
                "GBMS_TRUSTED_SIGNERS (keyless) or GBMS_COSIGN_KEY; with neither, "
                "no brain could ever be trusted"
            )
        return self

    def fatal_startup_problems(self) -> list[str]:
        """Problems the service must refuse to start with.

        Authentication on with no trusted issuer rejects every token, so the
        service would be up and useless -- almost always an overlay that forgot
        ``GBMS_AUTH_ISSUERS``. ``GBMS_ALLOW_INSECURE_DEV=true`` is the explicit
        opt-out (it downgrades this to a warning). Not a model validator: a
        bare ``Settings()`` is constructed throughout the code and tests.
        """
        problems: list[str] = []
        if self.auth_enabled and not self.auth_issuers and not self.allow_insecure_dev:
            problems.append(
                "GBMS_AUTH_ENABLED=true with an empty GBMS_AUTH_ISSUERS: no token "
                "could ever be accepted. Configure an issuer, or set "
                "GBMS_ALLOW_INSECURE_DEV=true to start anyway"
            )
        return problems

    def raise_for_startup(self) -> None:
        """Raise ``ValueError`` when :meth:`fatal_startup_problems` finds any."""
        problems = self.fatal_startup_problems()
        if problems:
            raise ValueError("; ".join(problems))

    def startup_problems(self) -> list[str]:
        """Configuration that is valid to construct but not to serve with."""
        problems: list[str] = []
        if not self.registry_default:
            problems.append(
                "GBMS_REGISTRY_DEFAULT is empty: short brain refs cannot be expanded"
            )
        if self._registry_default_path:
            used = (
                "used as GBMS_REGISTRY_PREFIX"
                if self.registry_prefix == self._registry_default_path
                else f"ignored: GBMS_REGISTRY_PREFIX={self.registry_prefix!r} is set"
            )
            problems.append(
                f"GBMS_REGISTRY_DEFAULT contains a path ({self._registry_default_path!r}, "
                f"{used}); set it to the bare host {self.registry_default!r} and put the "
                "base path in GBMS_REGISTRY_PREFIX"
            )
        if not self.registry_namespace_brains:
            problems.append(
                "GBMS_REGISTRY_NAMESPACE_BRAINS is empty: the default brain namespace is unknown"
            )
        if self.auth_enabled and not self.auth_issuers:
            problems.append(
                "GBMS_AUTH_ISSUERS is empty: no token could ever be accepted"
            )
        if self.auth_enabled and not self.auth_resource.startswith("https://"):
            problems.append(
                f"GBMS_AUTH_RESOURCE={self.auth_resource!r} is not https; acceptable "
                "only for local development"
            )
        return problems


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
