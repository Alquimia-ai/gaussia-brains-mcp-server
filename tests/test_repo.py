"""Tests for short brain reference expansion."""

from __future__ import annotations

import pytest

from gaussia_brains_mcp_server.repo import (
    BrainRef,
    expand_brain_ref,
    expand_namespace,
    join_prefix,
    parse_brain_ref,
)


def test_parse_short_brain_ref() -> None:
    ref = parse_brain_ref("brains/my-brain:latest")
    assert ref == BrainRef(
        registry="registry.alquimia.ai",
        namespace="brains",
        name="my-brain",
        tag="latest",
    )
    assert ref.reference == "registry.alquimia.ai/brains/my-brain"
    assert ref.target == "registry.alquimia.ai/brains/my-brain:latest"


def test_parse_bare_name_uses_default_namespace() -> None:
    ref = parse_brain_ref("my-brain")
    assert ref.namespace == "brains"
    assert ref.name == "my-brain"
    assert ref.tag == "latest"


def test_parse_full_reference_unchanged() -> None:
    ref = parse_brain_ref("registry.example.com/acme/handbook:main")
    assert ref == BrainRef(
        registry="registry.example.com",
        namespace="acme",
        name="handbook",
        tag="main",
    )


def test_parse_with_digest() -> None:
    digest = "sha256:" + "a" * 64
    ref = parse_brain_ref(f"brains/my-brain@{digest}")
    assert ref.digest == digest
    assert ref.tag == "latest"
    assert ref.target == f"registry.alquimia.ai/brains/my-brain@{digest}"


def test_parse_registry_without_namespace() -> None:
    ref = parse_brain_ref("registry.example.com/my-brain:v1")
    assert ref.registry == "registry.example.com"
    assert ref.namespace == "brains"
    assert ref.name == "my-brain"


def test_expand_brain_ref_string() -> None:
    assert (
        expand_brain_ref("brains/my-brain:latest")
        == "registry.alquimia.ai/brains/my-brain:latest"
    )


def test_expand_brain_ref_with_custom_defaults() -> None:
    assert (
        expand_brain_ref(
            "my-brain:v2",
            registry_default="ghcr.io",
            namespace_default="knowledge",
        )
        == "ghcr.io/knowledge/my-brain:v2"
    )


def test_expand_namespace_short_form() -> None:
    assert expand_namespace("brains") == "registry.alquimia.ai/brains"


def test_expand_namespace_full_form_unchanged() -> None:
    assert expand_namespace("registry.example.com/acme") == "registry.example.com/acme"


def test_invalid_reference_raises() -> None:
    with pytest.raises(ValueError):
        parse_brain_ref("")
    with pytest.raises(ValueError):
        parse_brain_ref("brains/name@notadigest")


# ── Registry base path prefix (GBMS_REGISTRY_PREFIX, issue #9) ─────────────

PREFIX = "alquimia/production"


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("my-brain", "registry.alquimia.ai/alquimia/production/brain/my-brain:latest"),
        ("my-brain:v1", "registry.alquimia.ai/alquimia/production/brain/my-brain:v1"),
        ("brain/x", "registry.alquimia.ai/alquimia/production/brain/x:latest"),
        ("other/x:v2", "registry.alquimia.ai/alquimia/production/other/x:v2"),
        # Already written with the base path: not prefixed twice.
        (
            "alquimia/production/brain/x",
            "registry.alquimia.ai/alquimia/production/brain/x:latest",
        ),
        # Default host without a namespace: default namespace under the prefix.
        (
            "registry.alquimia.ai/x",
            "registry.alquimia.ai/alquimia/production/brain/x:latest",
        ),
        # Full refs and other hosts are left alone.
        (
            "registry.alquimia.ai/alquimia/production/brain/x:v1",
            "registry.alquimia.ai/alquimia/production/brain/x:v1",
        ),
        ("ghcr.io/acme/x:v1", "ghcr.io/acme/x:v1"),
        ("ghcr.io/x", "ghcr.io/brain/x:latest"),
    ],
)
def test_expand_short_refs_with_prefix(ref: str, expected: str) -> None:
    assert (
        expand_brain_ref(ref, namespace_default="brain", registry_prefix=PREFIX)
        == expected
    )


def test_prefix_does_not_double_a_prefixed_namespace_default() -> None:
    ref = parse_brain_ref(
        "x", namespace_default="alquimia/production/brain", registry_prefix=PREFIX
    )
    assert ref.namespace == "alquimia/production/brain"


@pytest.mark.parametrize(
    "ref",
    ["my-brain", "brain/x:v1", "registry.alquimia.ai/x", "a/b/c/d", "ghcr.io/acme/x"],
)
def test_empty_prefix_is_unchanged(ref: str) -> None:
    assert expand_brain_ref(ref, registry_prefix="") == expand_brain_ref(ref)


def test_expand_namespace_with_prefix() -> None:
    assert (
        expand_namespace("brain", registry_prefix=PREFIX)
        == "registry.alquimia.ai/alquimia/production/brain"
    )
    assert (
        expand_namespace("alquimia/production/brain", registry_prefix=PREFIX)
        == "registry.alquimia.ai/alquimia/production/brain"
    )
    assert expand_namespace("ghcr.io/acme", registry_prefix=PREFIX) == "ghcr.io/acme"


@pytest.mark.parametrize(
    ("prefix", "namespace", "expected"),
    [
        ("", "brains", "brains"),
        ("alquimia/production", "brain", "alquimia/production/brain"),
        ("/alquimia/production/", "/brain/", "alquimia/production/brain"),
        (
            "alquimia/production",
            "alquimia/production/brain",
            "alquimia/production/brain",
        ),
        ("alquimia/production", "alquimia/production", "alquimia/production"),
        # A shared leading segment is not the prefix.
        (
            "alquimia/prod",
            "alquimia/production/brain",
            "alquimia/prod/alquimia/production/brain",
        ),
    ],
)
def test_join_prefix(prefix: str, namespace: str, expected: str) -> None:
    assert join_prefix(prefix, namespace) == expected
