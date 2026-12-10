"""Registry base path prefix in Settings (GBMS_REGISTRY_PREFIX, issue #9).

With a prefix, brains live at ``<host>/<prefix>/<namespace>/<repo>:<tag>``: the
default catalog, the allow-list and short-ref expansion all move under it. An
empty prefix keeps the old layout.
"""

from __future__ import annotations

import pytest

from gaussia_brains_mcp_server.config import Settings

HOST = "oras-registry.example.com:5000"
PREFIX = "alquimia/production"
SOURCE = f"{HOST}/{PREFIX}/brain"


def prefixed(**kwargs: object) -> Settings:
    return Settings(
        _env_file=None,
        registry_default=HOST,
        registry_prefix=PREFIX,
        registry_namespace_brains="brain",
        **kwargs,
    )


def test_defaults_without_prefix_are_unchanged() -> None:
    s = Settings(_env_file=None)
    assert s.registry_prefix == ""
    assert s.effective_namespace_brains() == "brains"
    assert s.effective_catalog_namespaces() == ["registry.alquimia.ai/brains"]
    assert s.effective_sources() == ["registry.alquimia.ai/brains"]
    assert s.expand_brain_ref("brains/x") == "registry.alquimia.ai/brains/x:latest"
    assert not any("GBMS_REGISTRY_DEFAULT" in p for p in s.startup_problems())


def test_prefix_moves_catalog_and_sources_under_the_base_path() -> None:
    s = prefixed()
    assert s.effective_namespace_brains() == f"{PREFIX}/brain"
    assert s.effective_catalog_namespaces() == [SOURCE]
    assert s.effective_sources() == [SOURCE]
    assert s.expand_namespace("brain") == SOURCE


def test_short_refs_expand_under_the_prefix() -> None:
    s = prefixed()
    assert s.expand_brain_ref("x") == f"{SOURCE}/x:latest"
    assert s.expand_brain_ref("brain/x:v1") == f"{SOURCE}/x:v1"
    assert s.expand_brain_ref(f"{PREFIX}/brain/x") == f"{SOURCE}/x:latest"
    assert s.expand_brain_ref(f"{SOURCE}/x:v1") == f"{SOURCE}/x:v1"


def test_allow_list_matches_short_and_full_refs_under_the_prefix() -> None:
    s = prefixed()
    assert s.source_allowed("brain/x")
    assert s.source_allowed("x")
    assert s.source_allowed(f"{SOURCE}/x")
    # Same host, outside the base path: refused.
    assert not s.source_allowed(f"{HOST}/brain/x")
    assert not s.source_allowed(f"{HOST}/{PREFIX}/brainx/x")
    assert not s.source_allowed("evil.example.com/alquimia/production/brain/x")


def test_namespace_already_prefixed_is_not_prefixed_twice() -> None:
    s = Settings(
        _env_file=None,
        registry_default=HOST,
        registry_prefix=PREFIX,
        registry_namespace_brains=f"{PREFIX}/brain",
    )
    assert s.effective_catalog_namespaces() == [SOURCE]
    assert s.expand_brain_ref("x") == f"{SOURCE}/x:latest"


def test_explicit_catalog_namespaces_are_kept() -> None:
    s = prefixed(catalog_namespaces=["registry.alquimia.ai/brains"])
    assert s.effective_catalog_namespaces() == ["registry.alquimia.ai/brains"]
    assert s.effective_sources() == ["registry.alquimia.ai/brains"]


def test_gbms_env_var(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GBMS_REGISTRY_PREFIX", "/alquimia/production/")
    assert Settings(_env_file=None).registry_prefix == PREFIX


def test_falls_back_to_alquimia_oci_registry_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALQUIMIA_OCI_REGISTRY_PREFIX", PREFIX)
    assert Settings(_env_file=None).registry_prefix == PREFIX


def test_gbms_prefix_wins_over_alquimia_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALQUIMIA_OCI_REGISTRY_PREFIX", "other/base")
    monkeypatch.setenv("GBMS_REGISTRY_PREFIX", PREFIX)
    assert Settings(_env_file=None).registry_prefix == PREFIX


def test_path_in_registry_default_is_split_into_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GBMS_REGISTRY_DEFAULT", f"{HOST}/{PREFIX}/")
    monkeypatch.setenv("GBMS_REGISTRY_NAMESPACE_BRAINS", "brain")
    s = Settings(_env_file=None)
    assert s.registry_default == HOST
    assert s.registry_prefix == PREFIX
    assert s.effective_catalog_namespaces() == [SOURCE]
    assert s.expand_brain_ref("brain/x") == f"{SOURCE}/x:latest"
    [warning] = [p for p in s.startup_problems() if "GBMS_REGISTRY_DEFAULT" in p]
    assert "used as GBMS_REGISTRY_PREFIX" in warning


def test_explicit_prefix_wins_over_path_in_registry_default() -> None:
    s = Settings(
        _env_file=None, registry_default=f"{HOST}/legacy/path", registry_prefix=PREFIX
    )
    assert s.registry_default == HOST
    assert s.registry_prefix == PREFIX
    [warning] = [p for p in s.startup_problems() if "GBMS_REGISTRY_DEFAULT" in p]
    assert "ignored" in warning
