"""What one agent connection may read from a brain.

An MCP endpoint serves a whole brain. The client that connects an agent to it
(Studio) narrows it per agent through the endpoint's query string::

    /mcp/<brain-ref>?modules=semantic,procedural&k=5&about=<when to use it>

* ``modules`` -- the memory modules the agent may search and read. Comma
  separated or repeated. Absent = every module the brain holds.
* ``k`` -- results per search. The default when the model gives no ``limit``,
  and the ceiling when it gives one.
* ``about`` -- when the agent should use this brain. Leads the search tool's
  description and the server instructions, which is what the model reads to
  decide when to search.

The view is enforced here, not trusted to the model: a search is confined to
the view's modules and capped at ``k``, and reading a block outside them is
refused. It narrows what the brain already grants; it can never widen it.

A view travels in the URL because that is the one part of an MCP connection
every client passes along unchanged -- the platform registers the URL as the
tool's connection and gives the model nothing else from the agent's spec.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from urllib.parse import parse_qs

from boltzmann import MemoryType

#: Same ceiling as ``search.MAX_LIMIT`` (not imported: search -> guidance -> view).
MAX_LIMIT = 100
#: Upper bound on ``about``; matches the platform's tool description limit.
MAX_ABOUT_LENGTH = 3000

_KNOWN = {"modules", "k", "about"}


class ViewError(ValueError):
    """The query string does not describe a valid view."""


@dataclass(frozen=True)
class AgentView:
    """The part of a brain one MCP connection may use."""

    modules: frozenset[MemoryType] | None = None
    k: int | None = None
    about: str | None = None

    @property
    def is_default(self) -> bool:
        return self.modules is None and self.k is None and not self.about

    def key(self) -> str:
        """A stable, short identity for this view ("" for the default view)."""
        if self.is_default:
            return ""
        canonical = "|".join(
            [
                ",".join(sorted(mt.value for mt in self.modules))
                if self.modules is not None
                else "*",
                str(self.k or ""),
                self.about or "",
            ]
        )
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    def visible_modules(self, installed: Iterable[MemoryType]) -> list[MemoryType]:
        """The brain's modules this view may reach, in the brain's order."""
        return [mt for mt in installed if self.allows(mt)]

    def allows(self, memory_type: MemoryType) -> bool:
        return self.modules is None or memory_type in self.modules

    def effective_limit(self, requested: int | None) -> int:
        """The search limit: the model's, capped at ``k``; ``k`` when it gave none."""
        if requested is None:
            return self.k or 10
        return min(requested, self.k) if self.k else requested

    @classmethod
    def parse(cls, query_string: bytes | str) -> AgentView:
        raw = (
            query_string.decode("latin-1")
            if isinstance(query_string, bytes)
            else query_string
        )
        params = parse_qs(raw, keep_blank_values=True)
        # Unknown parameters are ignored so a newer client keeps working with
        # this server; known ones are validated strictly.
        params = {k: v for k, v in params.items() if k in _KNOWN}

        modules: frozenset[MemoryType] | None = None
        if "modules" in params:
            values = [
                part.strip().lower()
                for value in params["modules"]
                for part in value.split(",")
                if part.strip()
            ]
            if not values:
                raise ViewError("modules is empty; omit it to allow every module")
            try:
                modules = frozenset(MemoryType(v) for v in values)
            except ValueError as exc:
                raise ViewError(f"invalid module in modules: {exc}") from exc

        k: int | None = None
        if "k" in params:
            if len(params["k"]) != 1:
                raise ViewError("k is given more than once")
            try:
                k = int(params["k"][0])
            except ValueError as exc:
                raise ViewError("k must be an integer") from exc
            if not 1 <= k <= MAX_LIMIT:
                raise ViewError(f"k must be between 1 and {MAX_LIMIT}")

        about: str | None = None
        if "about" in params:
            if len(params["about"]) != 1:
                raise ViewError("about is given more than once")
            about = params["about"][0].strip() or None
            if about and len(about) > MAX_ABOUT_LENGTH:
                raise ViewError(f"about is longer than {MAX_ABOUT_LENGTH} characters")

        return cls(modules=modules, k=k, about=about)


DEFAULT_VIEW = AgentView()
