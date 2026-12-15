"""Capability registry: kind+name keyed providers contributed by plugins.

Plugins `install()` themselves into a Flow's registry — a memory backend
registers under `("memory", name)`, an output format under
`("output_format", name)`, a tool under `("tool", name)`, and so on.
Core code resolves capabilities by kind (usually a Protocol class) plus
name and never learns vendor names. `Flow.use()` validates duplicates
and `api_version`; registrations can be overridden only explicitly.
"""

from __future__ import annotations

from typing import Any

from tidelock.errors import TideLockError


def _kind_name(kind: Any) -> str:
    return kind if isinstance(kind, str) else kind.__name__


class CapabilityRegistry:
    """A kind+name keyed provider registry owned by a Flow."""

    def __init__(self) -> None:
        self._items: dict[tuple[str, str], Any] = {}

    def register(self, kind: Any, name: str, impl: Any, *, override: bool = False) -> Any:
        key = (_kind_name(kind), name)
        if key in self._items and not override:
            raise ValueError(
                f"capability {key[0]}:{key[1]} already registered "
                "(pass override=True to replace it deliberately)"
            )
        self._items[key] = impl
        return impl

    def resolve(self, kind: Any, name: str) -> Any:
        key = (_kind_name(kind), name)
        try:
            return self._items[key]
        except KeyError:
            known = ", ".join(sorted(n for k, n in self._items if k == key[0])) or "(none)"
            raise TideLockError(
                f"no capability registered for {key[0]}:{key[1]}; registered {key[0]}: {known}"
            ) from None

    def get(self, kind: Any, name: str, default: Any = None) -> Any:
        return self._items.get((_kind_name(kind), name), default)

    def has(self, kind: Any, name: str) -> bool:
        return (_kind_name(kind), name) in self._items

    def snapshot(self) -> dict[str, list[str]]:
        """{kind: [names]} — suitable for run metadata (which impls ran)."""
        out: dict[str, list[str]] = {}
        for kind, name in sorted(self._items):
            out.setdefault(kind, []).append(name)
        return out
