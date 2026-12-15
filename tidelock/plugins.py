"""Plugin contracts: the `Plugin` base, provider protocols, discovery.

Plugins are ordinary objects registered explicitly with `Flow.use(...)`
or the `plugins=[...]` constructor argument. Three provider roles are
structural protocols (see `Memory` in tidelock.memory, `AgentModel`
here, and `Store` in tidelock.store); lifecycle plugins subclass or
duck-type `Plugin`. Installed packages may also advertise factories via
the `tidelock.plugins` entry-point group — discovery only *lists* them,
registration stays explicit.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib import metadata as importlib_metadata
from typing import Any, Protocol, runtime_checkable


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass
class MemoryRecord:
    """One remembered item: text plus free-form attribution metadata."""

    text: str
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=_utcnow)
    id: str = ""

    def __post_init__(self) -> None:
        if not self.id:
            import uuid

            self.id = uuid.uuid4().hex

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "text": self.text,
            "metadata": self.metadata,
            "created_at": self.created_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> MemoryRecord:
        created = data.get("created_at")
        return cls(
            text=data["text"],
            metadata=dict(data.get("metadata") or {}),
            created_at=datetime.fromisoformat(created) if isinstance(created, str) else _utcnow(),
            id=str(data.get("id") or ""),
        )


@runtime_checkable
class OutputFormat(Protocol):
    """How an @agent step turns raw model text into its stored value.

    Core knows this generic slot only; concrete formats (A2UI, JSON
    mode, Pydantic structured output) live in plugins. `prompt_snippet`
    may return "" and `parse` may return the text unchanged (identity).
    Both may be sync or async implementations at runtime.
    """

    name: str

    def prompt_snippet(self, ctx: Any) -> str: ...

    def parse(self, text: str, ctx: Any) -> Any: ...

    def open_stream(self, _ctx: Any) -> Any:  # noqa: ARG002 - protocol default
        """Open an incremental parser for one model call, or return None.

        When a format returns a `StreamParser`, the runner feeds it each
        text chunk the model emits (models stream chunks by accepting a
        `ctx` argument and calling `ctx.chunk_sink(delta)`) and emits
        every yielded value as a `StepOutputPartial` event. `feed`/
        `finish` must be sync; the final `parse` of the complete text
        remains authoritative.
        """
        return None


@runtime_checkable
class StreamParser(Protocol):
    """Incremental parser over one in-progress model response."""

    def feed(self, chunk: str) -> Iterable[Any]:
        """Consume one text delta; return partial values (maybe empty)."""
        ...

    def finish(self) -> Iterable[Any]:
        """Flush held-back partials at end of response (maybe empty)."""
        ...


@runtime_checkable
class AgentModel(Protocol):
    """The model interface `@agent` drives.

    Any callable ``model(messages, tool_schemas)`` (sync or async)
    satisfies this structurally; provider adapters should return either a
    string or ``{"content": str, "tool_calls": [...], "usage": {...}}``.
    """

    def __call__(
        self, messages: list[dict[str, Any]], tool_schemas: list[dict[str, Any]]
    ) -> Any: ...


class Plugin:
    """Base class for lifecycle plugins. Subclass or duck-type it.

    Hooks are optional no-ops here; override what you need. `api_version`
    is checked by `Flow.use` — bump when hook signatures break.
    Override `install(registry)` to contribute capabilities (memory
    backends, output formats, tools, …) to a Flow's CapabilityRegistry.
    """

    name: str = "plugin"
    api_version: int = 1

    def install(self, _registry: Any) -> None:
        return None

    def on_run_start(self, _ctx: Any, _state: Any) -> None:
        return None

    def before_step(self, _ctx: Any, _node: Any, _state: Any) -> None:
        return None

    def after_step(self, _ctx: Any, _node: Any, _state: Any, _event: Any) -> None:
        return None

    def on_step_failed(self, _ctx: Any, _node: Any, _state: Any, _event: Any) -> None:
        return None

    def on_failure(self, _ctx: Any, _failure: Any) -> str | None:
        """Interactive mode only: return "retry" | "edit" | "quit" to decide."""
        return None

    def on_run_end(self, _ctx: Any, _run: Any) -> None:
        return None

    def on_event(self, _ctx: Any, _event: Any) -> None:
        return None


def plugin_name(plugin: Any) -> str:
    return str(getattr(plugin, "name", None) or type(plugin).__name__)


def discover_plugins(entry_points: Any = None) -> list[Any]:
    """Load plugin factories advertised under the `tidelock.plugins` group.

    Each entry point should resolve to a zero-arg factory returning a
    plugin (or list of plugins), or directly to a plugin instance.
    Discovery never registers anything with a Flow — pass the results to
    `.use(...)` explicitly.
    """
    eps = entry_points
    if eps is None:
        try:
            eps = importlib_metadata.entry_points(group="tidelock.plugins")
        except TypeError:  # older importlib.metadata without group= kwarg
            eps = [e for e in importlib_metadata.entry_points().get("tidelock.plugins", [])]
    plugins: list[Any] = []
    for ep in eps or []:
        loaded = ep.load()
        produced = loaded() if callable(loaded) and not isinstance(loaded, Plugin) else loaded
        if isinstance(produced, (list, tuple)):
            plugins.extend(produced)
        elif produced is not None:
            plugins.append(produced)
    return plugins


def available_plugins(entry_points: Any = None) -> list[str]:
    """Names of discoverable plugins without loading them."""
    eps = entry_points
    if eps is None:
        try:
            eps = importlib_metadata.entry_points(group="tidelock.plugins")
        except TypeError:
            eps = importlib_metadata.entry_points().get("tidelock.plugins", [])
    return [ep.name for ep in eps or []]
