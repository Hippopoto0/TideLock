"""Testing utilities shipped with TideLock (import as `tidelock.testing`).

The plugin/testing surface mirrors what consumers need to write their own
suites: a scripted fake model, a recording lifecycle plugin, and the
in-memory memory backend. Pair with `Flow.test(...)` / a `RunStore` on a
temporary directory for hermetic pipeline tests.
"""

from __future__ import annotations

from typing import Any

from tidelock.events import Event
from tidelock.memory import InMemoryMemory, SqliteMemory
from tidelock.plugins import Plugin

__all__ = ["FakeModel", "InMemoryMemory", "RecordingPlugin", "SqliteMemory"]


class FakeModel:
    """Scripted `AgentModel`: pops queued responses, records every call.

    Responses are strings or ``{"content": ..., "tool_calls": [...],
    "usage": {...}}`` dicts. With `cycle=True` the queue restarts when
    exhausted (handy for loop-cap tests). With `chunks=[...]`,
    string responses are streamed through `ctx.chunk_sink` before
    returning (exercises `StepOutputPartial` plumbing).
    """

    def __init__(
        self, responses: list[Any], *, cycle: bool = False, chunks: list[str] | None = None
    ) -> None:
        self._responses = list(responses)
        self._cycle = cycle
        self._chunks = chunks
        self.calls: list[dict[str, Any]] = []

    def __call__(
        self, messages: list[dict[str, Any]], tool_schemas: list[dict[str, Any]], ctx: Any = None
    ) -> Any:
        self.calls.append({"messages": list(messages), "tool_schemas": list(tool_schemas)})
        if not self._responses:
            raise AssertionError("FakeModel received more calls than scripted responses")
        response = self._responses.pop(0)
        if self._cycle:
            self._responses.append(response)
        if (
            self._chunks is not None
            and isinstance(response, str)
            and ctx is not None
            and getattr(ctx, "chunk_sink", None) is not None
        ):
            for chunk in self._chunks:
                ctx.chunk_sink(chunk)
        return response


class RecordingPlugin(Plugin):
    """Lifecycle plugin that records every event/hook it observes."""

    def __init__(self, name: str = "recorder") -> None:
        self.name = name
        self.api_version = 1
        self.events: list[Event] = []
        self.hooks: list[tuple[str, str]] = []  # (hook, node-or-pid)

    def on_run_start(self, ctx: Any, _state: Any) -> None:
        self.hooks.append(("on_run_start", ctx.pid))

    def before_step(self, _ctx: Any, node: Any, _state: Any) -> None:
        self.hooks.append(("before_step", node.name))

    def after_step(self, _ctx: Any, node: Any, _state: Any, _event: Any) -> None:
        self.hooks.append(("after_step", node.name))

    def on_step_failed(self, _ctx: Any, node: Any, _state: Any, _event: Any) -> None:
        self.hooks.append(("on_step_failed", node.name))

    def on_run_end(self, _ctx: Any, run: Any) -> None:
        self.hooks.append(("on_run_end", run.pid))

    def on_event(self, _ctx: Any, event: Event) -> None:
        self.events.append(event)
