"""Observability plugins: structured logging and OpenTelemetry tracing.

Both consume the plugin event/hook surface — no core changes and no
required dependencies (OTel needs the `tidelock[otel]` extra, which
pulls only `opentelemetry-api`; you supply the SDK/exporter).
"""

from __future__ import annotations

import dataclasses
import json
import logging
from typing import Any

from tidelock.events import Event, StepOutputPartial, ToolCalled, ToolResult
from tidelock.plugins import Plugin


class LoggingPlugin(Plugin):
    """One-line JSON log record per lifecycle event (stdlib logging).

    `StepOutputPartial` events log at DEBUG and are skipped unless
    `partials=True` (they can be very chatty).
    """

    name = "logging"
    api_version = 1

    def __init__(
        self,
        level: int = logging.INFO,
        *,
        partials: bool = False,
        logger_name: str = "tidelock",
    ) -> None:
        self._level = level
        self._partials = partials
        self._logger = logging.getLogger(logger_name)

    def on_event(self, _ctx: Any, event: Event) -> None:
        if isinstance(event, StepOutputPartial):
            if not self._partials:
                return
            level = logging.DEBUG
        else:
            level = self._level
        payload: dict[str, Any] = {"event": type(event).__name__}
        payload.update(dataclasses.asdict(event))
        self._logger.log(level, json.dumps(payload, default=str))


class OtelPlugin(Plugin):
    """OpenTelemetry spans: run → step → tool, from hooks + events.

    Attributes use the `tidelock.*` namespace. A custom `tracer`
    may be injected (tests do this with a fake; production uses
    `opentelemetry.trace.get_tracer("tidelock")`).
    """

    name = "otel"
    api_version = 1

    def __init__(self, tracer: Any = None) -> None:
        if tracer is None:
            try:
                from opentelemetry import trace
            except ImportError as exc:
                raise ImportError(
                    "OtelPlugin needs the OpenTelemetry API: pip install 'tidelock[otel]'"
                ) from exc
            tracer = trace.get_tracer("tidelock")
        self._tracer = tracer
        self._run_spans: dict[str, Any] = {}
        self._step_spans: dict[str, Any] = {}
        self._tool_spans: dict[tuple[str, str], Any] = {}

    @staticmethod
    def _parent_context(span: Any) -> Any:
        if span is None:
            return None
        get_context = getattr(span, "get_context", None) or getattr(span, "get_ctx", None)
        return get_context() if callable(get_context) else None

    @staticmethod
    def _set(span: Any, **attrs: Any) -> None:
        for key, value in attrs.items():
            if value is not None:
                span.set_attribute(key, value)

    def on_run_start(self, ctx: Any, _state: Any) -> None:
        span = self._tracer.start_span(f"run {ctx.pid}")
        self._set(span, **{"tidelock.pid": ctx.pid})
        self._run_spans[ctx.pid] = span

    def on_run_end(self, ctx: Any, run: Any) -> None:
        span = self._run_spans.pop(ctx.pid, None)
        if span is not None:
            self._set(span, **{"tidelock.status": getattr(run, "status", None)})
            span.end()

    def before_step(self, ctx: Any, node: Any, _state: Any) -> None:
        parent = self._run_spans.get(ctx.pid)
        span = self._tracer.start_span(f"step {node.name}", context=self._parent_context(parent))
        self._set(span, **{"tidelock.pid": ctx.pid, "tidelock.node": node.name})
        self._step_spans[node.name] = span

    def after_step(self, _ctx: Any, node: Any, _state: Any, event: Any) -> None:
        span = self._step_spans.pop(node.name, None)
        if span is not None:
            self._set(
                span,
                **{
                    "tidelock.duration_s": getattr(event, "duration_s", None),
                    "tidelock.cost_delta_usd": getattr(event, "cost_delta_usd", None),
                },
            )
            span.end()

    def on_step_failed(self, _ctx: Any, node: Any, _state: Any, _event: Any) -> None:
        span = self._step_spans.pop(node.name, None)
        if span is not None:
            self._set(span, **{"tidelock.error": True})
            span.end()

    def on_event(self, _ctx: Any, event: Event) -> None:
        if isinstance(event, ToolCalled):
            parent = self._step_spans.get(event.node)
            span = self._tracer.start_span(
                f"tool {event.tool}", context=self._parent_context(parent)
            )
            self._set(
                span,
                **{
                    "tidelock.pid": event.pid,
                    "tidelock.node": event.node,
                    "tidelock.tool": event.tool,
                },
            )
            self._tool_spans[(event.node, event.tool)] = span
        elif isinstance(event, ToolResult):
            span = self._tool_spans.pop((event.node, event.tool), None)
            if span is not None:
                self._set(span, **{"tidelock.ok": event.ok})
                span.end()
