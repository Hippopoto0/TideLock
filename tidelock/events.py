"""Lifecycle events emitted during a run, delivered to plugins."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RunStarted:
    pid: str


@dataclass(frozen=True)
class RunCompleted:
    pid: str
    status: str
    cost_usd: float = 0.0
    duration_s: float | None = None
    failed_node: str | None = None


@dataclass(frozen=True)
class StepStarted:
    pid: str
    node: str


@dataclass(frozen=True)
class StepSkipped:
    pid: str
    node: str


@dataclass(frozen=True)
class StepCompleted:
    pid: str
    node: str
    duration_s: float = 0.0
    cached: bool = False
    cost_delta_usd: float = 0.0


@dataclass(frozen=True)
class StepFailed:
    pid: str
    node: str
    error_type: str = ""
    error_message: str = ""


@dataclass(frozen=True)
class ToolCalled:
    pid: str
    node: str
    tool: str


@dataclass(frozen=True, eq=False)
class StepOutputPartial:
    """An incremental parse of a step's in-progress model output.

    Emitted while the model is still generating when the step's output
    format supports streaming parses (see `StreamParser`); `value` is
    one partial in the format's own terms (e.g. a batch of A2UI wire
    messages). Transports can forward these to re-render live UI.
    """

    pid: str
    node: str
    value: Any


@dataclass(frozen=True)
class ToolResult:
    pid: str
    node: str
    tool: str
    ok: bool = True


Event = (
    RunStarted
    | RunCompleted
    | StepStarted
    | StepSkipped
    | StepCompleted
    | StepFailed
    | ToolCalled
    | ToolResult
    | StepOutputPartial
)
