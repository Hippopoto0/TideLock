"""Per-execution runtime context: cost tracking and budgets.

A single ExecutionContext is threaded through Flow.execute() instead of
being smuggled through globals/contextvar-plus-holder plumbing. The
ContextVar exists only so the public record_cost()/current_cost()
helpers can find the active context from inside user steps.
"""

from __future__ import annotations

import contextvars
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from tidelock.store import RunStore


@dataclass
class ExecutionContext:
    """Everything one execution needs, passed explicitly to step runners."""

    pid: str
    store: RunStore
    budget: float | None = None
    replay: bool = False
    pretty: bool = True
    cost_usd: float = 0.0
    state: Any = None  # final shared state, set by Flow._execute


_current: contextvars.ContextVar[ExecutionContext | None] = contextvars.ContextVar(
    "tidelock_execution_context", default=None
)


def record_cost(amount_usd: float) -> None:
    """Add to the current run's recorded cost. Call from inside any step.

    TideLock cannot know what your API calls cost unless you (or an @agent
    model callable returning usage) tell it. Recorded cost is what --budget
    checks; unrecorded spend is invisible, by design rather than by magic.
    Outside an execution this is a no-op.
    """
    ctx = _current.get()
    if ctx is not None:
        ctx.cost_usd += float(amount_usd)


def current_cost() -> float:
    """Return the cost recorded so far in the current execution (0 outside one)."""
    ctx = _current.get()
    return ctx.cost_usd if ctx is not None else 0.0


def _parse_budget(budget: float | str | None) -> float | None:
    """Parse a budget given as ``5``, ``5.0`` or ``"$5"`` into float USD."""
    if budget is None:
        return None
    if isinstance(budget, str):
        return float(budget.strip().lstrip("$").replace(",", ""))
    return float(budget)
