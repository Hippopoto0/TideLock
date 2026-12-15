"""Per-execution runtime context: cost tracking and budgets.

A single ExecutionContext is threaded through Flow.execute() instead of
being smuggled through globals/contextvar-plus-holder plumbing. The
ContextVar exists only so the public record_cost()/current_cost()
helpers can find the active context from inside user steps.
"""

from __future__ import annotations

import contextvars
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from tidelock.errors import TideLockError

if TYPE_CHECKING:
    from tidelock.capabilities import CapabilityRegistry
    from tidelock.events import Event
    from tidelock.store import Store


@dataclass
class ExecutionContext:
    """Everything one execution needs, passed explicitly to step runners."""

    pid: str
    store: Store
    budget: float | None = None
    replay: bool = False
    pretty: bool = True
    cost_usd: float = 0.0
    state: Any = None  # final shared state, set by Flow._execute
    plugins: dict[str, Any] = field(default_factory=dict)
    capabilities: CapabilityRegistry | None = None
    # Set by the @agent runner while a streamed model call is in flight;
    # models accepting `ctx` may call it with each text delta.
    chunk_sink: Callable[[str], None] | None = None

    def resolve(self, kind: Any, name: str) -> Any:
        """Resolve a registered capability by (kind, name) — see CapabilityRegistry."""
        if self.capabilities is None:
            raise TideLockError(
                f"no capability registry on this execution (looking for {kind}:{name})"
            )
        return self.capabilities.resolve(kind, name)

    def plugin(self, name: str) -> Any:
        """Return the plugin registered as *name* (KeyError-equivalent TideLockError)."""
        try:
            return self.plugins[name]
        except KeyError:
            known = ", ".join(sorted(self.plugins)) or "(none)"
            raise TideLockError(f"no plugin registered as '{name}'; registered: {known}") from None

    def memory(self, name: str = "memory") -> Any:
        """Return a registered memory backend by name (default: "memory")."""
        if self.capabilities is not None and self.capabilities.has("Memory", name):
            return self.capabilities.resolve("Memory", name)
        return self.plugin(name)

    def record_cost(self, amount_usd: float) -> None:
        """Add to this execution's recorded cost (ctx counterpart of record_cost())."""
        self.cost_usd += float(amount_usd)

    def emit(self, event: Event) -> None:
        for plugin in self.plugins.values():
            hook = getattr(plugin, "on_event", None)
            if hook is not None:
                hook(self, event)

    def notify_run_start(self, state: Any) -> None:
        for plugin in self.plugins.values():
            hook = getattr(plugin, "on_run_start", None)
            if hook is not None:
                hook(self, state)

    def before_step(self, node: Any, state: Any) -> None:
        for plugin in self.plugins.values():
            hook = getattr(plugin, "before_step", None)
            if hook is not None:
                hook(self, node, state)

    def after_step(self, node: Any, state: Any, event: Any) -> None:
        for plugin in self.plugins.values():
            hook = getattr(plugin, "after_step", None)
            if hook is not None:
                hook(self, node, state, event)

    def notify_step_failed(self, node: Any, state: Any, event: Any) -> None:
        for plugin in self.plugins.values():
            hook = getattr(plugin, "on_step_failed", None)
            if hook is not None:
                hook(self, node, state, event)

    def failure_decision(self, failure: Any) -> str | None:
        # First non-None on_failure verdict wins.
        for plugin in self.plugins.values():
            hook = getattr(plugin, "on_failure", None)
            if hook is not None:
                decision = hook(self, failure)
                if decision is not None:
                    return str(decision)
        return None

    def notify_run_end(self, run: Any) -> None:
        for plugin in self.plugins.values():
            hook = getattr(plugin, "on_run_end", None)
            if hook is not None:
                hook(self, run)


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
