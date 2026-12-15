"""Testing utilities shipped with TideLock (import as `tidelock.testing`).

The plugin/testing surface mirrors what consumers need to write their own
suites: a scripted fake model, a recording lifecycle plugin, and the
in-memory memory backend. Pair with `Flow.test(...)` / a `RunStore` on a
temporary directory for hermetic pipeline tests.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from tidelock.events import Event
from tidelock.memory import InMemoryMemory, SqliteMemory
from tidelock.plugins import Plugin
from tidelock.store import RunStore

__all__ = [
    "EvalCase",
    "EvalReport",
    "EvalResult",
    "FakeModel",
    "InMemoryMemory",
    "RecordingPlugin",
    "SqliteMemory",
    "run_evals",
]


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


@dataclass
class EvalCase:
    """One eval case: kwargs for `flow.run(...)` plus expectations.

    `expect` is either a dict of state-field → expected value (or a
    predicate `value -> bool | str`), or a whole-state predicate
    `state -> bool | str` (return a string to describe the failure).
    """

    name: str
    inputs: dict[str, Any]
    expect: Any


@dataclass
class EvalResult:
    name: str
    passed: bool
    run_id: str | None = None
    failures: list[str] = field(default_factory=list)


@dataclass
class EvalReport:
    results: list[EvalResult]

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def passed_count(self) -> int:
        return sum(1 for r in self.results if r.passed)

    @property
    def failed_count(self) -> int:
        return self.total - self.passed_count

    @property
    def passed(self) -> bool:
        return self.failed_count == 0

    def summary(self) -> str:
        lines = []
        for r in self.results:
            if r.passed:
                lines.append(f"PASS {r.name}")
            else:
                lines.append(f"FAIL {r.name}: " + "; ".join(r.failures))
        lines.append(f"{self.passed_count}/{self.total} passed")
        return "\n".join(lines)

    def assert_all(self) -> EvalReport:
        """Raise AssertionError with the failure summary unless all pass."""
        if not self.passed:
            raise AssertionError(self.summary())
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "total": self.total,
            "results": [
                {
                    "name": r.name,
                    "passed": r.passed,
                    "run_id": r.run_id,
                    "failures": list(r.failures),
                }
                for r in self.results
            ],
        }


def _check_expectation(failures: list[str], label: str, expected: Any, actual: Any) -> None:
    if callable(expected):
        verdict = expected(actual)
        if verdict is not True:
            detail = verdict if isinstance(verdict, str) else f"predicate failed (got {actual!r})"
            failures.append(f"{label}: {detail}")
    elif actual != expected:
        failures.append(f"{label}: expected {expected!r}, got {actual!r}")


def run_evals(flow: Any, cases: list[EvalCase], *, runs_dir: Any = None) -> EvalReport:
    """Run `flow` once per case and check state expectations.

    With `runs_dir`, eval runs use a temporary `RunStore` there
    (the flow's own store is restored afterwards) so evals stay
    hermetic. A case whose run raises/fails is reported as a failure,
    never propagated.
    """
    previous_store = flow.store
    if runs_dir is not None:
        flow.store = RunStore(str(runs_dir))
    results: list[EvalResult] = []
    try:
        for case in cases:
            failures: list[str] = []
            run_id: str | None = None
            try:
                result = flow.run(**case.inputs)
                run_id = getattr(result, "pid", None)
                if getattr(result, "status", None) != "completed":
                    failures.append(f"run status: expected 'completed', got {result.status!r}")
                else:
                    state = result.state
                    if callable(case.expect):
                        verdict = case.expect(state)
                        if verdict is not True:
                            failures.append(
                                verdict if isinstance(verdict, str) else "state predicate failed"
                            )
                    else:
                        for field_name, expected in dict(case.expect).items():
                            _check_expectation(
                                failures,
                                f"field {field_name!r}",
                                expected,
                                getattr(state, field_name, None),
                            )
            except Exception as exc:
                failures.append(f"raised {type(exc).__name__}: {exc}")
            results.append(
                EvalResult(name=case.name, passed=not failures, run_id=run_id, failures=failures)
            )
    finally:
        if runs_dir is not None:
            flow.store = previous_store
    return EvalReport(results=results)
