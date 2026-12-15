"""Flow execution: building the graph, running it, and Run handles."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import os
import sys
import tempfile
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, TypeVar

import questionary
import typer
from pydantic import BaseModel

from tidelock.capabilities import CapabilityRegistry
from tidelock.display import diff_runs, show_run
from tidelock.editing import edit_checkpoint_state
from tidelock.errors import BudgetExceeded, StepFailure, TideLockError
from tidelock.events import (
    RunCompleted,
    RunStarted,
    StepCompleted,
    StepFailed,
    StepSkipped,
    StepStarted,
)
from tidelock.graph import Edge, MapNode, Node, SplitEdge, _Chain, _resolve_label
from tidelock.plugins import plugin_name
from tidelock.registry import register_flow_instance
from tidelock.runtime import ExecutionContext, _parse_budget
from tidelock.runtime import _current as _current_ctx
from tidelock.steps import _check_contracts, _check_writes, _is_empty
from tidelock.store import DEFAULT_RUNS_DIR, RunStore, _new_pid, _validate_pid

T = TypeVar("T")


def _ordered_node_names(
    start: Node,
    transitions: dict[Node, dict[str, Node]],
    splits: dict[Node, list[Node]],
) -> list[str]:
    """BFS traversal from *start* returning node names in execution order."""
    order: list[str] = []
    seen: set[str] = set()
    queue = [start]
    while queue:
        node = queue.pop(0)
        if node.name in seen:
            continue
        seen.add(node.name)
        order.append(node.name)
        queue.extend(splits.get(node, []))
        node_transitions = transitions.get(node, {})
        for action in sorted(node_transitions):
            queue.append(node_transitions[action])
    return order


def _flow_fingerprint(flow: Flow) -> str:
    """Hash graph shape + state schema + step sources (warn-on-resume, not a lock)."""
    try:
        schema = flow.state_cls.model_json_schema()
    except Exception:
        schema = {}
    parts: list[str] = [json.dumps(schema, sort_keys=True, default=str)]
    for node in sorted(flow.nodes, key=lambda n: n.name):
        try:
            source = inspect.getsource(node.func)
        except (OSError, TypeError):
            source = getattr(node.func, "__qualname__", node.name)
        extra = ""
        if isinstance(node, MapNode):
            extra = (
                inspect.getsource(node.item_func)
                if not isinstance(node.item_func, Node)
                else node.item_func.name
            )
        if node.agent_config:

            def _stable(v: Any) -> Any:
                if isinstance(v, list):
                    return [getattr(x, "__name__", type(x).__name__) for x in v]
                return getattr(v, "__name__", type(v).__name__)

            extra += repr({k: _stable(v) for k, v in node.agent_config.items()})
        parts.append(f"{node.name}:{hashlib.sha256((source + str(extra)).encode()).hexdigest()}")
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:16]


def _predecessor_node(order: list[str], target: str, store: RunStore, pid: str) -> str | None:
    if target not in order:
        return None
    for name in reversed(order[: order.index(target)]):
        if store.node_has_checkpoint(pid, name):
            return name
    return None


class Flow:
    """A directed acyclic graph of pipeline steps with checkpointing support.

    Constructed via the ``>>`` / ``-`` DSL::

        Flow(
            fetch >> validate,
            (validate - "has_data") >> process,
            state_cls=State,
        )
    """

    def __init__(
        self,
        *edge_args: Any,
        state_cls: type[BaseModel] | None = None,
        on_node_start: Callable[[str], None] | None = None,
        on_node_skip: Callable[[str], None] | None = None,
        budget: float | str | None = None,
        replay: bool = False,
        pretty: bool = True,
        runs_dir: str | None = None,
        plugins: Any = (),
    ) -> None:
        if not edge_args:
            raise ValueError("Flow requires at least one edge")
        self.budget = _parse_budget(budget)
        self.replay = replay
        self.pretty = pretty
        self.store = RunStore(runs_dir or os.environ.get("TIDLOCK_RUNS_DIR") or DEFAULT_RUNS_DIR)
        self._transitions: dict[Node, dict[str, Node]] = {}
        self._splits: dict[Node, list[Node]] = {}
        self.plugins: dict[str, Any] = {}
        self.capabilities = CapabilityRegistry()
        for plugin in plugins or ():
            self.use(plugin)
        self._custom_hooks = on_node_start is not None or on_node_skip is not None

        # Flatten chains/lists; bare consecutive Nodes form a sequential chain.
        edges: list[Edge | SplitEdge] = []
        bare_nodes_all: list[Node] = []
        prev_bare: Node | None = None
        for arg in edge_args:
            if isinstance(arg, _Chain):
                edges.extend(arg.materialize())
                prev_bare = None
            elif isinstance(arg, list):
                bare_nodes = [a for a in arg if isinstance(a, Node)]
                if bare_nodes and len(bare_nodes) == len(arg):
                    for first, second in zip(bare_nodes, bare_nodes[1:], strict=False):
                        edges.append(Edge(first, second))
                else:
                    edges.extend(arg)
                prev_bare = None
            elif isinstance(arg, Node):
                bare_nodes_all.append(arg)
                if prev_bare is not None:
                    edges.append(Edge(prev_bare, arg))
                prev_bare = arg
            else:
                edges.append(arg)
                prev_bare = None

        all_sources: set[Node] = set()
        all_targets: set[Node] = set()

        for edge in edges:
            if isinstance(edge, SplitEdge):
                self._splits[edge.source] = list(edge.targets)
                all_sources.add(edge.source)
                all_targets.update(edge.targets)
            else:
                key = edge.condition or "default"
                self._transitions.setdefault(edge.source, {})[key] = edge.target
                all_sources.add(edge.source)
                all_targets.add(edge.target)

        single_node: Node | None = None
        if not edges and len(bare_nodes_all) == 1:
            single_node = bare_nodes_all[0]
            all_sources.add(single_node)
            starts = {single_node}
        else:
            starts = all_sources - all_targets
            if len(starts) != 1:
                raise ValueError(f"Expected exactly one start node, found {len(starts)}")

        # Infer the state class from step annotations when not given.
        nodes: set[Node] = set(bare_nodes_all)
        for edge in edges:
            if isinstance(edge, SplitEdge):
                nodes.add(edge.source)
                nodes.update(edge.targets)
            else:
                nodes.add(edge.source)
                nodes.add(edge.target)
        inferred = {n.state_cls for n in nodes if n.state_cls is not None}
        if state_cls is None:
            if len(inferred) == 1:
                state_cls = inferred.pop()
            elif len(inferred) > 1:
                names = ", ".join(sorted(c.__name__ for c in inferred))
                raise ValueError(
                    f"Flow steps disagree on state class ({names}); pass state_cls= explicitly."
                )
            else:
                raise ValueError(
                    "Flow could not infer state_cls from step annotations; "
                    "annotate a step's state parameter or pass state_cls= explicitly."
                )
        elif inferred and state_cls not in inferred:
            names = ", ".join(sorted(c.__name__ for c in inferred))
            raise ValueError(
                f"state_cls={state_cls.__name__} does not match step annotations ({names})."
            )

        self.start = starts.pop()
        self.state_cls = state_cls
        self.nodes = nodes
        self.node_order = _ordered_node_names(self.start, self._transitions, self._splits)
        self._validate_contract_wiring()
        self.on_node_start = on_node_start or self._default_on_start
        self.on_node_skip = on_node_skip or self._default_on_skip
        register_flow_instance(self)

    def _validate_contract_wiring(self) -> None:
        """Check every step's `requires` can be satisfied before it runs.

        A required field is satisfied when the initial state default is
        non-empty, or an upstream step declares it in `writes`, or some
        upstream step declares no `writes` at all (legacy/undeclared
        producer — permissive, since its outputs are unknown). Only when
        every ancestor declares its writes and none produces the field
        (and the default is empty) is the wiring rejected, at graph
        construction time rather than mid-run.
        """
        # The start node's requires are entry contracts (supplied via
        # run(initial_state=...)), enforced at runtime — not wiring.
        requiring = [n for n in self.nodes if n.requires and n is not self.start]
        if not requiring:
            return
        try:
            initial = self.state_cls()
            initial_satisfied = {
                f for f in self.state_cls.model_fields if not _is_empty(getattr(initial, f, None))
            }
        except Exception:
            initial_satisfied = set()
        parents: dict[Node, set[Node]] = {n: set() for n in self.nodes}
        for source, targets in self._transitions.items():
            for target in targets.values():
                parents[target].add(source)
        for source, targets in self._splits.items():
            for target in targets:
                parents[target].add(source)
        for node in requiring:
            ancestors: set[Node] = set()
            stack = list(parents.get(node, set()))
            while stack:
                current = stack.pop()
                if current in ancestors:
                    continue
                ancestors.add(current)
                stack.extend(parents.get(current, set()))
            for field_name in node.requires:
                if field_name in initial_satisfied:
                    continue
                if any(field_name in a.writes for a in ancestors):
                    continue
                if any(not a.writes for a in ancestors):
                    continue  # undeclared producer: output unknown, stay permissive
                declared = sorted({w for a in ancestors for w in a.writes})
                raise ValueError(
                    f"step '{node.name}' requires field '{field_name}' but no upstream step "
                    f"declares writes=[...] containing it (upstream writes: {declared}) "
                    f"and the initial state default is empty. Fix the wiring or the contracts."
                )

    def downstream_from(self, node_name: str) -> set[str]:
        """Names of every node reachable from *node_name* (including itself)."""
        by_name = {n.name: n for n in self.nodes}
        if node_name not in by_name:
            return set()
        seen: set[str] = set()
        stack = [by_name[node_name]]
        while stack:
            current = stack.pop()
            if current.name in seen:
                continue
            seen.add(current.name)
            stack.extend(self._splits.get(current, []))
            stack.extend(self._transitions.get(current, {}).values())
        return seen

    def use(self, plugin: Any) -> Flow:
        """Register a plugin (memory, observability, policy, tool pack...).

        Plugins are duck-typed objects with a `name` and `api_version`
        (see tidelock.plugins.Plugin). Registration is explicit and
        validated: duplicate names and incompatible api_versions fail fast.
        Returns self for chaining.
        """
        name = plugin_name(plugin)
        api_version = getattr(plugin, "api_version", 1)
        if api_version != 1:
            raise ValueError(
                f"plugin '{name}' declares api_version={api_version}; "
                "this TideLock supports api_version=1"
            )
        if name in self.plugins:
            raise ValueError(f"duplicate plugin name '{name}'")
        self.plugins[name] = plugin
        install = getattr(plugin, "install", None)
        if install is not None:
            install(self.capabilities)
        return self

    def _default_on_start(self, name: str) -> None:
        if self.pretty:
            typer.echo(f"▸ {name}")

    def _default_on_skip(self, name: str) -> None:
        if self.pretty:
            typer.echo(f"↩ skip {name} (checkpoint)")

    def _default_on_done(self, name: str, duration_s: float) -> None:
        if self.pretty and not self._custom_hooks:
            typer.echo(f"  ✓ {name} · {duration_s:.2f}s")

    def _run_async(self, coro: Coroutine[Any, Any, T]) -> T:
        """Run a coroutine on a persistent event loop, creating one if needed."""
        try:
            loop = asyncio.get_event_loop()
            if loop.is_closed():
                raise RuntimeError
        except RuntimeError:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
        return loop.run_until_complete(coro)

    def run(self, *args: Any, **kwargs: Any) -> Run:
        """Run this flow and return a :class:`Run` handle (never exits the process).

        New style::

            result = flow.run(topic="renewables", budget="$5")
            result = flow.run(State(topic="renewables"))

        Legacy style ``flow.run("run", pid)`` / ``flow.run("resume", pid, node)``
        is still accepted and mapped onto :meth:`execute`.
        """
        if args and isinstance(args[0], str) and args[0] in ("run", "resume"):
            mode = args[0]
            pid = args[1] if len(args) > 1 else kwargs.pop("pid", None)
            from_node = args[2] if len(args) > 2 else kwargs.pop("from_node", None)
            return self.execute(mode=mode, pid=pid, from_node=from_node, **kwargs)
        initial: Any = kwargs.pop("initial_state", None)
        if initial is None:
            initial = kwargs.pop("state", None)
        if args and isinstance(args[0], (BaseModel, dict)):
            initial = args[0]
        execute_keys = {"mode", "pid", "from_node", "budget", "interactive", "replay"}
        execute_kwargs = {k: kwargs.pop(k) for k in list(kwargs) if k in execute_keys}
        if kwargs:
            if isinstance(initial, dict):
                initial = {**initial, **kwargs}
            elif initial is None:
                initial = dict(kwargs)
            else:
                raise TypeError("Pass either an initial state object or field kwargs, not both.")
        return self.execute(initial_state=initial, **execute_kwargs)

    def test(self, state: Any = None, **kwargs: Any) -> Run:
        """Run in a throwaway temporary runs directory; return the Run (use .state)."""
        old_store = self.store
        with tempfile.TemporaryDirectory() as tmp:
            self.store = RunStore(os.path.join(tmp, "runs"))
            try:
                return self.execute(initial_state=state if state is not None else (kwargs or None))
            finally:
                self.store = old_store

    def _render_failure(self, failure: StepFailure, pid: str) -> None:
        if not self.pretty:
            return
        original = failure.original
        completed = [n for n in self.node_order if self.store.node_has_checkpoint(pid, n)]
        lines = [
            "╭─ step failed " + "─" * 44,
            f"│ {failure.node_name}: {type(original).__name__}: {original}",
            f"│ ✓ checkpointed: {', '.join(completed) if completed else '(none)'}",
            f"│ ↩ resume with:  tidelock resume last --from {failure.node_name}",
            "╰─" + "─" * 46,
        ]
        typer.secho("\n".join(lines), fg=typer.colors.RED, err=True)
        typer.secho(
            "   Hint: if this is a resume, restored state may differ in type. "
            "Use `tidelock show last <node>` to inspect what was restored.",
            fg=typer.colors.YELLOW,
            err=True,
        )

    def execute(
        self,
        mode: str = "run",
        pid: str | None = None,
        from_node: str | None = None,
        *,
        initial_state: Any = None,
        budget: float | str | None = None,
        interactive: bool = False,
        replay: bool | None = None,
        _starting_cost: float = 0.0,
    ) -> Run:
        """Execute the flow, returning a Run instead of exiting on failure."""
        if pid is not None:
            pid = (
                self.store.resolve_run_ref(pid)
                if ("@" in pid or pid in ("last", "last-failed"))
                else _validate_pid(pid)
            )
        pid = pid or _new_pid()
        effective_budget = _parse_budget(budget) if budget is not None else self.budget
        fingerprint = _flow_fingerprint(self)
        existing = self.store.load_run_summary(pid)
        if existing and existing.get("fingerprint") and existing["fingerprint"] != fingerprint:
            typer.secho(
                "⚠️  This run was checkpointed by different code (graph, state schema, "
                "or step sources changed since). Resuming may load incompatible state.",
                fg=typer.colors.YELLOW,
                err=True,
            )
        self.store.save_run_metadata(pid, self.node_order, fingerprint=fingerprint)
        run_started_at = datetime.now()
        ctx = ExecutionContext(
            pid=pid,
            store=self.store,
            budget=effective_budget,
            replay=self.replay if replay is None else replay,
            pretty=self.pretty,
            cost_usd=_starting_cost,
            plugins=self.plugins,
            capabilities=self.capabilities,
        )
        token = _current_ctx.set(ctx)
        failure: StepFailure | None = None
        error: BaseException | None = None
        status = "completed"
        interrupted = False
        current_mode, current_from, current_initial = mode, from_node, initial_state
        try:
            while True:
                try:
                    self._run_async(self._execute(ctx, current_mode, current_from, current_initial))
                    break
                except StepFailure as sf:
                    failure = sf
                    error = sf.original
                    status = "failed"
                    current_initial = None
                    if interactive and sys.stdin.isatty():
                        self._render_failure(sf, pid)
                        choice = (
                            ctx.failure_decision(sf)
                            or questionary.select(
                                f"Step '{sf.node_name}' failed. What next?",
                                choices=[
                                    questionary.Choice("Retry this node now", "retry"),
                                    questionary.Choice(
                                        "Edit checkpoint state & branch-resume", "edit"
                                    ),
                                    questionary.Choice("Quit (run is checkpointed)", "quit"),
                                ],
                            ).ask()
                        )
                        if choice == "retry":
                            current_mode, current_from = "resume", sf.node_name
                            failure, error, status = None, None, "completed"
                            continue
                        if choice == "edit":
                            new_pid = self.store.branch_run(
                                pid, sf.node_name, downstream=self.downstream_from(sf.node_name)
                            )
                            predecessor = _predecessor_node(
                                self.node_order, sf.node_name, self.store, pid
                            )
                            if predecessor is not None:
                                edit_checkpoint_state(self.store, new_pid, predecessor)
                            return self.execute(
                                mode="resume",
                                pid=new_pid,
                                from_node=sf.node_name,
                                budget=effective_budget,
                                interactive=interactive,
                                replay=ctx.replay,
                                _starting_cost=ctx.cost_usd,
                            )
                    break
                except (KeyboardInterrupt, SystemExit) as exc:
                    # Record the run as failed, then re-raise below: interrupts
                    # must never be swallowed into a returned Run.
                    error = exc
                    status = "failed"
                    interrupted = True
                    break
                except Exception as exc:  # unexpected engine errors surface as failed Runs
                    error = exc
                    status = "failed"
                    break
        finally:
            spent = ctx.cost_usd
            _current_ctx.reset(token)
        finished_at = datetime.now()
        self.store.update_run_metadata(
            pid,
            status=status,
            completed_at=finished_at.isoformat(),
            duration_s=round((finished_at - run_started_at).total_seconds(), 3),
            cost_usd=round(spent, 6),
        )
        result = Run(
            pid=pid,
            status=status,
            flow=self,
            store=self.store,
            state=ctx.state,
            error=error,
            failed_node=failure.node_name if failure else None,
            cost_usd=round(spent, 6),
            duration_s=round((finished_at - run_started_at).total_seconds(), 3),
        )
        ctx.emit(
            RunCompleted(
                pid=pid,
                status=status,
                cost_usd=round(spent, 6),
                duration_s=round((finished_at - run_started_at).total_seconds(), 3),
                failed_node=failure.node_name if failure else None,
            )
        )
        ctx.notify_run_end(result)
        if status == "failed" and not interactive and not interrupted:
            if failure is not None:
                self._render_failure(failure, pid)
            elif error is not None:
                typer.secho(f"❌ {type(error).__name__}: {error}", fg=typer.colors.RED, err=True)
        if interrupted and error is not None:
            raise error
        return result

    async def _execute(
        self,
        ctx: ExecutionContext,
        mode: str,
        from_node: str | None,
        initial_state: Any = None,
    ) -> None:
        """Main execution loop — handles sequential steps and split groups."""
        if isinstance(initial_state, BaseModel):
            shared = initial_state
        elif isinstance(initial_state, dict):
            shared = self.state_cls(**initial_state)
        else:
            shared = self.state_cls()
        ctx.state = shared
        ctx.emit(RunStarted(ctx.pid))
        ctx.notify_run_start(shared)
        current_node: Node | None = self.start
        force_run = False
        guard = 0

        while current_node:
            guard += 1
            if guard > 10000:
                raise TideLockError(
                    "Execution exceeded 10000 node visits; does the graph contain a cycle?"
                )
            if mode == "resume" and from_node and current_node.name == from_node:
                force_run = True

            action, ran = await self._run_one(ctx, current_node, shared, mode, force_run)
            if ran:
                force_run = True

            if self._splits.get(current_node):
                join_node = await self._run_split(ctx, current_node, shared, mode, force_run)
                current_node = join_node
            elif action in self._transitions.get(current_node, {}):
                current_node = self._transitions[current_node][action]
            else:
                current_node = self._transitions.get(current_node, {}).get("default")

    @staticmethod
    def _step_meta(
        started_at: datetime,
        completed_at: datetime,
        status: str,
        attempts: int,
        error: BaseException | None = None,
        cached: bool = False,
    ) -> dict[str, Any]:
        meta: dict[str, Any] = {
            "status": status,
            "started_at": started_at.isoformat(),
            "completed_at": completed_at.isoformat(),
            "duration_s": round((completed_at - started_at).total_seconds(), 3),
            "retry_attempts": attempts,
            "error_type": type(error).__name__ if error is not None else None,
            "error_message": str(error) if error is not None else None,
        }
        if cached:
            meta["cached"] = True
        return meta

    async def _run_one(
        self, ctx: ExecutionContext, node: Node, shared: BaseModel, mode: str, force_run: bool
    ) -> tuple[str, bool]:
        """Run or skip a single node. Returns (action, was_run)."""
        pid = ctx.pid
        node_dir = ctx.store.node_dir(pid, node.name)

        if (
            mode == "resume"
            and not force_run
            and os.path.exists(os.path.join(node_dir, "_action.msgpack"))
        ):
            ctx.emit(StepSkipped(pid, node.name))
            self.on_node_skip(node.name)
            action = ctx.store.load_node_checkpoint(pid, node.name, shared)
            return action, False

        self.on_node_start(node.name)
        ctx.emit(StepStarted(pid, node.name))
        ctx.before_step(node, shared)
        started_at = datetime.now()
        cost_before = ctx.cost_usd
        try:
            if ctx.budget is not None and ctx.cost_usd >= ctx.budget:
                raise BudgetExceeded(
                    f"budget ${ctx.budget:.2f} reached (${ctx.cost_usd:.2f} recorded) "
                    f"before step '{node.name}'; resume with a larger --budget to continue"
                )
            _check_contracts(node.requires, shared, node.name, "requires")
            cache_key: str | None = None
            if (node.cache or ctx.replay) and not isinstance(node, MapNode):
                cache_key, cache_action, cache_fields = ctx.store._load_cache(node, shared)
                if cache_action is not None and cache_fields is not None:
                    for key, value in cache_fields.items():
                        setattr(shared, key, value)
                    if self.pretty:
                        typer.echo(f"  ↺ {node.name}: replayed cached result")
                    action = cache_action
                    completed_at = datetime.now()
                    ctx.store.save_step_meta(
                        pid,
                        node.name,
                        self._step_meta(started_at, completed_at, "completed", 0, cached=True),
                    )
                    ctx.store.save_node_checkpoint(pid, node.name, shared, action)
                    self._default_on_done(node.name, (completed_at - started_at).total_seconds())
                    completed_event = StepCompleted(
                        pid,
                        node.name,
                        duration_s=(completed_at - started_at).total_seconds(),
                        cached=True,
                    )
                    ctx.emit(completed_event)
                    ctx.after_step(node, shared, completed_event)
                    return action, True
            result = await node.execute(shared, ctx)
            action = _resolve_label(result) if result is not None else "default"
            _check_contracts(node.ensures, shared, node.name, "ensures")
            _check_writes(node.writes, shared, node.name)
        except Exception as exc:
            completed_at = datetime.now()
            ctx.store.save_step_meta(
                pid,
                node.name,
                self._step_meta(
                    started_at,
                    completed_at,
                    "failed",
                    getattr(node.func, "_attempts_taken", 1),
                    error=exc,
                ),
            )
            ctx.store.save_node_state(pid, node.name, shared)
            failed_event = StepFailed(pid, node.name, type(exc).__name__, str(exc))
            ctx.emit(failed_event)
            ctx.notify_step_failed(node, shared, failed_event)
            raise StepFailure(node.name, exc) from exc

        completed_at = datetime.now()
        ctx.store.save_step_meta(
            pid,
            node.name,
            self._step_meta(
                started_at,
                completed_at,
                "completed",
                getattr(node.func, "_attempts_taken", 1),
            ),
        )
        ctx.store.save_node_checkpoint(pid, node.name, shared, action)
        if (node.cache or ctx.replay) and not isinstance(node, MapNode):
            ctx.store._store_cache(node, shared, action, cache_key)
        self._default_on_done(node.name, (completed_at - started_at).total_seconds())
        completed_event = StepCompleted(
            pid,
            node.name,
            duration_s=(completed_at - started_at).total_seconds(),
            cost_delta_usd=round(ctx.cost_usd - cost_before, 6),
        )
        ctx.emit(completed_event)
        ctx.after_step(node, shared, completed_event)
        return action, True

    async def _run_split(
        self, ctx: ExecutionContext, source: Node, shared: BaseModel, mode: str, force_run: bool
    ) -> Node | None:
        """Run all split targets concurrently. Returns the join node."""
        targets = self._splits.get(source, [])
        results = await asyncio.gather(
            *[self._run_one(ctx, node, shared, mode, force_run) for node in targets],
            return_exceptions=True,
        )

        # Re-raise first exception after all branches have had a chance to run
        for exc in results:
            if isinstance(exc, BaseException):
                raise exc

        # The join node is the default transition of any split target
        for node in targets:
            join = self._transitions.get(node, {}).get("default")
            if join:
                return join
        return None


@dataclass
class Run:
    """Handle for one execution of a Flow. Returned by Flow.run()/execute().

    Attributes: ``pid``, ``status`` ("completed"/"failed"/"forked"),
    ``state`` (final shared state, when available), ``error``,
    ``failed_node``, ``cost_usd`` (recorded via record_cost/@agent),
    ``duration_s``. Use ``fork()`` to branch, ``diff()`` to compare,
    ``show()`` for a human summary, and ``run()``/``resume()`` to execute
    a forked run.
    """

    pid: str
    status: str = "completed"
    flow: Flow | None = None
    store: RunStore = field(default_factory=RunStore)
    state: Any = None
    error: BaseException | None = None
    failed_node: str | None = None
    cost_usd: float = 0.0
    duration_s: float | None = None
    _resume_from: str | None = field(default=None, repr=False)

    def __repr__(self) -> str:
        bits = f"Run(pid={self.pid!r}, status={self.status!r}, cost_usd={self.cost_usd})"
        return bits

    def fork(
        self,
        at: str | None = None,
        *,
        edits: dict[str, Any] | None = None,
        set_values: dict[str, Any] | None = None,
    ) -> Run:
        """Branch this run at node *at* (default: failed node / first incomplete).

        Copies checkpoints before *at* into a new run (source untouched).
        *edits*/*set_values* patch fields on the predecessor checkpoint, so
        you can fix state — not just code — before resuming. The returned
        Run is not executed yet; call ``.run()`` on it.
        """
        if at is None:
            at = self.failed_node
        if at is None:
            order = self.store.load_run_metadata(self.pid) or []
            at = next((n for n in order if not self.store.node_has_checkpoint(self.pid, n)), None)
        if at is None:
            raise TideLockError(f"run {self.pid} has no incomplete node to fork at")
        downstream = self.flow.downstream_from(at) if self.flow is not None else None
        new_pid = self.store.branch_run(self.pid, at, downstream=downstream)
        patches = {**(edits or {}), **(set_values or {})}
        if patches:
            order = self.store.load_run_metadata(new_pid) or []
            predecessor = _predecessor_node(order, at, self.store, new_pid)
            if predecessor is None:
                raise TideLockError(
                    f"cannot apply edits forking at first node '{at}': no predecessor checkpoint"
                )
            self.store.apply_state_edits(new_pid, predecessor, patches)
        return Run(pid=new_pid, status="forked", flow=self.flow, store=self.store, _resume_from=at)

    def run(self, **kwargs: Any) -> Run:
        """Execute a forked run, or resume a failed run from its failed node."""
        if self.flow is None:
            raise TideLockError(
                "this Run has no Flow attached; use `tidelock resume <pid>` instead"
            )
        return self.flow.execute(
            mode="resume",
            pid=self.pid,
            from_node=self._resume_from or self.failed_node,
            **kwargs,
        )

    def resume(self, **kwargs: Any) -> Run:
        return self.run(**kwargs)

    def show(self, node: str | None = None) -> str:
        """Human-readable summary of this run, or of one node's checkpoint."""
        return show_run(self.store, self.pid, node)

    def diff(self, other: Run | str) -> str:
        """Return a per-node field diff between this run and *other* (Run or pid/ref)."""
        other_store = other.store if isinstance(other, Run) else self.store
        other_pid = other.pid if isinstance(other, Run) else self.store.resolve_run_ref(str(other))
        return diff_runs(self.store, self.pid, other_store, other_pid)


def get_run(ref: str, flow: Flow | None = None) -> Run:
    """Resolve a ref ("last", "last-failed", pid) to a Run handle without executing."""
    store = (
        flow.store
        if flow is not None
        else RunStore(os.environ.get("TIDLOCK_RUNS_DIR") or DEFAULT_RUNS_DIR)
    )
    pid = store.resolve_run_ref(ref)
    summary = store.load_run_summary(pid) or {}
    return Run(
        pid=pid,
        status=str(summary.get("status", "unknown")),
        flow=flow,
        store=store,
        cost_usd=float(summary.get("cost_usd") or 0.0),
    )


def list_runs(store: RunStore | None = None) -> list[Run]:
    """Return Run handles for every stored run, oldest first."""
    resolved_store = store or RunStore(os.environ.get("TIDLOCK_RUNS_DIR") or DEFAULT_RUNS_DIR)
    return [Run(pid=pid, store=resolved_store) for pid in resolved_store._list_run_ids()]
