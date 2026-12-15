from __future__ import annotations

import asyncio
import contextlib
import contextvars
import glob
import hashlib
import inspect
import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
import types
import typing
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, TypeVar

import msgpack
import pandas as pd
import questionary
import typer
from pydantic import BaseModel, Field
from pydantic._internal._model_construction import ModelMetaclass

T = TypeVar("T")

RUNS_DIR = "./.pipeline_runs"
_PID_PATTERN = re.compile(r"^run_\d{8}_\d{6}(\d{6})?$")
_flow_generator: Callable[[], Flow] | None = None
_flow_instance: Flow | None = None

# Per-execution cost accumulator, set by Flow.execute() and incremented via
# record_cost() from inside a step (or by @agent when the model reports usage).
_cost_var: contextvars.ContextVar[float] = contextvars.ContextVar("tidelock_cost", default=0.0)


class TideLockError(Exception):
    """Base class for TideLock-specific errors."""


class ContractError(TideLockError):
    """Raised when a @requires/@ensures contract on a step is violated."""


class BudgetExceeded(TideLockError):  # noqa: N818
    """Raised before a step runs when the run's recorded cost reaches its budget."""


class AgentError(TideLockError):
    """Raised when an @agent step exhausts its loop or misbehaves."""


class StepFailure(TideLockError):  # noqa: N818
    """A step raised; carries the node name so callers can resume precisely."""

    def __init__(self, node_name: str, original: BaseException) -> None:
        super().__init__(f"step '{node_name}' failed: {type(original).__name__}: {original}")
        self.node_name = node_name
        self.original = original


def record_cost(amount_usd: float) -> None:
    """Add to the current run's recorded cost. Call from inside any step.

    TideLock cannot know what your API calls cost unless you (or an @agent
    model callable returning usage) tell it. Recorded cost is what --budget
    checks; unrecorded spend is invisible, by design rather than by magic.
    """
    _cost_var.set(_cost_var.get() + float(amount_usd))


def current_cost() -> float:
    """Return the cost recorded so far in the current execution."""
    return _cost_var.get()


def _new_pid() -> str:
    """Timestamp PID with microsecond suffix so same-second runs never collide."""
    return f"run_{datetime.now().strftime('%Y%m%d_%H%M%S%f')}"


def _atomic_write_bytes(path: str, data: bytes) -> None:
    """Write *data* to *path* atomically (tempfile in same dir + os.replace)."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-", suffix=".part")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


# Collection types that get an automatic default_factory when left bare
_COLLECTION_ORIGINS = (list, dict, set)


def _validate_pid(pid: str) -> str:
    """Validate that *pid* matches the expected ``run_YYYYMMDD_HHMMSS[ffffff]`` format.

    Raises ``typer.Exit`` (exit code 1) if the format is invalid, which
    prevents path-traversal attacks via user-supplied PID values.
    """
    if not _PID_PATTERN.match(pid):
        typer.secho(
            f"Error: Invalid run PID '{pid}'. Expected format: run_YYYYMMDD_HHMMSS.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1)
    return pid


def _list_run_ids() -> list[str]:
    """Return all run IDs under RUNS_DIR, oldest first (by directory mtime)."""
    if not os.path.exists(RUNS_DIR):
        return []
    ids = [
        d
        for d in os.listdir(RUNS_DIR)
        if os.path.isdir(os.path.join(RUNS_DIR, d)) and _PID_PATTERN.match(d)
    ]
    return sorted(ids, key=lambda d: os.path.getmtime(os.path.join(RUNS_DIR, d)))


def resolve_run_ref(ref: str) -> str:
    """Resolve a friendly run reference to a concrete PID.

    Accepts a real PID, ``"last"`` (most recent run), ``"last-failed"``
    (most recent run whose metadata status is ``failed``), and the
    ``"<ref>@<node>"`` fork syntax (the ``@node`` part is stripped here;
    see :func:`parse_run_ref`). Raises ``typer.Exit`` when nothing matches.
    """
    base = ref.split("@", 1)[0]
    if base not in ("last", "last-failed"):
        return _validate_pid(base)
    ids = _list_run_ids()
    if not ids:
        typer.secho("❌ No runs found in .pipeline_runs/.", fg=typer.colors.RED)
        raise typer.Exit(code=1)
    if base == "last":
        return ids[-1]
    for pid in reversed(ids):
        summary = load_run_summary(pid)
        if summary and summary.get("status") == "failed":
            return pid
    typer.secho("❌ No failed runs found.", fg=typer.colors.RED)
    raise typer.Exit(code=1)


def parse_run_ref(ref: str) -> tuple[str, str | None]:
    """Split ``"last@fetch_filings"`` into ``(pid, "fetch_filings")``."""
    if "@" in ref:
        base, node = ref.split("@", 1)
        return resolve_run_ref(base), node or None
    return resolve_run_ref(ref), None


def _parse_budget(budget: float | str | None) -> float | None:
    """Parse a budget given as ``5``, ``5.0`` or ``"$5"`` into float USD."""
    if budget is None:
        return None
    if isinstance(budget, str):
        return float(budget.strip().lstrip("$").replace(",", ""))
    return float(budget)


def _check_contracts(fields: tuple[str, ...], shared: BaseModel, node_name: str, kind: str) -> None:
    """Enforce @requires/@ensures field presence (non-None, non-empty)."""
    for field_name in fields:
        if not hasattr(shared, field_name):
            raise ContractError(
                f"step '{node_name}' {kind} field '{field_name}' does not exist on state"
            )
        value = getattr(shared, field_name)
        empty = value is None or (
            isinstance(value, (str, bytes, list, dict, set, tuple)) and len(value) == 0
        )
        if empty:
            raise ContractError(f"step '{node_name}' {kind} field '{field_name}' is empty")


# --- 0. PIPELINE STATE ---


class FieldRef:
    """A reference to a named field on a PipelineState subclass.

    Produced by attribute access on the class itself::

        State.queries   # → FieldRef("queries")
        State.sources   # → FieldRef("sources")

    Used by .map() to avoid magic strings.
    """

    __slots__ = ("name", "owner")

    def __init__(self, name: str, owner: type[BaseModel] | None = None) -> None:
        self.name = name
        self.owner = owner

    def __repr__(self) -> str:
        return f"FieldRef({self.name!r})"

    def __str__(self) -> str:
        return self.name


def _collection_factory(annotation: str | type) -> type | None:
    """Return the collection factory for an annotation, or None if not a collection.

    Handles both real type objects (``list[str]``) and stringified annotations
    produced by ``from __future__ import annotations`` (``"list[str]"``).
    """
    if isinstance(annotation, str):
        s = annotation.strip()
        for factory, prefix in ((list, "list["), (dict, "dict["), (set, "set[")):
            if s == factory.__name__ or s.startswith(prefix):
                return factory
        return None
    origin = typing.get_origin(annotation)
    return origin if origin in _COLLECTION_ORIGINS else None


class _PipelineStateMeta(ModelMetaclass):
    def __new__(
        mcs,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> _PipelineStateMeta:
        annotations = namespace.get("__annotations__", {})

        for field_name, annotation in annotations.items():
            # Skip private/dunder fields and ones that already have a default
            if field_name.startswith("_") or field_name in namespace:
                continue
            factory = _collection_factory(annotation)
            if factory is not None:
                namespace[field_name] = Field(default_factory=factory)

        return super().__new__(mcs, name, bases, namespace, **kwargs)

    def __getattr__(cls, name: str) -> FieldRef:
        # Walk the MRO and check __pydantic_fields__ directly via __dict__ to
        # avoid calling cls.model_fields, which is a descriptor that calls
        # getattr(cls, '__pydantic_fields__') and re-enters __getattr__.
        for klass in cls.__mro__:
            if name in klass.__dict__.get("__pydantic_fields__", {}):
                return FieldRef(name, owner=cls)
        raise AttributeError(f"{cls.__name__!r} has no field {name!r}")


class PipelineState(BaseModel, metaclass=_PipelineStateMeta):
    """Base class for TideLock pipeline state.

    Two conveniences over plain ``BaseModel``:

    * Bare collection annotations get an automatic ``default_factory``::

        class State(PipelineState):
            items: list[str]          # equivalent to Field(default_factory=list)
            counts: dict[str, int]    # equivalent to Field(default_factory=dict)

    * Field references work as class attributes, for use with ``.map()``::

        State.items    # → FieldRef("items")
        State.counts   # → FieldRef("counts")
    """


# --- 1. RETRY POLICY ---


@dataclass
class RetryPolicy:
    """Retry policy for a pipeline step.

    attempts : total number of tries (so retries=3 → attempts=4).
    delay    : initial wait in seconds before the second attempt.
    backoff  : multiplier applied to delay after each failure (1.0 = fixed).
    jitter   : random ±fraction of the computed delay (0.0 = no jitter).
    on       : exception class or tuple of classes to catch and retry;
               anything else propagates immediately without consuming budget.
    """

    attempts: int = 1
    delay: float = 1.0
    backoff: float = 2.0
    jitter: float = 0.0
    on: type[Exception] | tuple[type[Exception], ...] = field(default=Exception)


# --- 1. GRAPH PRIMITIVES ---


def _resolve_label(label: Any) -> str:
    """Coerce a routing label (str or StrEnum) to its plain string value."""
    return str(getattr(label, "value", label))


def _infer_state_cls(func: Callable[..., Any]) -> type[BaseModel] | None:
    """Infer a step's state class from its first parameter annotation."""
    try:
        hints = typing.get_type_hints(func, include_extras=True)
    except Exception:
        hints = getattr(func, "__annotations__", {}) or {}
    try:
        params = list(inspect.signature(func).parameters.values())
    except (TypeError, ValueError):
        return None
    if not params:
        return None
    hint = hints.get(params[0].name)
    if isinstance(hint, type) and issubclass(hint, BaseModel):
        return hint
    return None


@dataclass
class Edge:
    """A directed edge between two nodes in a pipeline graph.

    May carry an optional *condition* label; if set, the edge is only
    traversed when the source step returns that exact label.
    """

    source: Node
    target: Node
    condition: str | None = None

    def __rshift__(self, other: Any) -> _Chain:
        return _Chain([self], tail=self.target).__rshift__(other)


@dataclass
class SplitEdge:
    """Fan-out edge produced by the ``split()`` helper.

    Connects a single source node to multiple target nodes that will
    be executed concurrently.
    """

    source: Node
    targets: list[Node]


@dataclass
class ConditionalBranch:
    """Intermediate produced by ``node - "label"`` in the DSL.

    Combining with ``>> target`` produces a conditional ``Edge``.
    """

    node: Node
    label: str

    def __rshift__(self, other: Any) -> Any:
        base = _Chain([Edge(self.node, other, condition=self.label)], tail=other)
        return base


class _Chain:
    """Builder produced by ``>>`` so chains like ``a >> b >> c`` keep working.

    ``Node.__rshift__`` alone cannot support chaining (it returns an Edge,
    which then cannot be shifted again), so every ``>>`` after the first
    lands here. Flow flattens chains back into plain edges.
    """

    def __init__(
        self,
        edges: list[Edge | SplitEdge],
        tail: Node | None = None,
    ) -> None:
        self.edges: list[Edge | SplitEdge] = list(edges)
        self.tail: Node | None = tail
        self._pending_split: SplitGroup | None = None

    def materialize(self) -> list[Edge | SplitEdge]:
        """Return the edge list, flushing a trailing split() if unjoined."""
        if self._pending_split is not None and self._pending_split._source is not None:
            self.edges.append(
                SplitEdge(self._pending_split._source, list(self._pending_split.nodes))
            )
            self._pending_split = None
        return self.edges

    def __rshift__(self, other: Any) -> _Chain:
        if isinstance(other, SplitGroup):
            other._source = self.tail
            self._pending_split = other
            return self
        if isinstance(other, _Chain):
            self.edges.extend(other.materialize())
            other_tail = other.tail
            if other_tail is not None:
                self.tail = other_tail
            return self
        if self._pending_split is not None:
            group = self._pending_split
            self._pending_split = None
            if group._source is not None:
                self.edges.append(SplitEdge(group._source, list(group.nodes)))
            for node in group.nodes:
                self.edges.append(Edge(node, other))
            self.tail = other
            return self
        if self.tail is None:
            raise TideLockError("Cannot extend a chain with no tail node.")
        self.edges.append(Edge(self.tail, other))
        self.tail = other
        return self


class Node:
    """A single step in a pipeline graph, wrapping a callable + retry config."""

    def __init__(
        self,
        name: str,
        func: Callable[..., Any],
        retry: RetryPolicy | None = None,
        *,
        cache: bool = False,
        requires: Any = (),
        ensures: Any = (),
        state_cls: type[BaseModel] | None = None,
        agent_config: dict[str, Any] | None = None,
    ) -> None:
        self.name = name
        self.func = func
        self.retry = retry
        self.cache = cache
        self.requires: tuple[str, ...] = tuple(
            r.name if isinstance(r, FieldRef) else str(r) for r in (requires or ())
        )
        self.ensures: tuple[str, ...] = tuple(
            r.name if isinstance(r, FieldRef) else str(r) for r in (ensures or ())
        )
        self.state_cls = state_cls or _infer_state_cls(func)
        self.agent_config = agent_config
        self.transitions: dict[str, Node] = {}
        self.split_targets: list[Node] = []
        self._run_pid: str | None = None
        self._pretty: bool = True

    def __call__(self, shared: Any) -> Any:
        """Delegate to the wrapped func so decorators can stack on Nodes."""
        return self.func(shared)

    def __rshift__(self, other: Any) -> Any:
        if isinstance(other, SplitGroup):
            other._source = self
            return other
        return _Chain([Edge(self, other)], tail=other)

    def __sub__(self, label: Any) -> ConditionalBranch:
        return ConditionalBranch(self, _resolve_label(label))

    def on(self, label: Any) -> ConditionalBranch:
        """Conditional edge into *label*: ``validate.on(Route.HAS_DATA) >> process``."""
        return ConditionalBranch(self, _resolve_label(label))


class SplitGroup:
    """Returned by ``split()``; participates in the ``>>`` DSL.

    When used in a ``Flow`` edge chain, produces fan-out edges so that
    all member nodes run concurrently via ``asyncio.gather``.
    """

    def __init__(self, *nodes: Node) -> None:
        self.nodes = list(nodes)
        self._source: Node | None = None

    def __rshift__(self, target: Node) -> _Chain:
        edges: list[Edge | SplitEdge] = []
        if self._source is not None:
            edges.append(SplitEdge(self._source, list(self.nodes)))
        for node in self.nodes:
            edges.append(Edge(node, target))
        return _Chain(edges, tail=target)


def split(*nodes: Node) -> SplitGroup:
    """Declare concurrent step execution in a Flow edge chain.

    Example::

        Flow(
            plan >> split(fetch_a, fetch_b, fetch_c) >> merge,
            state_cls=State,
        )

    All steps inside split() run concurrently via asyncio.gather.
    Each step should write to distinct fields on shared state to
    avoid conflicts. Each step is checkpointed independently, so
    partial failures resume correctly.
    """
    return SplitGroup(*nodes)


class MapNode(Node):
    """A node that fans a plain callable out over a list-valued state field.

    Each item is checkpointed individually under ``<node>/_items/`` keyed by
    a hash of the item, so resuming a partially-failed map re-calls only the
    items that never completed. Item results must be msgpack-serialisable.
    """

    def __init__(
        self,
        name: str,
        item_func: Callable[..., Any],
        *,
        over: str,
        into: str,
        concurrency: int = 5,
        state_cls: type[BaseModel] | None = None,
    ) -> None:
        self.item_func = item_func
        self.over_name = over
        self.into_name = into
        self.concurrency = max(1, concurrency)
        super().__init__(name, self._execute_map, state_cls=state_cls)

    def _item_key(self, index: int, item: Any) -> str:
        digest = hashlib.sha256(repr(item).encode()).hexdigest()[:16]
        return f"{index:04d}-{digest}"

    async def _call_item(self, item: Any, index: int) -> Any:
        fn = self.item_func.func if isinstance(self.item_func, Node) else self.item_func
        try:
            params = list(inspect.signature(fn).parameters.values())
        except (TypeError, ValueError):
            params = []
        positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        result = fn(item, index) if len(positional) >= 2 else fn(item)
        if inspect.isawaitable(result):
            result = await result
        return result

    async def _execute_map(self, shared: BaseModel) -> None:
        items = list(getattr(shared, self.over_name) or [])
        total = len(items)
        results: list[Any] = [None] * total
        if self._pretty and total:
            typer.echo(f"  {self.name}: 0/{total}")
        semaphore = asyncio.Semaphore(self.concurrency)
        done = 0

        async def run_one(index: int, item: Any) -> None:
            nonlocal done
            key = self._item_key(index, item)
            cached_result: Any = None
            have_cached = False
            if self._run_pid:
                cache_path = os.path.join(
                    RUNS_DIR, self._run_pid, self.name, "_items", f"{key}.msgpack"
                )
                if os.path.exists(cache_path):
                    with open(cache_path, "rb") as f:
                        cached_key, cached_result = msgpack.unpackb(f.read(), raw=False)
                    have_cached = cached_key == key
            async with semaphore:
                if have_cached:
                    results[index] = cached_result
                else:
                    result = await self._call_item(item, index)
                    try:
                        payload = msgpack.packb([key, result], use_bin_type=True)
                    except Exception as exc:
                        raise TideLockError(
                            f"map item {index} result from '{self.name}' is not "
                            f"msgpack-serialisable ({type(result).__name__}); "
                            "map() results must be plain Python values."
                        ) from exc
                    if self._run_pid:
                        _atomic_write_bytes(
                            os.path.join(
                                RUNS_DIR, self._run_pid, self.name, "_items", f"{key}.msgpack"
                            ),
                            payload,
                        )
                    results[index] = result
                done += 1
                if self._pretty and total:
                    typer.echo(f"  {self.name}: {done}/{total}", err=True)

        outcomes = await asyncio.gather(
            *[run_one(i, item) for i, item in enumerate(items)],
            return_exceptions=True,
        )
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome
        setattr(shared, self.into_name, results)


def map(  # noqa: A001 - deliberately shadows builtin as DSL verb
    item_func: Callable[..., Any] | Node,
    *,
    over: FieldRef | str,
    into: FieldRef | str,
    concurrency: int = 5,
    name: str | None = None,
    state_cls: type[BaseModel] | None = None,
) -> MapNode:
    """Fan *item_func* out over a list field, checkpointing per item.

    Example::

        Flow(
            plan >> map(fetch_page, over=State.queries, into=State.pages, concurrency=5) >> merge
        )

    ``fetch_page`` is a plain callable taking one item (sync or async);
    a two-parameter callable also receives the item index. Results are
    collected, in order, into the *into* field.
    """
    over_name = over.name if isinstance(over, FieldRef) else str(over)
    into_name = into.name if isinstance(into, FieldRef) else str(into)
    inferred = state_cls or (over.owner if isinstance(over, FieldRef) else None)
    if inferred is None and isinstance(item_func, Node):
        inferred = item_func.state_cls
    node_name = name or (item_func.name if isinstance(item_func, Node) else item_func.__name__)
    return MapNode(
        node_name,
        item_func,
        over=over_name,
        into=into_name,
        concurrency=concurrency,
        state_cls=inferred,
    )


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
    ) -> None:
        if not edge_args:
            raise ValueError("Flow requires at least one edge")
        self.budget = _parse_budget(budget)
        self.replay = replay
        self.pretty = pretty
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
                edge.source.split_targets = list(edge.targets)
                all_sources.add(edge.source)
                all_targets.update(edge.targets)
            else:
                key = edge.condition or "default"
                edge.source.transitions[key] = edge.target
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
        self.node_order = _ordered_node_names(self.start)
        for node in nodes:
            node._pretty = pretty
        self.on_node_start = on_node_start or self._default_on_start
        self.on_node_skip = on_node_skip or self._default_on_skip
        global _flow_instance
        _flow_instance = self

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
        global RUNS_DIR
        old_runs_dir = RUNS_DIR
        with tempfile.TemporaryDirectory() as tmp:
            RUNS_DIR = os.path.join(tmp, "runs")
            try:
                return self.execute(initial_state=state if state is not None else (kwargs or None))
            finally:
                RUNS_DIR = old_runs_dir

    def _render_failure(self, failure: StepFailure, pid: str) -> None:
        if not self.pretty:
            return
        original = failure.original
        completed = [n for n in self.node_order if node_has_checkpoint(pid, n)]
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
                resolve_run_ref(pid)
                if ("@" in pid or pid in ("last", "last-failed"))
                else _validate_pid(pid)
            )
        pid = pid or _new_pid()
        effective_budget = _parse_budget(budget) if budget is not None else self.budget
        if effective_budget is not None:
            self._budget = effective_budget
        else:
            self._budget = None
        self._replay = self.replay if replay is None else replay
        fingerprint = _flow_fingerprint(self)
        existing = load_run_summary(pid)
        if existing and existing.get("fingerprint") and existing["fingerprint"] != fingerprint:
            typer.secho(
                "⚠️  This run was checkpointed by different code (graph, state schema, "
                "or step sources changed since). Resuming may load incompatible state.",
                fg=typer.colors.YELLOW,
                err=True,
            )
        save_run_metadata(pid, self.node_order, fingerprint=fingerprint)
        run_started_at = datetime.now()
        token = _cost_var.set(_starting_cost)
        holder: dict[str, Any] = {}
        failure: StepFailure | None = None
        error: BaseException | None = None
        status = "completed"
        current_mode, current_from, current_initial = mode, from_node, initial_state
        try:
            while True:
                try:
                    self._run_async(
                        self._traced_execute(
                            current_mode, pid, current_from, current_initial, holder
                        )
                    )
                    _cost_var.set(float(holder.get("cost_usd", _cost_var.get())))
                    break
                except StepFailure as sf:
                    _cost_var.set(float(holder.get("cost_usd", _cost_var.get())))
                    failure = sf
                    error = sf.original
                    status = "failed"
                    current_initial = None
                    if interactive and sys.stdin.isatty():
                        self._render_failure(sf, pid)
                        choice = questionary.select(
                            f"Step '{sf.node_name}' failed. What next?",
                            choices=[
                                questionary.Choice("Retry this node now", "retry"),
                                questionary.Choice("Edit checkpoint state & branch-resume", "edit"),
                                questionary.Choice("Quit (run is checkpointed)", "quit"),
                            ],
                        ).ask()
                        if choice == "retry":
                            current_mode, current_from = "resume", sf.node_name
                            failure, error, status = None, None, "completed"
                            continue
                        if choice == "edit":
                            new_pid = branch_run(pid, sf.node_name)
                            predecessor = _predecessor_node(self.node_order, sf.node_name, pid)
                            if predecessor is not None:
                                edit_checkpoint_state(new_pid, predecessor)
                            return self.execute(
                                mode="resume",
                                pid=new_pid,
                                from_node=sf.node_name,
                                budget=effective_budget,
                                interactive=interactive,
                                replay=self._replay,
                                _starting_cost=current_cost(),
                            )
                    break
                except BaseException as exc:  # unexpected engine errors surface as failed Runs
                    error = exc
                    status = "failed"
                    break
        finally:
            spent = float(holder.get("cost_usd", _cost_var.get()))
            _cost_var.reset(token)
        finished_at = datetime.now()
        update_run_metadata(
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
            state=holder.get("state"),
            error=error,
            failed_node=failure.node_name if failure else None,
            cost_usd=round(spent, 6),
            duration_s=round((finished_at - run_started_at).total_seconds(), 3),
        )
        if status == "failed" and not interactive:
            if failure is not None:
                self._render_failure(failure, pid)
            elif error is not None:
                typer.secho(f"❌ {type(error).__name__}: {error}", fg=typer.colors.RED, err=True)
        return result

    async def _traced_execute(
        self, mode: str, pid: str, from_node: str | None, initial_state: Any, holder: dict[str, Any]
    ) -> None:
        """Run _execute, publishing the task-local cost back to the holder.

        ContextVar writes inside an asyncio Task don't propagate to the
        caller's context, so the final cost is handed back explicitly.
        """
        try:
            await self._execute(mode, pid, from_node, initial_state, holder)
        finally:
            holder["cost_usd"] = current_cost()

    async def _execute(
        self,
        mode: str,
        pid: str,
        from_node: str | None,
        initial_state: Any = None,
        holder: dict[str, Any] | None = None,
    ) -> None:
        """Main execution loop — handles sequential steps and split groups."""
        if isinstance(initial_state, BaseModel):
            shared = initial_state
        elif isinstance(initial_state, dict):
            shared = self.state_cls(**initial_state)
        else:
            shared = self.state_cls()
        if holder is not None:
            holder["state"] = shared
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

            action, ran = await self._run_one(pid, current_node, shared, mode, force_run)
            if ran:
                force_run = True

            if current_node.split_targets:
                join_node = await self._run_split(pid, current_node, shared, mode, force_run)
                current_node = join_node
            elif action in current_node.transitions:
                current_node = current_node.transitions[action]
            else:
                current_node = current_node.transitions.get("default")

    async def _run_one(
        self, pid: str, node: Node, shared: BaseModel, mode: str, force_run: bool
    ) -> tuple[str, bool]:
        """Run or skip a single node. Returns (action, was_run)."""
        node_dir = os.path.join(RUNS_DIR, pid, node.name)

        if (
            mode == "resume"
            and not force_run
            and os.path.exists(os.path.join(node_dir, "_action.msgpack"))
        ):
            self.on_node_skip(node.name)
            action = load_node_checkpoint(pid, node.name, shared)
            return action, False

        node._run_pid = pid
        node._pretty = self.pretty
        self.on_node_start(node.name)
        started_at = datetime.now()
        try:
            budget = getattr(self, "_budget", None)
            if budget is not None and current_cost() >= budget:
                raise BudgetExceeded(
                    f"budget ${budget:.2f} reached (${current_cost():.2f} recorded) "
                    f"before step '{node.name}'; resume with a larger --budget to continue"
                )
            _check_contracts(node.requires, shared, node.name, "requires")
            cache_key: str | None = None
            if (node.cache or getattr(self, "_replay", False)) and not isinstance(node, MapNode):
                cache_key, cache_action, cache_fields = _load_cache(node, shared)
                if cache_action is not None and cache_fields is not None:
                    for key, value in cache_fields.items():
                        setattr(shared, key, value)
                    if self.pretty:
                        typer.echo(f"  ↺ {node.name}: replayed cached result")
                    action = cache_action
                    completed_at = datetime.now()
                    save_step_meta(
                        pid,
                        node.name,
                        {
                            "status": "completed",
                            "started_at": started_at.isoformat(),
                            "completed_at": completed_at.isoformat(),
                            "duration_s": round((completed_at - started_at).total_seconds(), 3),
                            "retry_attempts": 0,
                            "error_type": None,
                            "error_message": None,
                            "cached": True,
                        },
                    )
                    save_node_checkpoint(pid, node.name, shared, action)
                    self._default_on_done(node.name, (completed_at - started_at).total_seconds())
                    return action, True
            result = node.func(shared)
            if asyncio.iscoroutine(result) or inspect.isawaitable(result):
                result = await result
            action = _resolve_label(result) if result is not None else "default"
            _check_contracts(node.ensures, shared, node.name, "ensures")
        except Exception as exc:
            completed_at = datetime.now()
            save_step_meta(
                pid,
                node.name,
                {
                    "status": "failed",
                    "started_at": started_at.isoformat(),
                    "completed_at": completed_at.isoformat(),
                    "duration_s": round((completed_at - started_at).total_seconds(), 3),
                    "retry_attempts": getattr(node.func, "_attempts_taken", 1),
                    "error_type": type(exc).__name__,
                    "error_message": str(exc),
                },
            )
            save_node_state(pid, node.name, shared)
            raise StepFailure(node.name, exc) from exc

        completed_at = datetime.now()
        save_step_meta(
            pid,
            node.name,
            {
                "status": "completed",
                "started_at": started_at.isoformat(),
                "completed_at": completed_at.isoformat(),
                "duration_s": round((completed_at - started_at).total_seconds(), 3),
                "retry_attempts": getattr(node.func, "_attempts_taken", 1),
                "error_type": None,
                "error_message": None,
            },
        )
        save_node_checkpoint(pid, node.name, shared, action)
        if (node.cache or getattr(self, "_replay", False)) and not isinstance(node, MapNode):
            _store_cache(node, shared, action, cache_key)
        self._default_on_done(node.name, (completed_at - started_at).total_seconds())
        return action, True

    async def _run_split(
        self, pid: str, source: Node, shared: BaseModel, mode: str, force_run: bool
    ) -> Node | None:
        """Run all split targets concurrently. Returns the join node."""
        results = await asyncio.gather(
            *[self._run_one(pid, node, shared, mode, force_run) for node in source.split_targets],
            return_exceptions=True,
        )

        # Re-raise first exception after all branches have had a chance to run
        for exc in results:
            if isinstance(exc, BaseException):
                raise exc

        # The join node is the default transition of any split target
        for node in source.split_targets:
            join = node.transitions.get("default")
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
            order = load_run_metadata(self.pid) or []
            at = next((n for n in order if not node_has_checkpoint(self.pid, n)), None)
        if at is None:
            raise TideLockError(f"run {self.pid} has no incomplete node to fork at")
        new_pid = branch_run(self.pid, at)
        patches = {**(edits or {}), **(set_values or {})}
        if patches:
            order = load_run_metadata(new_pid) or []
            predecessor = _predecessor_node(order, at, new_pid)
            if predecessor is None:
                raise TideLockError(
                    f"cannot apply edits forking at first node '{at}': no predecessor checkpoint"
                )
            apply_state_edits(new_pid, predecessor, patches)
        return Run(pid=new_pid, status="forked", flow=self.flow, _resume_from=at)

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
        return show_run(self.pid, node)

    def diff(self, other: Run | str) -> str:
        """Return a per-node field diff between this run and *other* (Run or pid/ref)."""
        other_pid = other.pid if isinstance(other, Run) else resolve_run_ref(str(other))
        return diff_runs(self.pid, other_pid)


def get_run(ref: str, flow: Flow | None = None) -> Run:
    """Resolve a ref ("last", "last-failed", pid) to a Run handle without executing."""
    pid = resolve_run_ref(ref)
    summary = load_run_summary(pid) or {}
    return Run(
        pid=pid,
        status=str(summary.get("status", "unknown")),
        flow=flow or _flow_instance,
        cost_usd=float(summary.get("cost_usd") or 0.0),
    )


def list_runs() -> list[Run]:
    """Return Run handles for every stored run, oldest first."""
    return [get_run(pid) for pid in _list_run_ids()]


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


def _predecessor_node(order: list[str], target: str, pid: str) -> str | None:
    if target not in order:
        return None
    for name in reversed(order[: order.index(target)]):
        if node_has_checkpoint(pid, name):
            return name
    return None


def _cache_key(node: Node, shared: BaseModel) -> str:
    payload: dict[str, Any] = {}
    for key in shared.model_fields:
        value = getattr(shared, key)
        if isinstance(value, pd.DataFrame):
            payload[key] = {"__dataframe__": [list(value.shape), [str(c) for c in value.columns]]}
        else:
            payload[key] = value
    raw = json.dumps({"node": node.name, "state": payload}, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


def _load_cache(node: Node, shared: BaseModel) -> tuple[str, str | None, dict[str, Any] | None]:
    key = _cache_key(node, shared)
    path = os.path.join(RUNS_DIR, "_cache", node.name, f"{key}.msgpack")
    if not os.path.exists(path):
        return key, None, None
    try:
        with open(path, "rb") as f:
            _stored_key, action, fields = msgpack.unpackb(f.read(), raw=False)
    except Exception:
        return key, None, None
    return key, str(action), dict(fields)


def _store_cache(node: Node, shared: BaseModel, action: str, key: str | None) -> None:
    if key is None:
        key = _cache_key(node, shared)
    fields: dict[str, Any] = {}
    for field_name in shared.model_fields:
        value = getattr(shared, field_name)
        if value is None or isinstance(value, pd.DataFrame):
            continue
        try:
            msgpack.packb(value, use_bin_type=True)
        except Exception:
            continue
        fields[field_name] = value
    path = os.path.join(RUNS_DIR, "_cache", node.name, f"{key}.msgpack")
    _atomic_write_bytes(path, msgpack.packb([key, action, fields], use_bin_type=True))


# --- 2. STATE PERSISTENCE HELPERS ---
def _ordered_node_names(start: Node) -> list[str]:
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
        for split_node in node.split_targets:
            queue.append(split_node)
        for action in sorted(node.transitions):
            queue.append(node.transitions[action])
    return order


def save_run_metadata(pid: str, nodes: list[str], fingerprint: str | None = None) -> None:
    """Write run metadata (node order + status) to ``metadata.json``.

    If the file already exists (e.g. on resume) this is a no-op, except that
    a missing fingerprint is filled in.
    """
    pid_dir = os.path.join(RUNS_DIR, pid)
    os.makedirs(pid_dir, exist_ok=True)
    metadata_path = os.path.join(pid_dir, "metadata.json")
    if os.path.exists(metadata_path):
        if fingerprint:
            existing_summary = load_run_summary(pid) or {}
            if not existing_summary.get("fingerprint"):
                update_run_metadata(pid, fingerprint=fingerprint)
        return
    data: dict[str, Any] = {
        "nodes": nodes,
        "status": "running",
        "started_at": datetime.now().isoformat(),
        "completed_at": None,
        "duration_s": None,
        "cost_usd": 0.0,
    }
    if fingerprint:
        data["fingerprint"] = fingerprint
    _atomic_write_bytes(metadata_path, json.dumps(data, indent=2).encode())


def update_run_metadata(pid: str, **fields: Any) -> None:
    """Patch specific fields in ``metadata.json``."""
    metadata_path = os.path.join(RUNS_DIR, pid, "metadata.json")
    if not os.path.exists(metadata_path):
        return
    with open(metadata_path) as f:
        data = json.load(f)
    data.update(fields)
    _atomic_write_bytes(metadata_path, json.dumps(data, indent=2).encode())


def load_run_metadata(pid: str) -> list[str] | None:
    """Return the ordered node list for a run, or None if metadata is missing."""
    metadata_path = os.path.join(RUNS_DIR, pid, "metadata.json")
    if not os.path.exists(metadata_path):
        return None
    with open(metadata_path) as f:
        data = json.load(f)
    nodes = data.get("nodes")
    if not isinstance(nodes, list):
        return None
    return nodes


def load_run_summary(pid: str) -> dict | None:
    """Return the full metadata dict for a run, or None if missing."""
    metadata_path = os.path.join(RUNS_DIR, pid, "metadata.json")
    if not os.path.exists(metadata_path):
        return None
    with open(metadata_path) as f:
        return json.load(f)


def save_dataframe_checkpoint(df: pd.DataFrame, path: str) -> None:
    """Write *df* to *path* as SQLite, atomically, with a dtype sidecar.

    Layout: table ``data`` (the frame, index included) plus
    ``_tidelock_meta``/``_tidelock_dtypes`` recording column labels and
    dtypes so datetimes, nullable ints, bools, etc. round-trip — the
    property CSV checkpoints lacked. The file is written to a temp name
    in the same directory and `os.replace`d into place.
    """
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-", suffix=".db")
    os.close(fd)
    try:
        con = sqlite3.connect(tmp)
        try:
            con.execute("CREATE TABLE _tidelock_meta (key TEXT PRIMARY KEY, value TEXT)")
            columns_meta = [{"kind": type(c).__name__, "value": str(c)} for c in df.columns]
            meta = {
                "columns_json": json.dumps(columns_meta),
                "index_name": json.dumps(df.index.name),
                "index_dtype": json.dumps(str(df.index.dtype)),
            }
            con.executemany("INSERT INTO _tidelock_meta (key, value) VALUES (?, ?)", meta.items())
            con.execute("CREATE TABLE _tidelock_dtypes (pos INTEGER, dtype TEXT)")
            con.executemany(
                "INSERT INTO _tidelock_dtypes (pos, dtype) VALUES (?, ?)",
                [(pos, str(dtype)) for pos, dtype in enumerate(df.dtypes)],
            )
            if len(df.columns) > 0:
                df.to_sql("data", con, index=True, if_exists="replace")
            con.commit()
        finally:
            con.close()
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def load_dataframe_checkpoint(path: str) -> pd.DataFrame:
    """Read a DataFrame written by :func:`save_dataframe_checkpoint`."""
    con = sqlite3.connect(f"{Path(path).resolve().as_uri()}?mode=ro", uri=True)
    try:
        tables = {
            row[0] for row in con.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        meta: dict[str, Any] = {}
        dtypes: list[str] = []
        if "_tidelock_meta" in tables:
            meta = {
                k: json.loads(v) for k, v in con.execute("SELECT key, value FROM _tidelock_meta")
            }
        if "_tidelock_dtypes" in tables:
            dtypes = [
                row[0] for row in con.execute("SELECT dtype FROM _tidelock_dtypes ORDER BY pos")
            ]
        if "data" not in tables:
            df = pd.DataFrame()
        else:
            sql_cols = [row[1] for row in con.execute('PRAGMA table_info("data")')]
            index_name = meta.get("index_name") or "index"
            index_col = index_name if index_name in sql_cols else sql_cols[0]
            df = pd.read_sql('SELECT * FROM "data"', con, index_col=index_col)
    finally:
        con.close()
    columns_meta = meta.get("columns_json") or []
    if len(columns_meta) == len(df.columns):
        labels = [
            int(m["value"]) if m.get("kind") == "int" else m.get("value") for m in columns_meta
        ]
        df.columns = pd.Index(labels)
    for pos, dtype in enumerate(dtypes):
        if pos < len(df.columns):
            with contextlib.suppress(ValueError, TypeError, AttributeError):
                converted = df.iloc[:, pos].astype(dtype)
                if df.columns.is_unique:
                    df[df.columns[pos]] = converted
                else:
                    df.iloc[:, pos] = converted.values
    index_dtype = meta.get("index_dtype")
    if index_dtype:
        with contextlib.suppress(ValueError, TypeError):
            df.index = df.index.astype(index_dtype)
    df.index.name = meta.get("index_name")
    return df


def save_node_state(pid: str, node_name: str, shared: BaseModel) -> None:
    """Serialize all non-None state fields for a node.

    Does not write the routing action (use ``save_node_checkpoint`` for that).
    """
    node_dir = os.path.join(RUNS_DIR, pid, node_name)
    os.makedirs(node_dir, exist_ok=True)
    for key in shared.model_fields:
        value = getattr(shared, key)
        if value is None:
            continue
        if isinstance(value, pd.DataFrame):
            sqlite_path = os.path.join(node_dir, f"{key}.sqlite")
            csv_path = os.path.join(node_dir, f"{key}.csv")
            try:
                save_dataframe_checkpoint(value, sqlite_path)
                with contextlib.suppress(OSError):
                    os.unlink(csv_path)  # stale legacy file from an earlier checkpoint
            except Exception:
                # Exotic frames SQLite/pandas refuse (duplicate column names,
                # 0-column frames with rows, …) fall back to the legacy CSV
                # encoding so checkpointing never fails on frame shape alone.
                tmp_csv = os.path.join(node_dir, f".tmp-{key}.csv")
                value.to_csv(tmp_csv, index=True)
                os.replace(tmp_csv, csv_path)
                with contextlib.suppress(OSError):
                    os.unlink(sqlite_path)
        else:
            _atomic_write_bytes(
                os.path.join(node_dir, f"{key}.msgpack"),
                msgpack.packb(value, use_bin_type=True),
            )


def save_node_checkpoint(pid: str, node_name: str, shared: BaseModel, action: str) -> None:
    """Persist both the routing action and the full node state to disk."""
    node_dir = os.path.join(RUNS_DIR, pid, node_name)
    os.makedirs(node_dir, exist_ok=True)
    _atomic_write_bytes(
        os.path.join(node_dir, "_action.msgpack"),
        msgpack.packb(action, use_bin_type=True),
    )
    save_node_state(pid, node_name, shared)


def load_node_checkpoint(
    pid: str, node_name: str, shared: BaseModel, *, validate: bool = True
) -> str:
    """Restore state from disk for a completed node and validate it.

    Returns the routing action that was persisted. When *validate* is true
    (default) the restored fields are run through the state's Pydantic
    model, so a checkpoint that no longer matches the schema fails loudly
    here — naming the node — instead of mysteriously downstream.
    DataFrame fields are exempt from revalidation — the DataFrame itself
    is the value; its dtypes are restored from the SQLite sidecar.
    Legacy CSV DataFrame checkpoints (pre-SQLite runs) still load.
    """
    node_dir = os.path.join(RUNS_DIR, pid, node_name)
    loaded: dict[str, Any] = {}
    for csv_file in glob.glob(os.path.join(node_dir, "*.csv")):
        key = os.path.splitext(os.path.basename(csv_file))[0]
        loaded[key] = pd.read_csv(csv_file, index_col=0)
    for db_file in glob.glob(os.path.join(node_dir, "*.sqlite")):
        key = os.path.splitext(os.path.basename(db_file))[0]
        loaded[key] = load_dataframe_checkpoint(db_file)
    for m_file in glob.glob(os.path.join(node_dir, "*.msgpack")):
        key = os.path.splitext(os.path.basename(m_file))[0]
        if key in ("_action", "_meta"):
            continue
        with open(m_file, "rb") as f:
            loaded[key] = msgpack.unpackb(f.read(), raw=False)
    for key, value in loaded.items():
        setattr(shared, key, value)
    if validate:
        try:
            merged = dict(shared.model_dump())
            merged.update({k: v for k, v in loaded.items() if not isinstance(v, pd.DataFrame)})
            validated = type(shared).model_validate(merged)
        except Exception as exc:
            raise TideLockError(
                f"checkpoint for node '{node_name}' in run {pid} no longer validates "
                f"against {type(shared).__name__}: {exc}. "
                "Inspect it with `tidelock show <pid> <node>`; the state schema may have changed."
            ) from exc
        for key in loaded:
            if not isinstance(loaded[key], pd.DataFrame):
                setattr(shared, key, getattr(validated, key))
    with open(os.path.join(node_dir, "_action.msgpack"), "rb") as f:
        action: str = msgpack.unpackb(f.read(), raw=False)
        return action


def load_checkpoint_fields(pid: str, node_name: str) -> dict[str, Any]:
    """Return a node's checkpointed fields as a plain dict (no state object)."""
    node_dir = os.path.join(RUNS_DIR, pid, node_name)
    fields: dict[str, Any] = {}
    if not os.path.isdir(node_dir):
        return fields
    for csv_file in sorted(glob.glob(os.path.join(node_dir, "*.csv"))):
        key = os.path.splitext(os.path.basename(csv_file))[0]
        fields[key] = pd.read_csv(csv_file, index_col=0)
    for db_file in sorted(glob.glob(os.path.join(node_dir, "*.sqlite"))):
        key = os.path.splitext(os.path.basename(db_file))[0]
        fields[key] = load_dataframe_checkpoint(db_file)
    for m_file in sorted(glob.glob(os.path.join(node_dir, "*.msgpack"))):
        key = os.path.splitext(os.path.basename(m_file))[0]
        if key in ("_action", "_meta"):
            continue
        with open(m_file, "rb") as f:
            fields[key] = msgpack.unpackb(f.read(), raw=False)
    return fields


def _short_repr(value: Any, limit: int = 80) -> str:
    if isinstance(value, pd.DataFrame):
        return f"DataFrame[{value.shape[0]} rows x {value.shape[1]} cols]"
    text = repr(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def show_run(pid: str, node_name: str | None = None) -> str:
    """Render a run summary, or one node's checkpoint fields + metadata."""
    pid = resolve_run_ref(pid)
    summary = load_run_summary(pid) or {}
    order = load_run_metadata(pid) or []
    if node_name is not None:
        fields = load_checkpoint_fields(pid, node_name)
        meta = load_step_meta(pid, node_name) or {}
        lines = [
            f"{pid} :: {node_name}",
            f"status: {meta.get('status', 'unknown')}  duration: {meta.get('duration_s')}s",
        ]
        if meta.get("error_type"):
            lines.append(f"error: {meta['error_type']}: {meta.get('error_message')}")
        if not fields:
            lines.append("(no checkpointed fields — node has not completed)")
        for key in sorted(fields):
            lines.append(f"{key} = {_short_repr(fields[key], limit=200)}")
        return "\n".join(lines)
    lines = [
        f"Run {pid}  [{summary.get('status', 'unknown')}]  "
        f"started {summary.get('started_at')}  cost ${float(summary.get('cost_usd') or 0):.2f}"
    ]
    for name in order:
        meta = load_step_meta(pid, name) or {}
        mark = (
            "✓"
            if node_has_checkpoint(pid, name)
            else ("✗" if meta.get("status") == "failed" else "·")
        )
        extra = f"  {meta['duration_s']}s" if meta.get("duration_s") is not None else ""
        cached = "  ↺ cached" if meta.get("cached") else ""
        lines.append(f"{mark} {name}{extra}{cached}")
    return "\n".join(lines)


def diff_runs(pid_a: str, pid_b: str) -> str:
    """Return a per-node, per-field diff between two runs' checkpoints."""
    pid_a = resolve_run_ref(pid_a)
    pid_b = resolve_run_ref(pid_b)
    order = load_run_metadata(pid_a) or load_run_metadata(pid_b) or []
    extra = [n for n in (load_run_metadata(pid_b) or []) if n not in order]
    lines: list[str] = []
    for name in [*order, *extra]:
        fields_a = load_checkpoint_fields(pid_a, name)
        fields_b = load_checkpoint_fields(pid_b, name)
        if not fields_a and not fields_b:
            continue
        a_done = node_has_checkpoint(pid_a, name)
        b_done = node_has_checkpoint(pid_b, name)
        if a_done != b_done:
            missing = pid_b if a_done else pid_a
            lines.append(f"{name}: not run in {missing}")
            continue
        changed = [
            key
            for key in sorted(set(fields_a) | set(fields_b))
            if _short_repr(fields_a.get(key), limit=1000)
            != _short_repr(fields_b.get(key), limit=1000)
        ]
        if not changed:
            continue
        lines.append(f"{name}:")
        for key in changed:
            lines.append(
                f"  {key}: {_short_repr(fields_a.get(key))}  →  {_short_repr(fields_b.get(key))}"
            )
    if not lines:
        # Distinguish "runs differ in shape" from "genuinely identical".
        only_a = [
            n for n in order if node_has_checkpoint(pid_a, n) and not node_has_checkpoint(pid_b, n)
        ]
        only_b = [
            n for n in order if node_has_checkpoint(pid_b, n) and not node_has_checkpoint(pid_a, n)
        ]
        if only_a or only_b:
            bits = []
            if only_a:
                bits.append(f"only in {pid_a}: {', '.join(only_a)}")
            if only_b:
                bits.append(f"only in {pid_b}: {', '.join(only_b)}")
            return "\n".join(bits)
        return f"(no differences between {pid_a} and {pid_b})"
    return "\n".join(lines)


def apply_state_edits(pid: str, node_name: str, edits: dict[str, Any]) -> dict[str, Any]:
    """Patch msgpack fields of a checkpoint in place; return the old values.

    DataFrame fields cannot be patched this way and are rejected with a
    clear error — edit those in code, or branch from an earlier node.
    """
    pid = resolve_run_ref(pid)
    node_dir = os.path.join(RUNS_DIR, pid, node_name)
    old_values: dict[str, Any] = {}
    for key, value in edits.items():
        dataframe_path = os.path.join(node_dir, f"{key}.sqlite")
        legacy_csv_path = os.path.join(node_dir, f"{key}.csv")
        if os.path.exists(dataframe_path) or os.path.exists(legacy_csv_path):
            raise TideLockError(
                f"field '{key}' is a DataFrame checkpoint and cannot be edited as a value"
            )
        msgpack_path = os.path.join(node_dir, f"{key}.msgpack")
        if os.path.exists(msgpack_path):
            with open(msgpack_path, "rb") as f:
                old_values[key] = msgpack.unpackb(f.read(), raw=False)
        _atomic_write_bytes(msgpack_path, msgpack.packb(value, use_bin_type=True))
    return old_values


def edit_checkpoint_state(pid: str, node_name: str, *, editor: str | None = None) -> dict[str, Any]:
    """Open a checkpoint's msgpack fields as JSON in $EDITOR; apply on save.

    Returns {field: (old, new)} for fields that changed. Aborts cleanly
    (no writes) if the editor fails or the JSON is invalid.
    """
    pid = resolve_run_ref(pid)
    fields = {
        k: v
        for k, v in load_checkpoint_fields(pid, node_name).items()
        if not isinstance(v, pd.DataFrame)
    }
    editor_cmd = editor or os.environ.get("EDITOR") or "vi"
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tmp:
        json.dump(fields, tmp, indent=2, default=str)
        tmp_path = tmp.name
    try:
        typer.echo(
            f"Editing {pid}::{node_name} ({len(fields)} fields; "
            "DataFrame fields are not editable here)"
        )
        completed = subprocess.run([editor_cmd, tmp_path], check=False)
        if completed.returncode != 0:
            typer.secho("Editor exited non-zero; no changes applied.", fg=typer.colors.YELLOW)
            return {}
        with open(tmp_path) as f:
            edited = json.load(f)
    except (json.JSONDecodeError, OSError) as exc:
        typer.secho(f"Could not apply edits ({exc}); no changes applied.", fg=typer.colors.YELLOW)
        return {}
    finally:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
    unknown = set(edited) - set(fields)
    if unknown:
        typer.secho(f"Ignoring unknown fields: {sorted(unknown)}", fg=typer.colors.YELLOW)
    changed = {k: v for k, v in edited.items() if k in fields and fields[k] != v}
    if not changed:
        typer.echo("No changes.")
        return {}
    apply_state_edits(pid, node_name, changed)
    diff = {k: (fields[k], changed[k]) for k in changed}
    for key, (old, new) in diff.items():
        typer.echo(f"  {key}: {_short_repr(old)} → {_short_repr(new)}")
    return diff


def save_step_meta(pid: str, node_name: str, meta: dict[str, Any]) -> None:
    """Persist step execution metadata (timing, status, errors) to disk."""
    node_dir = os.path.join(RUNS_DIR, pid, node_name)
    os.makedirs(node_dir, exist_ok=True)
    _atomic_write_bytes(
        os.path.join(node_dir, "_meta.msgpack"),
        msgpack.packb(meta, use_bin_type=True),
    )


def load_step_meta(pid: str, node_name: str) -> dict[str, Any] | None:
    """Load step execution metadata from disk, or None if unavailable."""
    path = os.path.join(RUNS_DIR, pid, node_name, "_meta.msgpack")
    if not os.path.exists(path):
        return None
    with open(path, "rb") as f:
        return msgpack.unpackb(f.read(), raw=False)


def node_has_checkpoint(pid: str, node_name: str) -> bool:
    """Return True when a checkpoint file exists for *node_name* in *pid*."""
    return os.path.exists(os.path.join(RUNS_DIR, pid, node_name, "_action.msgpack"))


def branch_run(source_pid: str, from_node: str) -> str:
    """Create a new run from *source_pid*, copying checkpoints up to *from_node*.

    The source run is never modified. The new run gets its own PID and
    starts with state restored from the completed nodes before *from_node*.
    """
    source_pid = resolve_run_ref(source_pid)
    order = load_run_metadata(source_pid)
    if not order:
        typer.secho(
            f"❌ Error: Run '{source_pid}' has no metadata.json; cannot branch.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1)
    if from_node not in order:
        typer.secho(
            f"❌ Error: Node '{from_node}' is not in this run's graph.", fg=typer.colors.RED
        )
        raise typer.Exit(code=1)

    new_pid = _new_pid()
    new_dir = os.path.join(RUNS_DIR, new_pid)
    os.makedirs(new_dir, exist_ok=True)

    shutil.copy2(
        os.path.join(RUNS_DIR, source_pid, "metadata.json"), os.path.join(new_dir, "metadata.json")
    )

    # Copy every checkpoint that is NOT downstream of from_node. (The old
    # BFS-prefix rule dropped completed split siblings that happen to
    # sort after from_node, forcing wasteful — and surprising — re-runs.)
    downstream: set[str] | None = None
    flow = _registered_flow()
    if flow is not None and set(flow.node_order) == set(order):
        by_name = {n.name: n for n in flow.nodes}
        if from_node in by_name:
            downstream = set()
            stack = [by_name[from_node]]
            while stack:
                current = stack.pop()
                if current.name in downstream:
                    continue
                downstream.add(current.name)
                stack.extend(current.split_targets)
                stack.extend(current.transitions.values())
    copy_nodes = (
        [n for n in order if n not in downstream]
        if downstream is not None
        else order[: order.index(from_node)]
    )
    for node_name in copy_nodes:
        if not node_has_checkpoint(source_pid, node_name):
            continue
        shutil.copytree(
            os.path.join(RUNS_DIR, source_pid, node_name),
            os.path.join(new_dir, node_name),
        )

    typer.echo(f"↪️  Branched '{source_pid}' → '{new_pid}' (resume from '{from_node}')")
    return new_pid


def list_run_nodes(pid: str, *, checkpointed_only: bool = True) -> list[str]:
    """Return node names for *pid*, optionally filtering to checkpointed ones."""
    pid = resolve_run_ref(pid)
    pid_dir = os.path.join(RUNS_DIR, pid)
    if not os.path.exists(pid_dir):
        typer.secho(f"❌ Error: PID '{pid}' not found.", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1)

    checkpointed = {d for d in os.listdir(pid_dir) if os.path.isdir(os.path.join(pid_dir, d))}
    order = load_run_metadata(pid)
    if order:
        if checkpointed_only:
            return [name for name in order if name in checkpointed]
        return order
    return sorted(checkpointed)


def prompt_select_node(pid: str, message: str, *, checkpointed_only: bool = True) -> str | None:
    """Show an interactive ``questionary`` list of nodes and return the selection."""
    pid = resolve_run_ref(pid)
    nodes = list_run_nodes(pid, checkpointed_only=checkpointed_only)
    if not nodes:
        typer.echo("⚠️ No node serialization tracking folders discovered for this run.")
        return None

    order = load_run_metadata(pid) or nodes
    index_by_name = {name: idx for idx, name in enumerate(order)}

    choices = []
    for node in nodes:
        meta = load_step_meta(pid, node)
        has_checkpoint = node_has_checkpoint(pid, node)

        if meta and meta.get("status") == "failed":
            name_style = "class:failed"
        elif has_checkpoint:
            name_style = "class:completed"
        else:
            name_style = "class:pending"

        duration = meta.get("duration_s") if meta else None
        duration_str = f"  {duration:.2f}s" if duration is not None else ""

        choices.append(
            questionary.Choice(
                title=[
                    (name_style, f"{index_by_name[node]}.{node}"),
                    ("class:duration", duration_str),
                ],
                value=node,
            )
        )

    style = questionary.Style(
        [
            ("completed", "fg:ansigreen bold"),
            ("failed", "fg:ansired bold"),
            ("pending", "fg:ansiyellow"),
            ("duration", "fg:#666666"),
        ]
    )

    return questionary.select(
        message,
        choices=choices,
        style=style,
        use_search_filter=True,
        use_jk_keys=False,
    ).ask()


# --- 3. THE FRAMEWORK DECORATORS ---


def _retry_warn(step_name: str, attempt: int, exc: Exception, wait: float, total: int) -> None:
    typer.secho(
        f"  ⟳ retrying {step_name} — attempt {attempt}/{total} — "
        f"{type(exc).__name__}: {exc}  (again in {wait:.1f}s)",
        fg=typer.colors.YELLOW,
        err=True,
    )


def _normalise_fields(fields: Any) -> tuple[str, ...]:
    if fields is None:
        return ()
    if isinstance(fields, (str, FieldRef)):
        fields = (fields,)
    return tuple(f.name if isinstance(f, FieldRef) else str(f) for f in fields)


def requires(*fields: Any) -> Callable[[Any], Any]:
    """Decorator: fail fast if any named state field is missing/empty.

    Usable above or below @step, and equivalently via
    ``@step(requires=[...])``. Accepts strings or FieldRefs
    (``State.findings``).
    """
    names = _normalise_fields(fields if len(fields) != 1 else fields[0])

    def wrap(target: Any) -> Any:
        return _apply_contract(target, requires=names)

    return wrap


def ensures(*fields: Any) -> Callable[[Any], Any]:
    """Decorator: fail if any named state field is still empty after the step."""
    names = _normalise_fields(fields if len(fields) != 1 else fields[0])

    def wrap(target: Any) -> Any:
        return _apply_contract(target, ensures=names)

    return wrap


def _apply_contract(
    target: Any, *, requires: tuple[str, ...] = (), ensures: tuple[str, ...] = ()
) -> Any:
    if isinstance(target, Node):
        target.requires = target.requires + tuple(requires)
        target.ensures = target.ensures + tuple(ensures)
        return target

    async def async_wrapped(shared: Any) -> Any:
        _check_contracts(requires, shared, target.__name__, "requires")
        result = await target(shared)
        _check_contracts(ensures, shared, target.__name__, "ensures")
        return result

    def sync_wrapped(shared: Any) -> Any:
        _check_contracts(requires, shared, target.__name__, "requires")
        result = target(shared)
        _check_contracts(ensures, shared, target.__name__, "ensures")
        return result

    wrapped = async_wrapped if asyncio.iscoroutinefunction(target) else sync_wrapped
    wrapped.__name__ = target.__name__
    wrapped.__doc__ = target.__doc__
    wrapped.__annotations__ = getattr(target, "__annotations__", {})
    return wrapped


def approve(prompt: str, *, default: bool = True) -> bool:
    """Ask a human yes/no question from inside a step.

    On a TTY this prompts; in non-interactive runs (CI, piped stdin) it
    logs and returns *default*, so pipelines stay runnable headless.
    """
    if not sys.stdin.isatty():
        typer.echo(f"  ? {prompt} — non-interactive, assuming {'yes' if default else 'no'}")
        return default
    return bool(typer.confirm(f"  ? {prompt}", default=default))


def step(
    name_or_func: Any = None,
    *,
    retries: int = 0,
    retry_delay: float = 1.0,
    retry: RetryPolicy | None = None,
    cache: bool = False,
    requires: Any = (),
    ensures: Any = (),
) -> Any:
    """Declare a pipeline step.

    All of these work::

        @step
        async def gather(s: State): ...

        @step("gather", retries=3, retry_delay=2.0, cache=True)
        async def gather(s: State): ...

        @step(retry=RetryPolicy(attempts=4, delay=1.0, backoff=2.0, on=RateLimitError))
        async def gather(s: State): ...

    With no name argument, the function name is used. ``retries=N`` is
    sugar for ``RetryPolicy(attempts=N+1, delay=retry_delay)``. ``cache=True``
    memoises the step by a hash of its full input state (see README: caches
    are shared across runs under ``.pipeline_runs/_cache/``).
    """
    if retry is None and retries:
        retry = RetryPolicy(attempts=retries + 1, delay=retry_delay)
    req_names = _normalise_fields(requires)
    ens_names = _normalise_fields(ensures)

    def decorator(func: Callable[..., Any]) -> Node:
        step_name = name_or_func if isinstance(name_or_func, str) else func.__name__

        def _warn(attempt: int, exc: Exception, wait: float, total: int) -> None:
            _retry_warn(step_name, attempt, exc, wait, total)

        def _next_wait(current: float) -> float:
            assert retry is not None
            w = current * retry.backoff
            if retry.jitter:
                w += w * random.uniform(-retry.jitter, retry.jitter)
            return w

        node_kwargs: dict[str, Any] = {
            "cache": cache,
            "requires": req_names,
            "ensures": ens_names,
        }
        if retry is None:
            return Node(step_name, func, **node_kwargs)
        if asyncio.iscoroutinefunction(func):
            node = _build_async_retry(step_name, func, retry, _warn, _next_wait)
        else:
            node = _build_sync_retry(step_name, func, retry, _warn, _next_wait)
        node.cache = cache
        node.requires = req_names
        node.ensures = ens_names
        node.state_cls = _infer_state_cls(func)
        return node

    if callable(name_or_func):
        return decorator(name_or_func)
    return decorator


def _build_async_retry(
    name: str,
    func: Callable[..., Any],
    policy: RetryPolicy,
    warn: Callable[[int, Exception, float, int], None],
    next_wait: Callable[[float], float],
) -> Node:
    """Wrap an async step function with retry logic."""

    async def wrapped(shared: Any) -> Any:
        wait = policy.delay
        for attempt in range(1, policy.attempts + 1):
            try:
                result = await func(shared)
                wrapped._attempts_taken = attempt
                return result
            except policy.on as exc:
                wrapped._attempts_taken = attempt
                if attempt == policy.attempts:
                    raise
                warn(attempt, exc, wait, policy.attempts)
                await asyncio.sleep(wait)
                wait = next_wait(wait)

    wrapped.__name__ = func.__name__
    wrapped.__annotations__ = getattr(func, "__annotations__", {})
    wrapped._attempts_taken = 1
    return Node(name, wrapped, retry=policy, state_cls=_infer_state_cls(func))


def _build_sync_retry(
    name: str,
    func: Callable[..., Any],
    policy: RetryPolicy,
    warn: Callable[[int, Exception, float, int], None],
    next_wait: Callable[[float], float],
) -> Node:
    """Wrap a synchronous step function with retry logic."""

    def wrapped(shared: Any) -> Any:
        wait = policy.delay
        for attempt in range(1, policy.attempts + 1):
            try:
                result = func(shared)
                wrapped._attempts_taken = attempt
                return result
            except policy.on as exc:
                wrapped._attempts_taken = attempt
                if attempt == policy.attempts:
                    raise
                warn(attempt, exc, wait, policy.attempts)
                time.sleep(wait)
                wait = next_wait(wait)

    wrapped.__name__ = func.__name__
    wrapped.__annotations__ = getattr(func, "__annotations__", {})
    wrapped._attempts_taken = 1
    return Node(name, wrapped, retry=policy, state_cls=_infer_state_cls(func))


def _tool_schema(fn: Callable[..., Any]) -> dict[str, Any]:
    try:
        params = [
            p.name
            for p in inspect.signature(fn).parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
        ]
    except (TypeError, ValueError):
        params = []
    description = (inspect.getdoc(fn) or "").splitlines()[0] if inspect.getdoc(fn) else ""
    return {"name": fn.__name__, "description": description, "parameters": params}


def agent(
    *,
    model: Callable[..., Any],
    tools: Any = (),
    max_steps: int = 8,
    into: FieldRef | str | None = None,
    name: str | None = None,
    cache: bool = False,
) -> Callable[[Callable[..., Any]], Node]:
    """Declare a contained agent-loop step. The decorated body is never called.

    The docstring is the system prompt (``{field}`` / ``{s.field}`` are
    filled from shared state), and the final assistant text is written to
    the *into* field. This keeps the LLM loop inside one checkpointed node
    while the graph around it stays deterministic.

    *model* is any callable ``model(messages, tool_schemas)`` (sync or
    async) returning either a string, or a dict like::

        {"content": "...", "tool_calls": [{"name": "search", "args": {"q": "..."}}],
         "usage": {"cost_usd": 0.01}}

    Adapt any provider SDK to that shape in ~10 lines. Tools are plain
    callables, invoked as ``tool(**args)``; their schemas are generated
    from name/docstring/signature. The loop is capped at *max_steps*
    tool rounds and raises AgentError past the cap.
    """
    tool_list = list(tools or ())
    schemas = [_tool_schema(t) for t in tool_list]
    tools_by_name = {t.__name__: t for t in tool_list}
    into_name = into.name if isinstance(into, FieldRef) else (str(into) if into else None)

    def decorator(func: Callable[..., Any]) -> Node:
        # Guard against the classic mistake of writing a real body.
        try:
            import ast as _ast
            import textwrap as _textwrap

            tree = _ast.parse(_textwrap.dedent(inspect.getsource(func)))
            fn_node = next(n for n in _ast.walk(tree) if isinstance(n, _ast.FunctionDef))
            body = [
                s
                for s in fn_node.body
                if not (
                    isinstance(s, _ast.Expr)
                    and isinstance(s.value, _ast.Constant)
                    and isinstance(s.value.value, str)
                )
            ]
            non_trivial = [
                s
                for s in body
                if not isinstance(s, _ast.Pass)
                and not (
                    isinstance(s, _ast.Expr)
                    and isinstance(s.value, _ast.Constant)
                    and s.value.value is Ellipsis
                )
            ]
            if non_trivial:
                raise TideLockError(
                    f"@agent function '{func.__name__}' has a body, which would never run. "
                    "Put instructions in the docstring, or use @step for normal code."
                )
        except (OSError, TypeError, StopIteration):
            pass
        prompt_template = inspect.getdoc(func) or ""
        state_cls = _infer_state_cls(func)

        async def runner(shared: Any) -> None:
            values = {
                k: v for k, v in shared.model_dump().items() if not isinstance(v, pd.DataFrame)
            }
            values["s"] = types.SimpleNamespace(**values)
            try:
                system_prompt = prompt_template.format_map(values)
            except (KeyError, IndexError, ValueError) as exc:
                raise AgentError(
                    f"agent '{func.__name__}' prompt references a missing state field: {exc}"
                ) from exc
            messages: list[dict[str, Any]] = [{"role": "system", "content": system_prompt}]
            final_text = ""
            for _round in range(max_steps):
                response = model(messages, schemas)
                if inspect.isawaitable(response):
                    response = await response
                if isinstance(response, str):
                    final_text = response
                    break
                if not isinstance(response, dict):
                    raise AgentError(
                        f"model for agent '{func.__name__}' must return str or dict, "
                        f"got {type(response).__name__}"
                    )
                usage = response.get("usage") or {}
                if isinstance(usage, dict) and usage.get("cost_usd"):
                    record_cost(float(usage["cost_usd"]))
                tool_calls = response.get("tool_calls") or []
                if not tool_calls:
                    final_text = str(response.get("content") or "")
                    break
                messages.append(
                    {
                        "role": "assistant",
                        "content": str(response.get("content") or ""),
                        "tool_calls": tool_calls,
                    }
                )
                for call in tool_calls:
                    tool_name = call.get("name")
                    tool_fn = tools_by_name.get(tool_name)
                    if tool_fn is None:
                        raise AgentError(
                            f"agent '{func.__name__}' model called unknown tool '{tool_name}'"
                        )
                    tool_result = tool_fn(**(call.get("args") or {}))
                    if inspect.isawaitable(tool_result):
                        tool_result = await tool_result
                    messages.append(
                        {"role": "tool", "name": tool_name, "content": str(tool_result)}
                    )
            else:
                raise AgentError(
                    f"agent '{func.__name__}' exceeded max_steps={max_steps} tool rounds"
                )
            target = into_name
            if target is None and "agent_output" in getattr(shared, "model_fields", {}):
                target = "agent_output"
            if target is None:
                raise AgentError(
                    f"agent '{func.__name__}' needs into=<field> (or an 'agent_output' "
                    "state field) to store its result"
                )
            setattr(shared, target, final_text)

        runner.__name__ = func.__name__
        return Node(
            name or func.__name__,
            runner,
            cache=cache,
            state_cls=state_cls,
            agent_config={
                "model": model,
                "tools": tool_list,
                "max_steps": max_steps,
                "into": into_name,
            },
        )

    return decorator


def pipeline() -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator that registers a function as the pipeline graph constructor.

    The decorated function should return a :class:`Flow` instance.
    """

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        global _flow_generator
        _flow_generator = func
        return func

    return decorator


# --- 4. TYPER CLI ROUTER ---
cli = typer.Typer(
    help="TideLock: zero-infrastructure pipelines with checkpointing", no_args_is_help=True
)


def _registered_flow() -> Flow | None:
    if _flow_generator:
        return _flow_generator()
    return _flow_instance


def start_flow(
    mode: str,
    pid: str | None = None,
    from_node: str | None = None,
    *,
    budget: float | str | None = None,
    replay: bool = False,
    interactive: bool | None = None,
) -> Run:
    """CLI entry point: execute the registered flow, exit 1 on failure.

    Flow resolution: the ``@pipeline()`` constructor if defined, else the
    most recently constructed Flow at module level. Returns the Run for
    custom CLIs that want to inspect it before exiting.
    """
    if pid is not None and ("@" in pid or pid in ("last", "last-failed")):
        pid = resolve_run_ref(pid)
    display_pid = pid or _new_pid()
    if mode == "resume" and not os.path.exists(os.path.join(RUNS_DIR, display_pid)):
        typer.secho(f"❌ Error: PID '{display_pid}' does not exist.", fg=typer.colors.RED)
        raise typer.Exit(code=1)
    flow_obj = _registered_flow()
    if flow_obj is None:
        typer.secho(
            "❌ Error: No Flow defined. Define `flow = Flow(...)` or an @pipeline() constructor.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1)
    if interactive is None:
        interactive = bool(sys.stdin.isatty())
    typer.echo(f"\n--- TideLock {mode} · PID: {display_pid} ---")
    result = flow_obj.execute(
        mode=mode,
        pid=display_pid,
        from_node=from_node,
        budget=budget,
        replay=replay,
        interactive=interactive,
    )
    if result.status == "completed":
        typer.echo(f"🎉 Completed · {result.pid} · recorded cost ${result.cost_usd:.2f}")
        return result
    if result.failed_node is None and result.error is not None:
        traceback.print_exception(result.error)
    raise typer.Exit(code=1)


def _default_resume_node(pid: str) -> str | None:
    """First failed node, else first node without a checkpoint, else None."""
    order = load_run_metadata(pid) or []
    for name in order:
        meta = load_step_meta(pid, name) or {}
        if meta.get("status") == "failed":
            return name
    for name in order:
        if not node_has_checkpoint(pid, name):
            return name
    return None


@cli.command()
def run(
    budget: str | None = typer.Option(
        None,
        "--budget",
        help="Stop before a step once recorded cost reaches this USD amount (e.g. --budget $5)",
    ),
    replay: bool = typer.Option(
        False, "--replay", help="Replay cached step results where available instead of re-calling"
    ),
):
    """Execute graph from the start node."""
    start_flow("run", budget=budget, replay=replay)


@cli.command()
def resume(
    ref: str = typer.Argument(
        "last", help="Run to resume: PID, 'last', 'last-failed', or 'last@node'"
    ),
    from_node: str | None = typer.Option(
        None,
        "--from-node",
        "-f",
        help="Node to start executing fresh from (default: failed/incomplete node)",
    ),
    edit: bool = typer.Option(
        False,
        "--edit",
        help="Edit the predecessor checkpoint state (JSON in $EDITOR) before resuming",
    ),
    budget: str | None = typer.Option(None, "--budget", help="Recorded-cost budget in USD"),
    replay: bool = typer.Option(
        False, "--replay", help="Replay cached step results where available"
    ),
):
    """Branch a run from a chosen node into a new run (source run is left unchanged)."""
    pid, ref_node = parse_run_ref(ref)
    from_node = from_node or ref_node
    if from_node is None:
        if sys.stdin.isatty():
            from_node = prompt_select_node(
                pid,
                "Select a node to resume from (green=completed, red=not run):",
                checkpointed_only=False,
            )
        else:
            from_node = _default_resume_node(pid)
        if not from_node:
            return
    new_pid = branch_run(pid, from_node)
    if edit:
        order = load_run_metadata(new_pid) or []
        predecessor = _predecessor_node(order, from_node, new_pid)
        if predecessor is None:
            typer.secho(
                "Cannot edit: no predecessor checkpoint before the first node.",
                fg=typer.colors.YELLOW,
            )
        else:
            edit_checkpoint_state(new_pid, predecessor)
    start_flow("resume", new_pid, from_node, budget=budget, replay=replay)


def _most_recent_run() -> str | None:
    """Return the most recently modified run ID under RUNS_DIR, or ``None``."""
    ids = _list_run_ids()
    return ids[-1] if ids else None


@cli.command(name="runs")
def runs_cmd():
    """List stored runs, newest first."""
    ids = _list_run_ids()
    if not ids:
        typer.echo("No runs found in .pipeline_runs/.")
        return
    for pid in reversed(ids):
        summary = load_run_summary(pid) or {}
        order = load_run_metadata(pid) or []
        done = sum(1 for n in order if node_has_checkpoint(pid, n))
        typer.echo(
            f"{pid}  [{summary.get('status', 'unknown')}]  "
            f"{done}/{len(order)} nodes  cost ${float(summary.get('cost_usd') or 0):.2f}  "
            f"started {summary.get('started_at')}"
        )


@cli.command(name="show")
def show_cmd(
    ref: str = typer.Argument("last", help="Run ref: PID, 'last', 'last-failed', or 'last@node'"),
    node: str | None = typer.Argument(None, help="Optional node name to inspect"),
):
    """Show a run summary, or one node's checkpointed state."""
    pid, ref_node = parse_run_ref(ref)
    typer.echo(show_run(pid, node or ref_node))


@cli.command(name="diff")
def diff_cmd(
    ref_a: str = typer.Argument(..., help="First run ref (PID, 'last', 'last-failed')"),
    ref_b: str = typer.Argument(..., help="Second run ref (PID, 'last', 'last-failed')"),
):
    """Show per-node field differences between two runs."""
    typer.echo(diff_runs(ref_a, ref_b))


@cli.command(name="fork")
def fork_cmd(
    ref: str = typer.Argument(..., help="Run ref, optionally 'last@node'"),
    from_node: str | None = typer.Option(None, "--from-node", "-f", help="Node to fork at"),
    set_values: list[str] | None = typer.Option(  # noqa: B008
        None,
        "--set",
        help="Field patch on predecessor checkpoint, e.g. --set topic='\"x\"' (JSON value)",
    ),
    run_after: bool = typer.Option(False, "--run", help="Execute the forked run immediately"),
    budget: str | None = typer.Option(None, "--budget", help="Recorded-cost budget in USD"),
    replay: bool = typer.Option(
        False, "--replay", help="Replay cached step results where available"
    ),
):
    """Branch a run at a node, optionally patching predecessor state."""
    pid, ref_node = parse_run_ref(ref)
    at = from_node or ref_node or _default_resume_node(pid)
    if at is None:
        typer.secho("Could not determine a node to fork at; pass --from-node.", fg=typer.colors.RED)
        raise typer.Exit(code=1)
    edits: dict[str, Any] = {}
    for item in set_values or []:
        if "=" not in item:
            typer.secho(f"Invalid --set {item!r}; expected field=value", fg=typer.colors.RED)
            raise typer.Exit(code=1)
        key, raw = item.split("=", 1)
        try:
            edits[key] = json.loads(raw)
        except json.JSONDecodeError:
            edits[key] = raw
    new_pid = branch_run(pid, at)
    if edits:
        order = load_run_metadata(new_pid) or []
        predecessor = _predecessor_node(order, at, new_pid)
        if predecessor is None:
            typer.secho(
                "Cannot apply --set: fork is at the first node (no predecessor checkpoint).",
                fg=typer.colors.RED,
            )
            raise typer.Exit(code=1)
        apply_state_edits(new_pid, predecessor, edits)
        typer.echo(f"Patched {predecessor}: {sorted(edits)}")
    if run_after:
        start_flow("resume", new_pid, at, budget=budget, replay=replay)
    else:
        typer.echo(f"Fork created. Resume with: tidelock resume {new_pid} --from-node {at}")


@cli.command(name="inspect")
def inspect_pid(
    ref: str = typer.Argument("last", help="Run ref: PID, 'last', 'last-failed', or 'last@node'"),
    node: str | None = typer.Argument(None, help="Optional node name to open directly"),
):
    """Interactively select a node via searchable list, then launch the Textual TUI viewer."""
    pid, ref_node = parse_run_ref(ref)
    selected_node = (
        node
        or ref_node
        or prompt_select_node(
            pid,
            "Select a pipeline node to view its state context (Type to filter options):",
        )
    )
    if not selected_node:
        return

    from tidelock.tui import NodeInspectorApp

    NodeInspectorApp(pid, selected_node).run()
