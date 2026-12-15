"""Graph primitives: nodes, edges, split/map builders, and the >> DSL."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import typer
from pydantic import BaseModel

from tidelock.errors import TideLockError
from tidelock.state import FieldRef, _infer_state_cls

if TYPE_CHECKING:
    from tidelock.runtime import ExecutionContext


def _resolve_label(label: Any) -> str:
    """Coerce a routing label (str or StrEnum) to its plain string value."""
    return str(getattr(label, "value", label))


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


@dataclass(frozen=True, eq=False)
class Node:
    """A single step in a pipeline graph: an immutable callable spec.

    Nodes carry no per-flow or per-run state — graph adjacency lives on
    the Flow and run state on the ExecutionContext — so one Node can be
    shared by several flows and runs safely.
    """

    name: str
    func: Callable[..., Any] | None = None
    retry: RetryPolicy | None = None
    cache: bool = False
    requires: tuple[str, ...] = ()
    ensures: tuple[str, ...] = ()
    writes: tuple[str, ...] = ()
    state_cls: type[BaseModel] | None = None
    agent_config: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "requires",
            tuple(r.name if isinstance(r, FieldRef) else str(r) for r in (self.requires or ())),
        )
        object.__setattr__(
            self,
            "ensures",
            tuple(r.name if isinstance(r, FieldRef) else str(r) for r in (self.ensures or ())),
        )
        object.__setattr__(
            self,
            "writes",
            tuple(r.name if isinstance(r, FieldRef) else str(r) for r in (self.writes or ())),
        )
        if self.state_cls is None and self.func is not None:
            object.__setattr__(self, "state_cls", _infer_state_cls(self.func))

    async def execute(self, shared: Any, ctx: ExecutionContext | None = None) -> Any:
        """Run this node's callable against *shared* state.

        Callables declaring a second positional parameter receive the
        ExecutionContext as well: ``def step(s, ctx)``.
        """
        assert self.func is not None, f"node '{self.name}' has no callable"
        try:
            params = list(inspect.signature(self.func).parameters.values())
        except (TypeError, ValueError):
            params = []
        positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        result = self.func(shared, ctx) if len(positional) >= 2 else self.func(shared)
        if inspect.isawaitable(result):
            result = await result
        return result

    def __call__(self, shared: Any) -> Any:
        """Delegate to the wrapped func so decorators can stack on Nodes."""
        assert self.func is not None, f"node '{self.name}' has no callable"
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
        object.__setattr__(self, "item_func", item_func)
        object.__setattr__(self, "over_name", over)
        object.__setattr__(self, "into_name", into)
        object.__setattr__(self, "concurrency", max(1, concurrency))
        super().__init__(name, func=None, state_cls=state_cls, writes=(into,))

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

    async def execute(self, shared: Any, ctx: ExecutionContext | None = None) -> None:
        if ctx is None:
            raise TideLockError("map() nodes must be executed via a Flow (no ExecutionContext)")
        items = list(getattr(shared, self.over_name) or [])
        total = len(items)
        results: list[Any] = [None] * total
        if ctx.pretty and total:
            typer.echo(f"  {self.name}: 0/{total}")
        semaphore = asyncio.Semaphore(self.concurrency)
        done = 0

        async def run_one(index: int, item: Any) -> None:
            nonlocal done
            key = self._item_key(index, item)
            cached = ctx.store.get_map_item(ctx.pid, self.name, key)
            async with semaphore:
                if cached is not None:
                    results[index] = cached
                else:
                    result = await self._call_item(item, index)
                    try:
                        ctx.store.put_map_item(ctx.pid, self.name, key, result)
                    except Exception as exc:
                        raise TideLockError(
                            f"map item {index} result from '{self.name}' is not "
                            f"msgpack-serialisable ({type(result).__name__}); "
                            "map() results must be plain Python values."
                        ) from exc
                    results[index] = result
                done += 1
                if ctx.pretty and total:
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
