"""Step declaration: @step, retry policies, contracts, @agent, approve()."""

from __future__ import annotations

import asyncio
import inspect
import random
import sys
import time
import types
import warnings
from collections.abc import Callable
from contextlib import suppress
from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING, Any

import pandas as pd
import typer
from pydantic import BaseModel

from tidelock.errors import AgentError, ContractError, TideLockError
from tidelock.events import StepOutputPartial, ToolCalled, ToolResult
from tidelock.graph import Node, RetryPolicy
from tidelock.memory import MemoryRecord, recall_journaled, remember_journaled
from tidelock.registry import register_flow_generator
from tidelock.runtime import record_cost
from tidelock.state import FieldRef, _infer_state_cls
from tidelock.tools import Tool, ToolContext, ToolPack

if TYPE_CHECKING:
    pass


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


def _contract_decorator(kind: str, fields: tuple[Any, ...]) -> Callable[[Any], Any]:
    names = _normalise_fields(fields if len(fields) != 1 else fields[0])

    def wrap(target: Any) -> Any:
        return _apply_contract(target, **{kind: names})

    return wrap


def requires(*fields: Any) -> Callable[[Any], Any]:
    """Decorator: fail fast if any named state field is missing/empty.

    Usable above or below @step, and equivalently via
    ``@step(requires=[...])``. Accepts strings or FieldRefs
    (``State.findings``).
    """
    return _contract_decorator("requires", fields)


def ensures(*fields: Any) -> Callable[[Any], Any]:
    """Decorator: fail if any named state field is still empty after the step."""
    return _contract_decorator("ensures", fields)


def _apply_contract(
    target: Any, *, requires: tuple[str, ...] = (), ensures: tuple[str, ...] = ()
) -> Any:
    if isinstance(target, Node):
        return dc_replace(
            target,
            requires=target.requires + tuple(requires),
            ensures=target.ensures + tuple(ensures),
        )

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
    writes: Any = (),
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

    ``requires``/``ensures``/``writes`` accept strings or FieldRefs
    (``State.cleaned``). ``requires`` gates entry (non-empty), ``ensures``
    gates exit (non-empty), and ``writes`` declares produced fields:
    presence-checked after the step and used by Flow to validate that
    every ``requires`` is produced upstream (or defaulted) at graph
    construction time. See Flow._validate_contract_wiring.
    """
    if retry is None and retries:
        retry = RetryPolicy(attempts=retries + 1, delay=retry_delay)
    req_names = _normalise_fields(requires)
    ens_names = _normalise_fields(ensures)
    write_names = _normalise_fields(writes)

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
            "writes": write_names,
        }
        if retry is None:
            return Node(step_name, func, **node_kwargs)
        if asyncio.iscoroutinefunction(func):
            node = _build_async_retry(step_name, func, retry, _warn, _next_wait)
        else:
            node = _build_sync_retry(step_name, func, retry, _warn, _next_wait)
        return dc_replace(
            node,
            cache=cache,
            requires=req_names,
            ensures=ens_names,
            writes=write_names,
            state_cls=_infer_state_cls(func),
        )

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


def step_count_is(n: int) -> Callable[..., bool]:
    """Stop condition: stop after *n* model rounds."""
    return lambda _messages, rounds, _successful: rounds >= n


def has_successful_tool_call(name: str) -> Callable[..., bool]:
    """Stop condition: stop once tool *name* has returned successfully."""
    return lambda _messages, _rounds, successful: name in successful


class _LegacyA2uiFormat:
    """Adapter mapping the deprecated `a2ui=` argument onto OutputFormat."""

    name = "a2ui"

    def __init__(self, source: Any) -> None:
        self._source = source

    def _plugin(self, ctx: Any) -> Any:
        if self._source is True:
            if ctx is None:
                raise AgentError(
                    "a2ui=True needs a Flow-registered A2uiPlugin (ctx.plugin('a2ui'))"
                )
            return ctx.plugin("a2ui")
        return self._source

    def _caps(self, ctx: Any) -> Any:
        state = getattr(ctx, "state", None) if ctx is not None else None
        caps = getattr(state, "a2ui_capabilities", None) if state is not None else None
        return caps if isinstance(caps, dict) else None

    def prompt_snippet(self, ctx: Any) -> str:
        return str(self._plugin(ctx).prompt_snippet(self._caps(ctx)))

    def parse(self, text: str, ctx: Any) -> Any:
        return self._plugin(ctx).parse(text, self._caps(ctx))


class _TextStreamSession:
    """Default streaming parser when no format session exists.

    Partials are the raw text deltas, so plain-text agents stream
    (and transports get live feedback) without any format plumbing.
    """

    def feed(self, chunk: str) -> list[str]:
        return [chunk] if chunk else []

    def finish(self) -> list[str]:
        return []


def agent(
    *,
    model: Callable[..., Any],
    tools: Any = (),
    max_steps: int = 8,
    into: FieldRef | str | None = None,
    name: str | None = None,
    cache: bool = False,
    requires: Any = (),
    memory: Any = None,
    stop_when: Any = None,
    a2ui: Any = False,
    output_format: Any = None,
    structured: Any = None,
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
    if a2ui:
        warnings.warn(
            "the a2ui= argument is deprecated; use output_format= (tidelock.a2ui.A2uiOutputFormat) "
            "or the @a2ui_agent decorator from tidelock.a2ui",
            DeprecationWarning,
            stacklevel=2,
        )
        if output_format is None:
            output_format = _LegacyA2uiFormat(a2ui)
    if structured is not None:
        if output_format is not None:
            raise ValueError("pass only one of structured= and output_format=")
        from tidelock.formats import PydanticOutputFormat

        output_format = PydanticOutputFormat(structured)
    # Flatten ToolPacks; entries are typed Tools or plain callables.
    tool_list: list[Any] = []
    for entry in tools or ():
        if isinstance(entry, ToolPack):
            tool_list.extend(entry.tools.values())
        else:
            tool_list.append(entry)
    schemas = [t.schema() if isinstance(t, Tool) else _tool_schema(t) for t in tool_list]
    tools_by_name: dict[str, Any] = {}
    for entry in tool_list:
        tools_by_name[entry.name if isinstance(entry, Tool) else entry.__name__] = entry
    if isinstance(stop_when, int):
        stop_conditions: list[Callable[..., Any]] = [step_count_is(stop_when)]
    elif stop_when is None:
        stop_conditions = []
    elif callable(stop_when):
        stop_conditions = [stop_when]
    else:
        stop_conditions = list(stop_when)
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

        async def runner(shared: Any, ctx: Any = None) -> None:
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
            memory_obj: Any = None
            if memory is not None:
                if isinstance(memory, str):
                    if ctx is None:
                        raise AgentError(
                            f"agent '{func.__name__}' memory={memory!r} "
                            "needs a Flow-registered plugin"
                        )
                    memory_obj = ctx.plugin(memory)
                else:
                    memory_obj = memory
            if memory_obj is not None and ctx is not None:
                recalled = await recall_journaled(ctx, memory_obj, func.__name__, system_prompt)
                if recalled:
                    context_text = "\n".join(f"- {r.text}" for r in recalled)
                    messages.append(
                        {"role": "system", "content": f"Relevant memory:\n{context_text}"}
                    )
            if output_format is not None:
                snippet = output_format.prompt_snippet(ctx)
                if inspect.isawaitable(snippet):
                    snippet = await snippet
                if snippet:
                    system_prompt = system_prompt + "\n\n" + str(snippet)
                    messages[0] = {"role": "system", "content": system_prompt}
            successful_tools: set[str] = set()
            final_text = ""
            # Streaming seam: formats may open an incremental parser;
            # models that accept `ctx` receive text deltas via
            # ctx.chunk_sink and partials surface as events.
            try:
                _model_params = inspect.signature(model).parameters
            except (TypeError, ValueError):
                _model_params = {}

            async def _open_stream_session() -> Any:
                if ctx is None:
                    return None
                session = None
                if output_format is not None:
                    open_stream = getattr(output_format, "open_stream", None)
                    if callable(open_stream):
                        with suppress(Exception):
                            session = open_stream(ctx)
                            if inspect.isawaitable(session):
                                session = await session
                # No format session: stream raw text deltas by default.
                return session if session is not None else _TextStreamSession()

            async def _call_model_once() -> tuple[Any, Callable[[str], None]]:
                stream_session = await _open_stream_session()
                _partial_count = [0]

                def _emit_partials(values: Any) -> None:
                    if ctx is None:
                        return
                    for value in values or []:
                        _partial_count[0] += 1
                        ctx.emit(StepOutputPartial(ctx.pid, func.__name__, value))

                def _on_chunk(delta: str) -> None:
                    if stream_session is None:
                        return
                    with suppress(Exception):
                        _emit_partials(stream_session.feed(delta))

                def _finish(final: str) -> None:
                    if stream_session is None:
                        return
                    with suppress(Exception):
                        _emit_partials(stream_session.finish())
                    # Non-chunking models still get one text partial so
                    # transports/clients see uniform streaming feedback.
                    if (
                        isinstance(stream_session, _TextStreamSession)
                        and _partial_count[0] == 0
                        and final
                    ):
                        _emit_partials([final])

                _previous_sink = ctx.chunk_sink if ctx is not None else None
                if ctx is not None:
                    ctx.chunk_sink = _on_chunk
                try:
                    if ctx is not None and "ctx" in _model_params:
                        response = model(messages, schemas, ctx=ctx)
                    elif "on_chunk" in _model_params:
                        response = model(messages, schemas, on_chunk=_on_chunk)
                    else:
                        response = model(messages, schemas)
                    if inspect.isawaitable(response):
                        response = await response
                finally:
                    if ctx is not None:
                        ctx.chunk_sink = _previous_sink
                return response, _finish

            for _round in range(max_steps):
                response, _finish_stream = await _call_model_once()
                if isinstance(response, str):
                    _finish_stream(response)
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
                    _finish_stream(str(response.get("content") or ""))
                    final_text = str(response.get("content") or "")
                    break
                messages.append(
                    {
                        "role": "assistant",
                        "content": str(response.get("content") or ""),
                        "tool_calls": tool_calls,
                    }
                )
                stopped = False
                for call in tool_calls:
                    tool_name = call.get("name")
                    entry = tools_by_name.get(tool_name)
                    if entry is None:
                        raise AgentError(
                            f"agent '{func.__name__}' model called unknown tool '{tool_name}'"
                        )
                    tool_args = call.get("args") or {}
                    if ctx is not None:
                        ctx.emit(ToolCalled(ctx.pid, func.__name__, str(tool_name)))
                    tool_ok = True
                    try:
                        if isinstance(entry, Tool):
                            tool_ctx = ToolContext(ctx, func.__name__, shared, str(tool_name))
                            parsed_input = entry.validate_input(tool_args)
                            decision: Any = None
                            if ctx is not None:
                                for plugin in ctx.plugins.values():
                                    approve_fn = getattr(plugin, "approve_tool", None)
                                    if approve_fn is not None:
                                        decision = approve_fn(tool_ctx, entry, parsed_input)
                                        if inspect.isawaitable(decision):
                                            decision = await decision
                                        if decision is not None:
                                            break
                            if decision is None and entry.needs_approval is not None:
                                needs = entry.needs_approval
                                if callable(needs):
                                    needs = needs(tool_ctx, parsed_input)
                                    if inspect.isawaitable(needs):
                                        needs = await needs
                                if needs:
                                    decision = approve(f"Run tool {tool_name} with {tool_args!r}?")
                            if decision is False:
                                tool_text = "Tool execution denied by approval policy."
                                tool_ok = False
                            else:
                                raw_result = await entry.run(tool_ctx, tool_args)
                                tool_text = (
                                    raw_result.model_dump_json()
                                    if isinstance(raw_result, BaseModel)
                                    else str(raw_result)
                                )
                        else:
                            raw_result = entry(**tool_args)
                            if inspect.isawaitable(raw_result):
                                raw_result = await raw_result
                            tool_text = str(raw_result)
                    except Exception as exc:
                        # Tool/validation errors go back to the model as a tool
                        # result it can react to, rather than killing the step.
                        tool_text = f"Tool error: {type(exc).__name__}: {exc}"
                        tool_ok = False
                    if ctx is not None:
                        ctx.emit(ToolResult(ctx.pid, func.__name__, str(tool_name), tool_ok))
                    if tool_ok:
                        successful_tools.add(str(tool_name))
                    messages.append({"role": "tool", "name": tool_name, "content": tool_text})
                if stop_conditions and any(
                    cond(messages, _round + 1, frozenset(successful_tools))
                    for cond in stop_conditions
                ):
                    final_text = str(response.get("content") or "")
                    stopped = True
                if stopped:
                    break
            else:
                raise AgentError(
                    f"agent '{func.__name__}' exceeded max_steps={max_steps} tool rounds"
                )
            if memory_obj is not None and ctx is not None and final_text and output_format is None:
                await remember_journaled(
                    ctx,
                    memory_obj,
                    func.__name__,
                    MemoryRecord(
                        text=f"{system_prompt}\n{final_text}",
                        metadata={"node": func.__name__, "run_id": ctx.pid},
                    ),
                )
            target = into_name
            if target is None and "agent_output" in getattr(shared, "model_fields", {}):
                target = "agent_output"
            if target is None:
                raise AgentError(
                    f"agent '{func.__name__}' needs into=<field> (or an 'agent_output' "
                    "state field) to store its result"
                )
            if output_format is not None:
                # Repair loop: formats may declare max_parse_retries; on
                # parse failure, re-prompt with the error and retry.
                max_retries = int(getattr(output_format, "max_parse_retries", 0) or 0)
                attempts = 0
                while True:
                    try:
                        output_value: Any = output_format.parse(final_text, ctx)
                        if inspect.isawaitable(output_value):
                            output_value = await output_value
                        break
                    except Exception as exc:
                        if attempts >= max_retries:
                            raise AgentError(
                                f"agent '{func.__name__}' produced invalid output via "
                                f"output_format {type(output_format).__name__}: {exc}"
                            ) from exc
                        attempts += 1
                        messages.append({"role": "assistant", "content": final_text})
                        messages.append(
                            {
                                "role": "user",
                                "content": (
                                    f"Your previous output was invalid: {exc}. "
                                    "Respond with ONLY corrected output."
                                ),
                            }
                        )
                        repair_response, _repair_finish = await _call_model_once()
                        if isinstance(repair_response, str):
                            new_text = repair_response
                        elif isinstance(repair_response, dict) and not repair_response.get(
                            "tool_calls"
                        ):
                            new_text = str(repair_response.get("content") or "")
                        else:
                            raise AgentError(
                                f"agent '{func.__name__}' repair response was not final text"
                            ) from exc
                        _repair_finish(new_text)
                        final_text = new_text
            else:
                output_value = final_text
            setattr(shared, target, output_value)

        runner.__name__ = func.__name__
        return Node(
            name or func.__name__,
            runner,
            cache=cache,
            requires=_normalise_fields(requires),
            writes=(into_name,) if into_name else (),
            state_cls=state_cls,
            agent_config={
                "model": model,
                "tools": tool_list,
                "max_steps": max_steps,
                "into": into_name,
                "output_format": getattr(
                    output_format, "name", type(output_format).__name__ if output_format else None
                ),
            },
        )

    return decorator


def pipeline() -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator that registers a function as the pipeline graph constructor.

    The decorated function should return a :class:`Flow` instance.
    """

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        register_flow_generator(func)
        return func

    return decorator


def _is_empty(value: Any) -> bool:
    """Contract emptiness: None, empty containers/strings, empty DataFrames."""
    if value is None:
        return True
    if isinstance(value, pd.DataFrame):
        return len(value) == 0
    return isinstance(value, (str, bytes, list, dict, set, tuple)) and len(value) == 0


def _check_contracts(fields: tuple[str, ...], shared: BaseModel, node_name: str, kind: str) -> None:
    """Enforce @requires/@ensures: fields must exist and be non-empty."""
    for field_name in fields:
        if not hasattr(shared, field_name):
            raise ContractError(
                f"step '{node_name}' {kind} field '{field_name}' does not exist on state"
            )
        if _is_empty(getattr(shared, field_name)):
            raise ContractError(f"step '{node_name}' {kind} field '{field_name}' is empty")


def _check_writes(fields: tuple[str, ...], shared: BaseModel, node_name: str) -> None:
    """Enforce @step(writes=...): declared outputs must have been produced.

    Presence only (field exists and is not None) — unlike ensures, an
    empty-but-produced value (empty list/DataFrame) still counts as written.
    """
    for field_name in fields:
        if not hasattr(shared, field_name) or getattr(shared, field_name) is None:
            raise ContractError(
                f"step '{node_name}' declares writes=[{field_name}] "
                "but the field is missing/None after it ran"
            )
