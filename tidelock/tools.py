"""Typed tools for @agent: Pydantic-validated inputs/outputs, approvals.

A `Tool` is the unit an agent may call. Its input model is simultaneously
the JSON schema shown to the model, the runtime validator for model-
supplied arguments (untrusted input — always validated), and the static
type your handler receives. `ToolPack` groups tools (register it on the
Flow with `.use(...)` and pass it in `tools=[pack]`), and approval
policies are ordinary plugins exposing `approve_tool(ctx, tool, input)`.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

if TYPE_CHECKING:
    from tidelock.runtime import ExecutionContext


@dataclass
class ToolContext:
    """Everything a tool handler needs, passed explicitly (no globals)."""

    ctx: ExecutionContext
    node_name: str
    state: Any
    tool_name: str = ""

    @property
    def run_id(self) -> str:
        return self.ctx.pid

    @property
    def store(self) -> Any:
        return self.ctx.store

    def record_cost(self, amount_usd: float) -> None:
        self.ctx.cost_usd += float(amount_usd)

    def plugin(self, name: str) -> Any:
        return self.ctx.plugins[name]


@dataclass(frozen=True)
class Tool:
    """A typed callable an agent may invoke."""

    name: str
    handler: Callable[..., Any]
    description: str = ""
    input_model: type[BaseModel] | None = None
    output_model: type[BaseModel] | None = None
    needs_approval: bool | Callable[..., Any] | None = None
    capabilities: frozenset[str] = field(default_factory=frozenset)

    def schema(self) -> dict[str, Any]:
        if self.input_model is not None:
            params_schema = self.input_model.model_json_schema()
        else:
            try:
                params = [
                    p.name
                    for p in inspect.signature(self.handler).parameters.values()
                    if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
                    and p.name != "ctx"
                ]
            except (TypeError, ValueError):
                params = []
            params_schema = {
                "type": "object",
                "properties": {p: {} for p in params},
                "required": params,
            }
        return {"name": self.name, "description": self.description, "parameters": params_schema}

    def validate_input(self, args: dict[str, Any]) -> Any:
        if self.input_model is not None:
            return self.input_model.model_validate(args)
        return dict(args)

    def validate_output(self, result: Any) -> Any:
        if self.output_model is None:
            return result
        if isinstance(result, self.output_model):
            return result
        return self.output_model.model_validate(result)

    async def run(self, tool_ctx: ToolContext, args: dict[str, Any]) -> Any:
        """Validate input, invoke the handler (sync or async), validate output."""
        parsed = self.validate_input(args)
        handler = self.handler
        try:
            params = list(inspect.signature(handler).parameters.values())
        except (TypeError, ValueError):
            params = []
        positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        if len(positional) >= 2:
            result = handler(tool_ctx, parsed)
        elif len(positional) == 1:
            result = handler(parsed)
        else:
            result = handler()
        if inspect.isawaitable(result):
            result = await result
        return self.validate_output(result)


def tool(
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
    input_model: type[BaseModel] | None = None,
    output_model: type[BaseModel] | None = None,
    needs_approval: bool | Callable[..., Any] | None = None,
    capabilities: Any = (),
) -> Any:
    """Decorator turning a function into a typed `Tool`.

    The handler may be ``handler(input)`` or ``handler(ctx, input)``,
    sync or async. With no explicit models, input defaults to a dict of
    the handler's parameter names and the docstring's first line becomes
    the description shown to the model.
    """

    def wrap(func: Callable[..., Any]) -> Tool:
        return Tool(
            name=name or func.__name__,
            handler=func,
            description=description or (inspect.getdoc(func) or "").splitlines()[0]
            if (inspect.getdoc(func) or description)
            else "",
            input_model=input_model,
            output_model=output_model,
            needs_approval=needs_approval,
            capabilities=frozenset(capabilities or ()),
        )

    return wrap(fn) if fn is not None else wrap


class ToolPack:
    """A named bundle of tools. Register on a Flow with `.use(pack)`;
    pass the pack (or its tools) to `@agent(tools=[pack])`."""

    def __init__(self, name: str, tools: list[Tool]) -> None:
        self.name = name
        self.api_version = 1
        self.tools: dict[str, Tool] = {t.name: t for t in tools}


class ToolApprovalPolicy:
    """Plugin-shaped approval policy for tool calls.

    `decide(tool_ctx, tool, parsed_input)` returns True (allow), False
    (deny), or None (abstain — fall through to the tool's own
    `needs_approval`/interactive prompt). Register with `.use(policy)`.
    """

    def __init__(self, name: str, decide: Callable[..., Any]) -> None:
        self.name = name
        self.api_version = 1
        self._decide = decide

    def approve_tool(self, tool_ctx: ToolContext, tool: Tool, parsed_input: Any) -> Any:
        return self._decide(tool_ctx, tool, parsed_input)
