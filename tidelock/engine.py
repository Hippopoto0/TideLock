"""Compatibility shim: TideLock used to ship as one ``engine`` module.

Everything public now lives in focused submodules (``state``, ``graph``,
``store``, ``runtime``, ``steps``, ``execution``, ``display``, ``editing``,
``cli``); this module re-exports it so ``from tidelock.engine import ...``
keeps working, and provides thin wrappers binding the old free persistence
functions to the default RunStore. New code should import from
``tidelock`` or the specific submodule.
"""

from __future__ import annotations

import os
from typing import Any

from tidelock.a2ui import (
    A2uiBuilder,
    A2uiOutputFormat,
    A2uiPlugin,
    a2ui_agent,
    button_component,
    card,
    column,
    path_text_component,
    text_component,
)
from tidelock.capabilities import CapabilityRegistry
from tidelock.display import _short_repr
from tidelock.display import diff_runs as _diff_runs_impl
from tidelock.display import show_run as _show_run_impl
from tidelock.editing import edit_checkpoint_state as _edit_checkpoint_impl
from tidelock.errors import AgentError, BudgetExceeded, ContractError, StepFailure, TideLockError
from tidelock.events import (
    Event,
    RunCompleted,
    RunStarted,
    StepCompleted,
    StepFailed,
    StepSkipped,
    StepStarted,
    ToolCalled,
    ToolResult,
)
from tidelock.execution import Flow, Run, _flow_fingerprint, _predecessor_node, get_run, list_runs
from tidelock.graph import (
    ConditionalBranch,
    Edge,
    MapNode,
    Node,
    RetryPolicy,
    SplitEdge,
    SplitGroup,
    _Chain,
    _resolve_label,
    map,
    split,
)
from tidelock.memory import InMemoryMemory, Memory, SqliteMemory
from tidelock.plugins import (
    AgentModel,
    MemoryRecord,
    OutputFormat,
    Plugin,
    available_plugins,
    discover_plugins,
)
from tidelock.registry import _flow_generator as _registry_generator
from tidelock.registry import _flow_instance as _registry_instance
from tidelock.runtime import ExecutionContext, _parse_budget, current_cost, record_cost
from tidelock.state import FieldRef, PipelineState, _infer_state_cls, _PipelineStateMeta
from tidelock.steps import (
    _apply_contract,
    _build_async_retry,
    _build_sync_retry,
    _check_contracts,
    _contract_decorator,
    _normalise_fields,
    _retry_warn,
    _tool_schema,
    agent,
    approve,
    ensures,
    has_successful_tool_call,
    pipeline,
    requires,
    step,
    step_count_is,
)
from tidelock.store import (
    DEFAULT_RUNS_DIR,
    RunStore,
    Store,
    _atomic_write_bytes,
    _new_pid,
    _read_checkpoint_fields,
    _validate_pid,
    load_dataframe_checkpoint,
    save_dataframe_checkpoint,
)
from tidelock.tools import Tool, ToolApprovalPolicy, ToolContext, ToolPack, tool

RUNS_DIR = DEFAULT_RUNS_DIR


def __getattr__(name: str) -> Any:
    # Live views of the registry globals legacy code may import.
    if name == "_flow_generator":
        return _registry_generator
    if name == "_flow_instance":
        return _registry_instance
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _default_store() -> RunStore:
    return RunStore(os.environ.get("TIDLOCK_RUNS_DIR") or RUNS_DIR)


# ── Legacy free-function wrappers bound to the default store ────────────


def _list_run_ids() -> list[str]:
    return _default_store()._list_run_ids()


def resolve_run_ref(ref: str) -> str:
    return _default_store().resolve_run_ref(ref)


def parse_run_ref(ref: str) -> tuple[str, str | None]:
    return _default_store().parse_run_ref(ref)


def save_run_metadata(pid: str, nodes: list[str], fingerprint: str | None = None) -> None:
    _default_store().save_run_metadata(pid, nodes, fingerprint=fingerprint)


def update_run_metadata(pid: str, **fields: Any) -> None:
    _default_store().update_run_metadata(pid, **fields)


def load_run_metadata(pid: str) -> list[str] | None:
    return _default_store().load_run_metadata(pid)


def load_run_summary(pid: str) -> dict | None:
    return _default_store().load_run_summary(pid)


def save_node_state(pid: str, node_name: str, shared: Any) -> None:
    _default_store().save_node_state(pid, node_name, shared)


def save_node_checkpoint(pid: str, node_name: str, shared: Any, action: str) -> None:
    _default_store().save_node_checkpoint(pid, node_name, shared, action)


def load_node_checkpoint(pid: str, node_name: str, shared: Any, *, validate: bool = True) -> str:
    return _default_store().load_node_checkpoint(pid, node_name, shared, validate=validate)


def load_checkpoint_fields(pid: str, node_name: str) -> dict[str, Any]:
    return _default_store().load_checkpoint_fields(pid, node_name)


def save_step_meta(pid: str, node_name: str, meta: dict[str, Any]) -> None:
    _default_store().save_step_meta(pid, node_name, meta)


def load_step_meta(pid: str, node_name: str) -> dict[str, Any] | None:
    return _default_store().load_step_meta(pid, node_name)


def node_has_checkpoint(pid: str, node_name: str) -> bool:
    return _default_store().node_has_checkpoint(pid, node_name)


def branch_run(source_pid: str, from_node: str, *, downstream: set[str] | None = None) -> str:
    return _default_store().branch_run(source_pid, from_node, downstream=downstream)


def list_run_nodes(pid: str, *, checkpointed_only: bool = True) -> list[str]:
    return _default_store().list_run_nodes(pid, checkpointed_only=checkpointed_only)


def apply_state_edits(pid: str, node_name: str, edits: dict[str, Any]) -> dict[str, Any]:
    return _default_store().apply_state_edits(pid, node_name, edits)


def _cache_key(node: Any, shared: Any) -> str:
    return _default_store()._cache_key(node, shared)


def _load_cache(node: Any, shared: Any) -> Any:
    return _default_store()._load_cache(node, shared)


def _store_cache(node: Any, shared: Any, action: str, key: str | None) -> None:
    _default_store()._store_cache(node, shared, action, key)


def _predecessor_node_legacy(order: list[str], target: str, pid: str) -> str | None:
    return _predecessor_node(order, target, _default_store(), pid)


def show_run(pid: str, node_name: str | None = None) -> str:
    return _show_run_impl(_default_store(), pid, node_name)


def diff_runs(pid_a: str, pid_b: str) -> str:
    store = _default_store()
    return _diff_runs_impl(store, pid_a, store, pid_b)


def edit_checkpoint_state(pid: str, node_name: str, *, editor: str | None = None) -> dict[str, Any]:
    return _edit_checkpoint_impl(_default_store(), pid, node_name, editor=editor)


def prompt_select_node(pid: str, message: str, *, checkpointed_only: bool = True) -> str | None:
    from tidelock.cli import prompt_select_node as _prompt

    return _prompt(_default_store(), pid, message, checkpointed_only=checkpointed_only)


def _most_recent_run() -> str | None:
    ids = _list_run_ids()
    return ids[-1] if ids else None


# cli/start_flow are imported last: cli depends on execution, which the
# wrappers above do not need at import time.
from tidelock.cli import cli, start_flow  # noqa: E402

__all__ = [
    "_Chain",
    "_PipelineStateMeta",
    "_apply_contract",
    "_atomic_write_bytes",
    "_build_async_retry",
    "_build_sync_retry",
    "_check_contracts",
    "_contract_decorator",
    "_flow_fingerprint",
    "_infer_state_cls",
    "_new_pid",
    "_normalise_fields",
    "_parse_budget",
    "_predecessor_node",
    "_read_checkpoint_fields",
    "_resolve_label",
    "_retry_warn",
    "_short_repr",
    "_tool_schema",
    "_validate_pid",
    "DEFAULT_RUNS_DIR",
    "RUNS_DIR",
    "AgentError",
    "BudgetExceeded",
    "ConditionalBranch",
    "ContractError",
    "Edge",
    "ExecutionContext",
    "FieldRef",
    "Flow",
    "MapNode",
    "Node",
    "PipelineState",
    "RetryPolicy",
    "Run",
    "RunStore",
    "SplitEdge",
    "SplitGroup",
    "StepFailure",
    "TideLockError",
    "agent",
    "apply_state_edits",
    "approve",
    "branch_run",
    "cli",
    "current_cost",
    "diff_runs",
    "edit_checkpoint_state",
    "ensures",
    "get_run",
    "list_run_nodes",
    "list_runs",
    "load_checkpoint_fields",
    "load_dataframe_checkpoint",
    "load_node_checkpoint",
    "load_run_metadata",
    "load_run_summary",
    "load_step_meta",
    "map",
    "node_has_checkpoint",
    "parse_run_ref",
    "pipeline",
    "prompt_select_node",
    "record_cost",
    "requires",
    "resolve_run_ref",
    "save_dataframe_checkpoint",
    "save_node_checkpoint",
    "save_node_state",
    "save_run_metadata",
    "save_step_meta",
    "show_run",
    "split",
    "start_flow",
    "step",
    "update_run_metadata",
    "AgentModel",
    "Event",
    "InMemoryMemory",
    "Memory",
    "MemoryRecord",
    "Plugin",
    "RunCompleted",
    "RunStarted",
    "SqliteMemory",
    "StepCompleted",
    "StepFailed",
    "StepSkipped",
    "StepStarted",
    "Store",
    "Tool",
    "ToolApprovalPolicy",
    "ToolCalled",
    "ToolContext",
    "ToolPack",
    "ToolResult",
    "available_plugins",
    "discover_plugins",
    "has_successful_tool_call",
    "step_count_is",
    "tool",
    "A2uiBuilder",
    "A2uiPlugin",
    "button_component",
    "card",
    "column",
    "path_text_component",
    "text_component",
    "A2uiOutputFormat",
    "CapabilityRegistry",
    "OutputFormat",
    "a2ui_agent",
]
