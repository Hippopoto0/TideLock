"""Rendering run summaries and diffs (show/diff) from stored checkpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

if TYPE_CHECKING:
    from tidelock.store import RunStore


def _short_repr(value: Any, limit: int = 80) -> str:
    if isinstance(value, pd.DataFrame):
        return f"DataFrame[{value.shape[0]} rows x {value.shape[1]} cols]"
    text = repr(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def show_run(store: RunStore, pid: str, node_name: str | None = None) -> str:
    """Render a run summary, or one node's checkpoint fields + metadata."""
    pid = store.resolve_run_ref(pid)
    summary = store.load_run_summary(pid) or {}
    order = store.load_run_metadata(pid) or []
    if node_name is not None:
        fields = store.load_checkpoint_fields(pid, node_name)
        meta = store.load_step_meta(pid, node_name) or {}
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
        meta = store.load_step_meta(pid, name) or {}
        mark = (
            "✓"
            if store.node_has_checkpoint(pid, name)
            else ("✗" if meta.get("status") == "failed" else "·")
        )
        extra = f"  {meta['duration_s']}s" if meta.get("duration_s") is not None else ""
        cached = "  ↺ cached" if meta.get("cached") else ""
        lines.append(f"{mark} {name}{extra}{cached}")
    return "\n".join(lines)


def diff_runs(store_a: RunStore, pid_a: str, store_b: RunStore, pid_b: str) -> str:
    """Return a per-node, per-field diff between two runs' checkpoints."""
    pid_a = store_a.resolve_run_ref(pid_a)
    pid_b = store_b.resolve_run_ref(pid_b)
    order = store_a.load_run_metadata(pid_a) or store_b.load_run_metadata(pid_b) or []
    extra = [n for n in (store_b.load_run_metadata(pid_b) or []) if n not in order]
    lines: list[str] = []
    for name in [*order, *extra]:
        fields_a = store_a.load_checkpoint_fields(pid_a, name)
        fields_b = store_b.load_checkpoint_fields(pid_b, name)
        if not fields_a and not fields_b:
            continue
        a_done = store_a.node_has_checkpoint(pid_a, name)
        b_done = store_b.node_has_checkpoint(pid_b, name)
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
            n
            for n in order
            if store_a.node_has_checkpoint(pid_a, n) and not store_b.node_has_checkpoint(pid_b, n)
        ]
        only_b = [
            n
            for n in order
            if store_b.node_has_checkpoint(pid_b, n) and not store_a.node_has_checkpoint(pid_a, n)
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
