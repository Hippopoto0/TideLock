"""Terminal interface: the Typer cli() app and its commands."""

from __future__ import annotations

import json
import os
import sys
import traceback
from typing import TYPE_CHECKING, Any

import questionary
import typer

from tidelock.display import diff_runs, show_run
from tidelock.editing import edit_checkpoint_state
from tidelock.execution import _predecessor_node

if TYPE_CHECKING:
    from tidelock.execution import Run
from tidelock.registry import registered_flow
from tidelock.store import DEFAULT_RUNS_DIR, RunStore, _new_pid

cli = typer.Typer(
    help="TideLock: zero-infrastructure pipelines with checkpointing", no_args_is_help=True
)


def _cli_store() -> RunStore:
    """The store for CLI commands: the registered flow's, else the default."""
    flow = registered_flow()
    if flow is not None:
        return flow.store
    return RunStore(os.environ.get("TIDLOCK_RUNS_DIR") or DEFAULT_RUNS_DIR)


def prompt_select_node(
    store: RunStore, pid: str, message: str, *, checkpointed_only: bool = True
) -> str | None:
    """Show an interactive ``questionary`` list of nodes and return the selection."""
    pid = store.resolve_run_ref(pid)
    nodes = store.list_run_nodes(pid, checkpointed_only=checkpointed_only)
    if not nodes:
        typer.echo("⚠️ No node serialization tracking folders discovered for this run.")
        return None

    order = store.load_run_metadata(pid) or nodes
    index_by_name = {name: idx for idx, name in enumerate(order)}

    choices = []
    for node in nodes:
        meta = store.load_step_meta(pid, node)
        has_checkpoint = store.node_has_checkpoint(pid, node)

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


def _most_recent_run(store: RunStore) -> str | None:
    """Return the most recently modified run ID in *store*, or ``None``."""
    ids = store._list_run_ids()
    return ids[-1] if ids else None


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
    flow_obj = registered_flow()
    if flow_obj is None:
        typer.secho(
            "❌ Error: No Flow defined. Define `flow = Flow(...)` or an @pipeline() constructor.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1)
    store = flow_obj.store
    if pid is not None and ("@" in pid or pid in ("last", "last-failed")):
        pid = store.resolve_run_ref(pid)
    display_pid = pid or _new_pid()
    if mode == "resume" and not os.path.exists(store.run_dir(display_pid)):
        typer.secho(f"❌ Error: PID '{display_pid}' does not exist.", fg=typer.colors.RED)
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


def _default_resume_node(store: RunStore, pid: str) -> str | None:
    """First failed node, else first node without a checkpoint, else None."""
    order = store.load_run_metadata(pid) or []
    for name in order:
        meta = store.load_step_meta(pid, name) or {}
        if meta.get("status") == "failed":
            return name
    for name in order:
        if not store.node_has_checkpoint(pid, name):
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
    store = _cli_store()
    flow = registered_flow()
    pid, ref_node = store.parse_run_ref(ref)
    from_node = from_node or ref_node
    if from_node is None:
        if sys.stdin.isatty():
            from_node = prompt_select_node(
                store,
                pid,
                "Select a node to resume from (green=completed, red=not run):",
                checkpointed_only=False,
            )
        else:
            from_node = _default_resume_node(store, pid)
        if not from_node:
            return
    new_pid = store.branch_run(
        pid, from_node, downstream=flow.downstream_from(from_node) if flow else None
    )
    if edit:
        order = store.load_run_metadata(new_pid) or []
        predecessor = _predecessor_node(order, from_node, store, new_pid)
        if predecessor is None:
            typer.secho(
                "Cannot edit: no predecessor checkpoint before the first node.",
                fg=typer.colors.YELLOW,
            )
        else:
            edit_checkpoint_state(store, new_pid, predecessor)
    start_flow("resume", new_pid, from_node, budget=budget, replay=replay)


@cli.command(name="runs")
def runs_cmd():
    """List stored runs, newest first."""
    store = _cli_store()
    ids = store._list_run_ids()
    if not ids:
        typer.echo("No runs found in .pipeline_runs/.")
        return
    for pid in reversed(ids):
        summary = store.load_run_summary(pid) or {}
        order = store.load_run_metadata(pid) or []
        done = sum(1 for n in order if store.node_has_checkpoint(pid, n))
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
    store = _cli_store()
    pid, ref_node = store.parse_run_ref(ref)
    typer.echo(show_run(store, pid, node or ref_node))


@cli.command(name="diff")
def diff_cmd(
    ref_a: str = typer.Argument(..., help="First run ref (PID, 'last', 'last-failed')"),
    ref_b: str = typer.Argument(..., help="Second run ref (PID, 'last', 'last-failed')"),
):
    """Show per-node field differences between two runs."""
    store = _cli_store()
    typer.echo(diff_runs(store, ref_a, store, ref_b))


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
    store = _cli_store()
    flow = registered_flow()
    pid, ref_node = store.parse_run_ref(ref)
    at = from_node or ref_node or _default_resume_node(store, pid)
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
    new_pid = store.branch_run(pid, at, downstream=flow.downstream_from(at) if flow else None)
    if edits:
        order = store.load_run_metadata(new_pid) or []
        predecessor = _predecessor_node(order, at, store, new_pid)
        if predecessor is None:
            typer.secho(
                "Cannot apply --set: fork is at the first node (no predecessor checkpoint).",
                fg=typer.colors.RED,
            )
            raise typer.Exit(code=1)
        store.apply_state_edits(new_pid, predecessor, edits)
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
    store = _cli_store()
    pid, ref_node = store.parse_run_ref(ref)
    selected_node = (
        node
        or ref_node
        or prompt_select_node(
            store,
            pid,
            "Select a pipeline node to view its state context (Type to filter options):",
        )
    )
    if not selected_node:
        return

    from tidelock.tui import NodeInspectorApp

    NodeInspectorApp(pid, selected_node, store).run()
