"""Interactive checkpoint editing ($EDITOR as JSON) for branch-resume."""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import tempfile
from typing import Any

import pandas as pd
import typer

from tidelock.display import _short_repr
from tidelock.store import RunStore


def edit_checkpoint_state(
    store: RunStore, pid: str, node_name: str, *, editor: str | None = None
) -> dict[str, Any]:
    """Open a checkpoint's msgpack fields as JSON in $EDITOR; apply on save.

    Returns {field: (old, new)} for fields that changed. Aborts cleanly
    (no writes) if the editor fails or the JSON is invalid.
    """
    pid = store.resolve_run_ref(pid)
    fields = {
        k: v
        for k, v in store.load_checkpoint_fields(pid, node_name).items()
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
    store.apply_state_edits(pid, node_name, changed)
    diff = {k: (fields[k], changed[k]) for k in changed}
    for key, (old, new) in diff.items():
        typer.echo(f"  {key}: {_short_repr(old)} → {_short_repr(new)}")
    return diff
