"""Checkpoint storage: the filesystem layout under .pipeline_runs/.

RunStore owns every read/write of run state (metadata, per-node fields,
SQLite/CSV DataFrames, msgpack fields, step metadata, branching, and the
cross-run step cache). Execution code talks to a RunStore instance rather
than module globals, which keeps concurrent flows and test isolation sane.
"""

from __future__ import annotations

import contextlib
import glob
import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import msgpack
import pandas as pd
import typer
from pydantic import BaseModel

from tidelock.errors import TideLockError

if TYPE_CHECKING:
    from tidelock.graph import Node

DEFAULT_RUNS_DIR = "./.pipeline_runs"
_PID_PATTERN = re.compile(r"^run_\d{8}_\d{6}(\d{6})?$")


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


def _packable(value: Any) -> Any:
    """Normalize a value for msgpack: BaseModels become JSON-mode dicts
    (recursing into containers), everything else passes through. This
    lets structured-output model instances live in state fields."""
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, dict):
        return {k: _packable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_packable(v) for v in value]
    return value


def _new_pid() -> str:
    """Timestamp PID with microsecond suffix so same-second runs never collide."""
    return f"run_{datetime.now().strftime('%Y%m%d_%H%M%S%f')}"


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


def _read_checkpoint_fields(node_dir: str) -> dict[str, Any]:
    """Read every checkpointed field in *node_dir* (legacy CSV, SQLite, msgpack)."""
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


@runtime_checkable
class Store(Protocol):
    """The storage contract execution/display/cli depend on.

    `RunStore` is the filesystem implementation. Alternative backends
    (single-file SQLite, object storage) implement this protocol —
    core code never assumes a layout beyond these operations.
    """

    runs_dir: str

    def run_dir(self, pid: str) -> str: ...
    def node_dir(self, pid: str, node_name: str) -> str: ...
    def resolve_run_ref(self, ref: str) -> str: ...
    def parse_run_ref(self, ref: str) -> tuple[str, str | None]: ...
    def load_run_summary(self, pid: str) -> dict[str, Any] | None: ...
    def load_run_metadata(self, pid: str) -> list[str] | None: ...
    def save_run_metadata(
        self, pid: str, nodes: list[str], fingerprint: str | None = ...
    ) -> None: ...
    def update_run_metadata(self, pid: str, **fields: Any) -> None: ...
    def save_node_state(self, pid: str, node_name: str, shared: BaseModel) -> None: ...
    def save_node_checkpoint(
        self, pid: str, node_name: str, shared: BaseModel, action: str
    ) -> None: ...
    def load_node_checkpoint(
        self, pid: str, node_name: str, shared: BaseModel, *, validate: bool = ...
    ) -> str: ...
    def load_checkpoint_fields(self, pid: str, node_name: str) -> dict[str, Any]: ...
    def save_step_meta(self, pid: str, node_name: str, meta: dict[str, Any]) -> None: ...
    def load_step_meta(self, pid: str, node_name: str) -> dict[str, Any] | None: ...
    def node_has_checkpoint(self, pid: str, node_name: str) -> bool: ...
    def branch_run(
        self, source_pid: str, from_node: str, *, downstream: set[str] | None = ...
    ) -> str: ...
    def list_run_nodes(self, pid: str, *, checkpointed_only: bool = ...) -> list[str]: ...
    def apply_state_edits(
        self, pid: str, node_name: str, edits: dict[str, Any]
    ) -> dict[str, Any]: ...
    def get_map_item(self, pid: str, node_name: str, key: str) -> Any: ...
    def put_map_item(self, pid: str, node_name: str, key: str, result: Any) -> None: ...
    def plugin_journal_get(self, pid: str, namespace: str, key: str) -> Any: ...
    def plugin_journal_put(self, pid: str, namespace: str, key: str, value: Any) -> None: ...


class RunStore:
    """All checkpoint storage for one runs directory."""

    def __init__(self, runs_dir: str | Path = DEFAULT_RUNS_DIR) -> None:
        self.runs_dir = str(runs_dir)

    def run_dir(self, pid: str) -> str:
        return os.path.join(self.runs_dir, pid)

    def node_dir(self, pid: str, node_name: str) -> str:
        return os.path.join(self.runs_dir, pid, node_name)

    def cache_dir(self, node_name: str) -> str:
        return os.path.join(self.runs_dir, "_cache", node_name)

    def _list_run_ids(self) -> list[str]:
        """Return all run IDs under self.runs_dir, oldest first (by directory mtime)."""
        if not os.path.exists(self.runs_dir):
            return []
        ids = [
            d
            for d in os.listdir(self.runs_dir)
            if os.path.isdir(os.path.join(self.runs_dir, d)) and _PID_PATTERN.match(d)
        ]
        return sorted(ids, key=lambda d: os.path.getmtime(os.path.join(self.runs_dir, d)))

    def resolve_run_ref(self, ref: str) -> str:
        """Resolve a friendly run reference to a concrete PID.

        Accepts a real PID, ``"last"`` (most recent run), ``"last-failed"``
        (most recent run whose metadata status is ``failed``), and the
        ``"<ref>@<node>"`` fork syntax (the ``@node`` part is stripped here;
        see :func:`parse_run_ref`). Raises ``typer.Exit`` when nothing matches.
        """
        base = ref.split("@", 1)[0]
        if base not in ("last", "last-failed"):
            return _validate_pid(base)
        ids = self._list_run_ids()
        if not ids:
            typer.secho("❌ No runs found in .pipeline_runs/.", fg=typer.colors.RED)
            raise typer.Exit(code=1)
        if base == "last":
            return ids[-1]
        for pid in reversed(ids):
            summary = self.load_run_summary(pid)
            if summary and summary.get("status") == "failed":
                return pid
        typer.secho("❌ No failed runs found.", fg=typer.colors.RED)
        raise typer.Exit(code=1)

    def parse_run_ref(self, ref: str) -> tuple[str, str | None]:
        """Split ``"last@fetch_filings"`` into ``(pid, "fetch_filings")``."""
        if "@" in ref:
            base, node = ref.split("@", 1)
            return self.resolve_run_ref(base), node or None
        return self.resolve_run_ref(ref), None

    def save_run_metadata(self, pid: str, nodes: list[str], fingerprint: str | None = None) -> None:
        """Write run metadata (node order + status) to ``metadata.json``.

        If the file already exists (e.g. on resume) this is a no-op, except that
        a missing fingerprint is filled in.
        """
        pid_dir = os.path.join(self.runs_dir, pid)
        os.makedirs(pid_dir, exist_ok=True)
        metadata_path = os.path.join(pid_dir, "metadata.json")
        if os.path.exists(metadata_path):
            if fingerprint:
                existing_summary = self.load_run_summary(pid) or {}
                if not existing_summary.get("fingerprint"):
                    self.update_run_metadata(pid, fingerprint=fingerprint)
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

    def update_run_metadata(self, pid: str, **fields: Any) -> None:
        """Patch specific fields in ``metadata.json``."""
        metadata_path = os.path.join(self.runs_dir, pid, "metadata.json")
        if not os.path.exists(metadata_path):
            return
        with open(metadata_path) as f:
            data = json.load(f)
        data.update(fields)
        _atomic_write_bytes(metadata_path, json.dumps(data, indent=2).encode())

    def load_run_metadata(self, pid: str) -> list[str] | None:
        """Return the ordered node list for a run, or None if metadata is missing."""
        metadata_path = os.path.join(self.runs_dir, pid, "metadata.json")
        if not os.path.exists(metadata_path):
            return None
        with open(metadata_path) as f:
            data = json.load(f)
        nodes = data.get("nodes")
        if not isinstance(nodes, list):
            return None
        return nodes

    def load_run_summary(self, pid: str) -> dict | None:
        """Return the full metadata dict for a run, or None if missing."""
        metadata_path = os.path.join(self.runs_dir, pid, "metadata.json")
        if not os.path.exists(metadata_path):
            return None
        with open(metadata_path) as f:
            return json.load(f)

    def save_node_state(self, pid: str, node_name: str, shared: BaseModel) -> None:
        """Serialize all non-None state fields for a node.

        Does not write the routing action (use ``save_node_checkpoint`` for that).
        """
        node_dir = os.path.join(self.runs_dir, pid, node_name)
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
                    msgpack.packb(_packable(value), use_bin_type=True),
                )

    def save_node_checkpoint(
        self, pid: str, node_name: str, shared: BaseModel, action: str
    ) -> None:
        """Persist both the routing action and the full node state to disk."""
        node_dir = os.path.join(self.runs_dir, pid, node_name)
        os.makedirs(node_dir, exist_ok=True)
        _atomic_write_bytes(
            os.path.join(node_dir, "_action.msgpack"),
            msgpack.packb(action, use_bin_type=True),
        )
        self.save_node_state(pid, node_name, shared)

    def load_node_checkpoint(
        self, pid: str, node_name: str, shared: BaseModel, *, validate: bool = True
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
        node_dir = os.path.join(self.runs_dir, pid, node_name)
        loaded = _read_checkpoint_fields(node_dir)
        for key, value in loaded.items():
            setattr(shared, key, value)
        if validate:
            try:
                merged = dict(shared.model_dump())
                non_dataframe = {k: v for k, v in loaded.items() if not isinstance(v, pd.DataFrame)}
                merged.update(non_dataframe)
                validated = type(shared).model_validate(merged)
            except Exception as exc:
                raise TideLockError(
                    f"checkpoint for node '{node_name}' in run {pid} no longer validates "
                    f"against {type(shared).__name__}: {exc}. "
                    "Inspect it with `tidelock show <pid> <node>`; "
                    "the state schema may have changed."
                ) from exc
            for key in loaded:
                if not isinstance(loaded[key], pd.DataFrame):
                    setattr(shared, key, getattr(validated, key))
        with open(os.path.join(node_dir, "_action.msgpack"), "rb") as f:
            action: str = msgpack.unpackb(f.read(), raw=False)
            return action

    def load_checkpoint_fields(self, pid: str, node_name: str) -> dict[str, Any]:
        """Return a node's checkpointed fields as a plain dict (no state object)."""
        return _read_checkpoint_fields(os.path.join(self.runs_dir, pid, node_name))

    def apply_state_edits(self, pid: str, node_name: str, edits: dict[str, Any]) -> dict[str, Any]:
        """Patch msgpack fields of a checkpoint in place; return the old values.

        DataFrame fields cannot be patched this way and are rejected with a
        clear error — edit those in code, or branch from an earlier node.
        """
        pid = self.resolve_run_ref(pid)
        node_dir = os.path.join(self.runs_dir, pid, node_name)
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

    def save_step_meta(self, pid: str, node_name: str, meta: dict[str, Any]) -> None:
        """Persist step execution metadata (timing, status, errors) to disk."""
        node_dir = os.path.join(self.runs_dir, pid, node_name)
        os.makedirs(node_dir, exist_ok=True)
        _atomic_write_bytes(
            os.path.join(node_dir, "_meta.msgpack"),
            msgpack.packb(meta, use_bin_type=True),
        )

    def load_step_meta(self, pid: str, node_name: str) -> dict[str, Any] | None:
        """Load step execution metadata from disk, or None if unavailable."""
        path = os.path.join(self.runs_dir, pid, node_name, "_meta.msgpack")
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            return msgpack.unpackb(f.read(), raw=False)

    def node_has_checkpoint(self, pid: str, node_name: str) -> bool:
        """Return True when a checkpoint file exists for *node_name* in *pid*."""
        return os.path.exists(os.path.join(self.runs_dir, pid, node_name, "_action.msgpack"))

    def branch_run(
        self, source_pid: str, from_node: str, *, downstream: set[str] | None = None
    ) -> str:
        """Create a new run from *source_pid*, copying non-downstream checkpoints.

        The source run is never modified. The new run gets its own PID and
        starts with state restored from the completed nodes that are not
        downstream of *from_node*. Callers with graph knowledge pass the
        downstream set (see Flow.downstream_from); without it, checkpoints
        are copied by node-order prefix (the historical behaviour).
        """
        source_pid = self.resolve_run_ref(source_pid)
        order = self.load_run_metadata(source_pid)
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
        new_dir = os.path.join(self.runs_dir, new_pid)
        os.makedirs(new_dir, exist_ok=True)

        shutil.copy2(
            os.path.join(self.runs_dir, source_pid, "metadata.json"),
            os.path.join(new_dir, "metadata.json"),
        )
        source_plugins = os.path.join(self.runs_dir, source_pid, "_plugins")
        if os.path.isdir(source_plugins):
            shutil.copytree(source_plugins, os.path.join(new_dir, "_plugins"))

        # Copy every checkpoint that is NOT downstream of from_node. (The old
        # BFS-prefix rule dropped completed split siblings that happen to
        # sort after from_node, forcing wasteful — and surprising — re-runs.)
        copy_nodes = (
            [n for n in order if n not in downstream]
            if downstream is not None
            else order[: order.index(from_node)]
        )
        for node_name in copy_nodes:
            if not self.node_has_checkpoint(source_pid, node_name):
                continue
            shutil.copytree(
                os.path.join(self.runs_dir, source_pid, node_name),
                os.path.join(new_dir, node_name),
            )

        typer.echo(f"↪️  Branched '{source_pid}' → '{new_pid}' (resume from '{from_node}')")
        return new_pid

    def list_run_nodes(self, pid: str, *, checkpointed_only: bool = True) -> list[str]:
        """Return node names for *pid*, optionally filtering to checkpointed ones."""
        pid = self.resolve_run_ref(pid)
        pid_dir = os.path.join(self.runs_dir, pid)
        if not os.path.exists(pid_dir):
            typer.secho(f"❌ Error: PID '{pid}' not found.", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=1)

        checkpointed = {d for d in os.listdir(pid_dir) if os.path.isdir(os.path.join(pid_dir, d))}
        order = self.load_run_metadata(pid)
        if order:
            if checkpointed_only:
                return [name for name in order if name in checkpointed]
            return order
        return sorted(checkpointed)

    def _cache_key(self, node: Node, shared: BaseModel) -> str:
        payload: dict[str, Any] = {}
        for key in shared.model_fields:
            value = getattr(shared, key)
            if isinstance(value, pd.DataFrame):
                payload[key] = {
                    "__dataframe__": [list(value.shape), [str(c) for c in value.columns]]
                }
            else:
                payload[key] = value
        raw = json.dumps({"node": node.name, "state": payload}, sort_keys=True, default=str)
        return hashlib.sha256(raw.encode()).hexdigest()

    def _load_cache(
        self, node: Node, shared: BaseModel
    ) -> tuple[str, str | None, dict[str, Any] | None]:
        key = self._cache_key(node, shared)
        path = os.path.join(self.runs_dir, "_cache", node.name, f"{key}.msgpack")
        if not os.path.exists(path):
            return key, None, None
        try:
            with open(path, "rb") as f:
                _stored_key, action, fields = msgpack.unpackb(f.read(), raw=False)
        except Exception:
            return key, None, None
        return key, str(action), dict(fields)

    def _store_cache(self, node: Node, shared: BaseModel, action: str, key: str | None) -> None:
        if key is None:
            key = self._cache_key(node, shared)
        fields: dict[str, Any] = {}
        for field_name in shared.model_fields:
            value = getattr(shared, field_name)
            if value is None or isinstance(value, pd.DataFrame):
                continue
            value = _packable(value)
            try:
                msgpack.packb(value, use_bin_type=True)
            except Exception:
                continue
            fields[field_name] = value
        path = os.path.join(self.runs_dir, "_cache", node.name, f"{key}.msgpack")
        _atomic_write_bytes(path, msgpack.packb([key, action, fields], use_bin_type=True))

    def _map_item_path(self, pid: str, node_name: str, key: str) -> str:
        return os.path.join(self.runs_dir, pid, node_name, "_items", f"{key}.msgpack")

    def get_map_item(self, pid: str, node_name: str, key: str) -> Any:
        """Return a checkpointed map() item result, or None if not checkpointed."""
        path = self._map_item_path(pid, node_name, key)
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            stored_key, result = msgpack.unpackb(f.read(), raw=False)
        return result if stored_key == key else None

    def put_map_item(self, pid: str, node_name: str, key: str, result: Any) -> None:
        """Checkpoint one map() item result. Raises if *result* is not msgpack-able."""
        payload = msgpack.packb([key, _packable(result)], use_bin_type=True)
        _atomic_write_bytes(self._map_item_path(pid, node_name, key), payload)

    def _plugin_journal_path(self, pid: str, namespace: str, key: str) -> str:
        safe_ns = namespace.replace("/", "_")
        safe_key = key.replace("/", "_")
        return os.path.join(self.runs_dir, pid, "_plugins", safe_ns, f"{safe_key}.msgpack")

    def plugin_journal_get(self, pid: str, namespace: str, key: str) -> Any:
        """Read one journalled plugin value for a run, or None if absent."""
        path = self._plugin_journal_path(pid, namespace, key)
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            return msgpack.unpackb(f.read(), raw=False)

    def plugin_journal_put(self, pid: str, namespace: str, key: str, value: Any) -> None:
        """Journal one msgpack-able plugin value under a run (fork copies it)."""
        _atomic_write_bytes(
            self._plugin_journal_path(pid, namespace, key),
            msgpack.packb(_packable(value), use_bin_type=True),
        )
