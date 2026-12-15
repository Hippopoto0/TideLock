"""Memory plugins: recall/remember backends plus run journalling.

Two scopes, kept distinct on purpose:

- **Run memory** — what a single run saw, journalled into the run's
  checkpoints (_plugins/) so resume/replay/fork are faithful. The journal
  layer (`recall_journaled`/`remember_journaled`) sits in front of every
  backend; `@agent(memory=...)` uses it automatically.
- **Global memory** — the backend itself (a SQLite file, a vector DB via
  an external plugin), shared across runs. Journal `remember` intents are
  committed to the backend exactly once per run (commit flag in the
  journal), so a crash/resume never double-writes.

Backends are structural `Memory` implementations. Vector search is
 deliberately *not* in core: pass an embedder-backed plugin from your own
package.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from tidelock.plugins import MemoryRecord


@runtime_checkable
class Memory(Protocol):
    """Recall/remember contract every memory backend implements."""

    name: str

    async def recall(self, _ctx: Any, query: str, *, limit: int = 5) -> list[MemoryRecord]: ...

    async def remember(self, _ctx: Any, records: list[MemoryRecord]) -> None: ...


def _score(record: MemoryRecord, terms: list[str]) -> int:
    text = record.text.lower()
    return sum(text.count(term) for term in terms)


def _rank(records: list[MemoryRecord], query: str, limit: int) -> list[MemoryRecord]:
    terms = [t for t in query.lower().replace("-", " ").split() if len(t) > 2]
    if not terms:
        return records[-limit:]
    scored = [(score, r) for r in records if (score := _score(r, terms)) > 0]
    scored.sort(key=lambda pair: pair[0], reverse=True)
    return [r for _, r in scored[:limit]]


class InMemoryMemory:
    """Ephemeral list-backed memory. The default for tests and demos."""

    def __init__(self, name: str = "memory") -> None:
        self.name = name
        self.records: list[MemoryRecord] = []

    async def recall(self, _ctx: Any, query: str, *, limit: int = 5) -> list[MemoryRecord]:
        return _rank(list(self.records), query, limit)

    async def remember(self, _ctx: Any, records: list[MemoryRecord]) -> None:
        self.records.extend(records)

    def install(self, registry: Any) -> None:
        registry.register(Memory, self.name, self)


class SqliteMemory:
    """SQLite-backed memory with keyword (LIKE-term) ranking. Zero deps.

    One row per record; recall ranks by query-term frequency in the text.
    For semantic search, implement `Memory` over your vector store — the
    journal/agent integration is identical.
    """

    def __init__(self, path: str | Path, name: str = "memory-sqlite") -> None:
        self.name = name
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(self.path)
        try:
            con.execute(
                "CREATE TABLE IF NOT EXISTS memory_records "
                "(id TEXT PRIMARY KEY, namespace TEXT, text TEXT, "
                "metadata_json TEXT, created_at TEXT)"
            )
            con.commit()
        finally:
            con.close()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path)

    async def recall(self, _ctx: Any, query: str, *, limit: int = 5) -> list[MemoryRecord]:
        con = self._connect()
        try:
            rows = con.execute(
                "SELECT id, text, metadata_json, created_at FROM memory_records "
                "WHERE namespace = ?",
                (self.name,),
            ).fetchall()
        finally:
            con.close()
        records = [
            MemoryRecord(
                text=text,
                metadata=json.loads(meta or "{}"),
                created_at=datetime.fromisoformat(created) if created else datetime.now(UTC),
                id=rid,
            )
            for rid, text, meta, created in rows
        ]
        return _rank(records, query, limit)

    async def remember(self, _ctx: Any, records: list[MemoryRecord]) -> None:
        con = self._connect()
        try:
            con.executemany(
                "INSERT OR IGNORE INTO memory_records "
                "(id, namespace, text, metadata_json, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (r.id, self.name, r.text, json.dumps(r.metadata), r.created_at.isoformat())
                    for r in records
                ],
            )
            con.commit()
        finally:
            con.close()

    def install(self, registry: Any) -> None:
        registry.register(Memory, self.name, self)


def _journal_key(kind: str, node_name: str, payload: str) -> str:
    digest = hashlib.sha256(payload.encode()).hexdigest()[:20]
    return f"{kind}:{node_name}:{digest}"


def _namespace(memory: Any) -> str:
    return f"memory:{getattr(memory, 'name', type(memory).__name__)}"


async def _maybe_await(value: Any) -> Any:
    import inspect

    if inspect.isawaitable(value):
        return await value
    return value


async def recall_journaled(
    ctx: Any, memory: Any, node_name: str, query: str, *, limit: int = 5
) -> list[MemoryRecord]:
    """Recall through the run journal: resume replays, never re-queries live."""
    key = _journal_key("recall", node_name, query)
    cached = ctx.store.plugin_journal_get(ctx.pid, _namespace(memory), key)
    if cached is not None:
        return [MemoryRecord.from_dict(d) for d in cached]
    records = await _maybe_await(memory.recall(ctx, query, limit=limit))
    ctx.store.plugin_journal_put(ctx.pid, _namespace(memory), key, [r.to_dict() for r in records])
    return list(records)


async def remember_journaled(ctx: Any, memory: Any, node_name: str, record: MemoryRecord) -> None:
    """Journal a remember intent, commit to the backend exactly once per run."""
    namespace = _namespace(memory)
    intent_key = _journal_key("remember", node_name, record.text)
    committed_key = _journal_key("committed", node_name, record.text)
    if ctx.store.plugin_journal_get(ctx.pid, namespace, committed_key) is not None:
        return
    ctx.store.plugin_journal_put(ctx.pid, namespace, intent_key, record.to_dict())
    await _maybe_await(memory.remember(ctx, [record]))
    ctx.store.plugin_journal_put(ctx.pid, namespace, committed_key, True)
