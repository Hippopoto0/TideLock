"""
examples/plugin_memory.py — agent memory as a plugin
=====================================================

`SqliteMemory` is registered on the Flow with `.use(...)`; the @agent step
reads it via `memory="notes"` and writes back after a successful answer.
Recall/remember go through the run journal, so a crash mid-agent resumes
with the *same* recalled context instead of re-querying live state.

Run it twice — the second run's agent sees what the first run learned:

    uv run python examples/plugin_memory.py run
    uv run python examples/plugin_memory.py run
    uv run python examples/plugin_memory.py show last research

Reset learned memory:
    rm examples/logs/memory.sqlite

The model is a scripted fake (offline): it answers from memory when
recalled context is present in its messages, which is exactly the
injection point a real provider adapter would receive.
"""

from __future__ import annotations

from pathlib import Path

from tidelock import (
    Flow,
    PipelineState,
    SqliteMemory,
    agent,
    cli,
    step,
)

_LOGS_DIR = Path(__file__).parent / "logs"
_LOGS_DIR.mkdir(exist_ok=True)


class State(PipelineState):
    topic: str = "renewable energy investment"
    claims: str = ""
    brief: str = ""


def fake_model(messages, tool_schemas):
    """Scripted model: use recalled memory when present, else answer fresh."""
    memory_messages = [m["content"] for m in messages if "Relevant memory:" in m.get("content", "")]
    if memory_messages:
        return {"content": f"Recalled from memory: {memory_messages[0].splitlines()[1][:80]}…"}
    return {"content": "Solar capacity hit a record and storage costs fell 18%."}


@agent(
    model=fake_model,
    into=State.claims,
    memory="notes",
    requires=[State.topic],
    max_steps=3,
)
def research(s: State):
    """Research {s.topic} and state the key claims in one sentence."""
    ...


@step(requires=[State.claims], writes=[State.brief])
def polish(s: State):
    s.brief = f"{s.topic}: {s.claims}"


flow = Flow(
    research >> polish,
    plugins=[SqliteMemory(_LOGS_DIR / "memory.sqlite", name="notes")],
)

if __name__ == "__main__":
    cli()
