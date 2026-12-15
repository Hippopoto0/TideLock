"""
examples/agent_research.py — map + @agent + budget + approval
==============================================================

The flagship tour. A deterministic skeleton (plan → fan-out fetch →
agent research → approve & polish) with the LLM loop contained inside
a single checkpointed @agent node. Features on display:

- `map(over=State.queries, into=State.sources)` — per-item checkpoints.
  The "filings" item fails on its first attempt (marker file); resume
  re-calls only that item, the others replay from their item checkpoints.
- `@agent(model=fake_model, tools=[search], into="claims")` — docstring
  is the prompt, `{s.topic}` is filled from state, tool loop capped,
  per-call cost reported via usage and recorded against the run budget.
- `@step(requires=..., ensures=...)` contracts with readable failures.
- `approve(...)` — prompts on a TTY, assumes yes headless.
- `record_cost(...)` — the fake fetches report their (imaginary) spend;
  try `run --budget 0.02` to watch the budget gate stop the run.

`fake_model` is a scripted stand-in with the documented model protocol
(messages, tool_schemas) -> str | dict, so the example runs offline.
Swap in a real provider by adapting your SDK to that shape.

Run (fails at the filings fetch):
    uv run python examples/agent_research.py run
Resume (only filings is re-fetched):
    uv run python examples/agent_research.py resume last-failed
Then:
    uv run python examples/agent_research.py show last researcher
    uv run python examples/agent_research.py runs
"""

from __future__ import annotations

from pathlib import Path

from tidelock import (
    Flow,
    PipelineState,
    agent,
    approve,
    cli,
    map,
    record_cost,
    step,
)

_LOGS_DIR = Path(__file__).parent / "logs"
_LOGS_DIR.mkdir(exist_ok=True)
_MARKER = _LOGS_DIR / ".filings-attempted"


class State(PipelineState):
    topic: str = "renewable energy investment landscape"
    queries: list[str]
    sources: list[str]
    claims: str = ""
    brief: str = ""


# ── Tools (plain functions; schemas are generated from these) ──────────


def search(q: str) -> str:
    """Search for evidence about a query."""
    return f"evidence-index entry for {q!r}"


def fetch_page(query: str) -> str:
    """Fetch one query's page (the map item function)."""
    record_cost(0.01)
    if "filings" in query and not _MARKER.exists():
        _MARKER.write_text("attempted")
        raise RuntimeError("simulated SEC EDGAR rate limit")
    return f"page contents for {query!r}"


def fake_model(messages, tool_schemas):
    """Scripted model: search once about the topic, then answer."""
    tool_results = [m for m in messages if m.get("role") == "tool"]
    if not tool_results:
        topic_line = messages[0]["content"].splitlines()[0]
        return {
            "content": "",
            "tool_calls": [{"name": "search", "args": {"q": topic_line}}],
            "usage": {"cost_usd": 0.01},
        }
    return {
        "content": "Solar capacity hit a record; storage costs fell 18%; filings show growth.",
        "usage": {"cost_usd": 0.01},
    }


# ── Steps ───────────────────────────────────────────────────────────────


@step(writes=[State.queries])
def plan(s: State):
    s.queries = [
        f"latest {s.topic} news",
        f"{s.topic} SEC filings",  # ← fails first attempt, then checkpoints
        f"{s.topic} analyst reports",
    ]


@agent(model=fake_model, tools=[search], into=State.claims, max_steps=4, requires=[State.topic])
def research(s: State):
    """Research {s.topic} using search, then state the key claims in two sentences."""
    ...


@step(requires=[State.claims, State.sources], ensures=[State.brief], writes=[State.brief])
def approve_and_polish(s: State):
    if approve(f"Publish brief based on claims: {s.claims!r}?"):
        s.brief = f"Topic: {s.topic}\nClaims: {s.claims}\nSources fetched: {len(s.sources)}"
    else:
        s.brief = "(publication declined by reviewer)"


flow = Flow(
    plan
    >> map(fetch_page, over=State.queries, into=State.sources, concurrency=2)
    >> research
    >> approve_and_polish
)

if __name__ == "__main__":
    cli()
