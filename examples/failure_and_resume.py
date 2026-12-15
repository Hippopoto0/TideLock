"""
examples/failure_and_resume.py — crash, inspect, resume
=======================================================

The `transform` step fails the first time it runs (marker file in
logs/). The failed run is fully checkpointed, so the demo is:

Run (fails at transform):
    uv run python examples/failure_and_resume.py run

Look at what actually got checkpointed — no TUI launch required:
    uv run python examples/failure_and_resume.py show last
    uv run python examples/failure_and_resume.py show last fetch

Resume (skips `fetch`, re-runs transform + finish):
    uv run python examples/failure_and_resume.py resume last-failed

Or fix the *state* instead of the code — edit the predecessor
checkpoint as JSON in your $EDITOR, then resume:
    uv run python examples/failure_and_resume.py resume last-failed --edit

On a TTY, `run` also offers retry / edit-state / quit right at the
failure. Compare the two runs afterwards:
    uv run python examples/failure_and_resume.py diff last-failed last

`fetch` is cache=True: run the whole pipeline again and its (simulated)
expensive work is replayed from .pipeline_runs/_cache/ instead of
being re-called — watch for the ↺ line.
"""

from __future__ import annotations

from pathlib import Path

from tidelock import Flow, PipelineState, cli, step

_LOGS_DIR = Path(__file__).parent / "logs"
_LOGS_DIR.mkdir(exist_ok=True)
_MARKER = _LOGS_DIR / ".transform-attempted"


class State(PipelineState):
    records: list[dict]
    total: int = 0
    done: bool = False


@step(cache=True, writes=[State.records])
def fetch(s: State):
    print("    fetch: calling the (simulated) expensive source")
    s.records = [{"id": 1, "value": 10}, {"id": 2, "value": 32}]


@step(requires=[State.records], writes=[State.total])
def transform(s: State):
    if not _MARKER.exists():
        _MARKER.write_text("attempted")
        raise RuntimeError("simulated crash: downstream schema changed")
    s.total = sum(r["value"] for r in s.records)


@step(requires=[State.total], writes=[State.done])
def finish(s: State):
    s.done = True
    print(f"    total={s.total} done={s.done}")


flow = Flow(fetch >> transform >> finish)

if __name__ == "__main__":
    cli()
