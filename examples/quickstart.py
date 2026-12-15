"""
examples/quickstart.py — the whole framework in one screen
==========================================================

No @pipeline(), no state_cls=, no string step names, no boilerplate CLI:
step names and the state class are inferred, `>>` chains, and cli() gives
you run / resume / runs / show / diff / fork / inspect for free.

Run:
    uv run python examples/quickstart.py run
    uv run python examples/quickstart.py runs
    uv run python examples/quickstart.py show last process

Resume a failed run (defaults to the first incomplete node when piped,
or an interactive picker on a TTY):
    uv run python examples/quickstart.py resume last-failed
"""

from __future__ import annotations

from tidelock import Flow, PipelineState, cli, step


class State(PipelineState):
    records: list[dict]
    total: int = 0


@step(writes=[State.records])
def fetch(s: State):
    s.records = [{"id": 1, "value": 21}, {"id": 2, "value": 21}]


@step(requires=[State.records], writes=[State.total])
def process(s: State):
    for record in s.records:
        record["value"] *= 2
    s.total = sum(r["value"] for r in s.records)


flow = Flow(fetch >> process)

if __name__ == "__main__":
    cli()
