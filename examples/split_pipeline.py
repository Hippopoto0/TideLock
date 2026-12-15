"""
examples/split_pipeline.py — concurrent branches with split()
=============================================================

Three independent fetches run concurrently via asyncio.gather, then
merge. Each branch checkpoints independently: fail one branch and
resume re-runs only that branch.

Run:
    uv run python examples/split_pipeline.py run

Simulate a filings failure (fails after retries), then resume:
    DEMO_FAIL_FILINGS=1 uv run python examples/split_pipeline.py run
    uv run python examples/split_pipeline.py resume last-failed
    uv run python examples/split_pipeline.py show last
"""

from __future__ import annotations

import asyncio
import os
import random
from datetime import datetime
from pathlib import Path

import typer

from tidelock import Flow, PipelineState, RetryPolicy, cli, split, step

_LOGS_DIR = Path(__file__).parent / "logs"
_LOGS_DIR.mkdir(exist_ok=True)
_FAIL_FILINGS = os.environ.get("DEMO_FAIL_FILINGS") == "1"


class State(PipelineState):
    topic: str = "renewable energy investment landscape"
    queries: list[str]
    news: list[str]
    filings: list[str]
    reports: list[str]
    findings: list[str]
    brief: str = ""


@step(writes=[State.queries])
async def plan(s: State):
    await asyncio.sleep(0.05)
    s.queries = [
        f"latest {s.topic} news",
        f"{s.topic} SEC filings",
        f"{s.topic} analyst reports",
    ]


@step(retry=RetryPolicy(attempts=3, delay=0.2), writes=[State.news])
async def fetch_news(s: State):
    await asyncio.sleep(0.30 + random.uniform(0, 0.05))
    s.news = ["Solar capacity additions hit a record 350 GW."]


@step(retry=RetryPolicy(attempts=3, delay=0.2), writes=[State.filings])
async def fetch_filings(s: State):
    await asyncio.sleep(0.30 + random.uniform(0, 0.05))
    if _FAIL_FILINGS:
        raise RuntimeError("SEC EDGAR rate limit — try again")
    s.filings = ["Form 10-K: renewable capex up 12%."]


@step(retry=RetryPolicy(attempts=3, delay=0.2), writes=[State.reports])
async def fetch_reports(s: State):
    await asyncio.sleep(0.30 + random.uniform(0, 0.05))
    s.reports = ["Battery storage costs fell 18% year-on-year."]


@step(requires=[State.news, State.filings, State.reports], writes=[State.findings])
async def merge(s: State):
    s.findings = s.news + s.filings + s.reports


@step(requires=[State.findings], ensures=[State.brief])
async def summarise(s: State):
    lines = [f"Topic: {s.topic}", f"Generated: {datetime.now():%Y-%m-%d %H:%M}", ""]
    lines += [f"• {finding}" for finding in s.findings]
    s.brief = "\n".join(lines)
    out = _LOGS_DIR / "brief_split.txt"
    out.write_text(s.brief)
    typer.echo(f"    brief → {out}")


flow = Flow(
    plan >> split(fetch_news, fetch_filings, fetch_reports) >> merge >> summarise,
)

if __name__ == "__main__":
    cli()
