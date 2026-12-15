"""
examples/conditional_routing.py — typed routing with enums
===========================================================

Routing labels are StrEnum members, so a typo is a type error instead of
a silently dead branch. `.on(...)` replaces the old `(node - "label")`
magic-string syntax (which still works), and chains keep going after a
conditional edge: `validate.on(Route.HIGH) >> vip >> audit`.

Run:
    uv run python examples/conditional_routing.py run
    uv run python examples/conditional_routing.py show last
"""

from __future__ import annotations

from enum import StrEnum

from tidelock import Flow, PipelineState, cli, step


class Route(StrEnum):
    HIGH_VOLUME = "high_volume"
    STANDARD = "standard"


class State(PipelineState):
    orders: list[dict]
    total: float = 0.0
    treatment: str = ""
    audited: bool = False


@step(writes=[State.orders])
def fetch_orders(s: State):
    s.orders = [{"id": 1, "total": 450.0}, {"id": 2, "total": 390.0}]


@step(requires=[State.orders], writes=[State.total])
def validate(s: State) -> Route:
    s.total = sum(o["total"] for o in s.orders)
    return Route.HIGH_VOLUME if s.total > 500 else Route.STANDARD


@step(writes=[State.treatment])
def vip_treatment(s: State):
    s.treatment = "enterprise premium workflow"


@step(writes=[State.treatment])
def standard_treatment(s: State):
    s.treatment = "basic workflow"


@step(writes=[State.audited])
def audit(s: State):
    s.audited = True


flow = Flow(
    fetch_orders >> validate,
    validate.on(Route.HIGH_VOLUME) >> vip_treatment >> audit,
    validate.on(Route.STANDARD) >> standard_treatment,
)

if __name__ == "__main__":
    cli()
