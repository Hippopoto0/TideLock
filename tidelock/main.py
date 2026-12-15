"""Built-in demo pipeline behind the `tidelock` console script.

This is a runnable sample (the same routing demo as the README), not the
generic CLI: for your own pipelines, end your script with ``cli()``.
"""

from __future__ import annotations

import time
from enum import StrEnum

import pandas as pd

from tidelock.engine import Flow, PipelineState, cli, step


class Route(StrEnum):
    HIGH_VOLUME = "high_volume"
    STANDARD = "standard"


class SharedState(PipelineState):
    model_config = {"arbitrary_types_allowed": True}

    api_meta: dict | None = None
    raw_records: list[dict] | None = None
    order_dataframe: pd.DataFrame | None = None
    routing_tag: str | None = None


@step
def fetch_orders(s: SharedState):
    time.sleep(0.1)
    s.api_meta = {"endpoint": "/v3/orders", "status": 200}
    s.raw_records = [
        {"id": 1, "total": 450.00},
        {"id": 2, "total": 25.00},
        {"id": 3, "total": 890.00},
    ]


@step
def validate_transform(s: SharedState) -> Route:
    df = pd.DataFrame(s.raw_records)
    s.order_dataframe = df
    return Route.HIGH_VOLUME if df["total"].sum() > 500 else Route.STANDARD


@step
def route_vip_treatment(s: SharedState):
    s.routing_tag = "Executed Enterprise Premium Workflow Logic"


@step
def route_standard_treatment(s: SharedState):
    s.routing_tag = "Executed Basic Standalone Processing Layout"


flow = Flow(
    fetch_orders >> validate_transform,
    validate_transform.on(Route.HIGH_VOLUME) >> route_vip_treatment,
    validate_transform.on(Route.STANDARD) >> route_standard_treatment,
)

__all__ = ["cli", "flow"]
