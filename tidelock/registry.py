"""Flow registration for the cli() entry point.

Two registration paths, checked in this order:
1. an explicit @pipeline() constructor (called fresh per CLI invocation)
2. the most recently constructed Flow instance at module level
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from tidelock.execution import Flow

_flow_generator: Callable[[], Flow] | None = None
_flow_instance: Flow | None = None


def register_flow_generator(generator: Callable[[], Flow]) -> None:
    global _flow_generator
    _flow_generator = generator


def register_flow_instance(flow: Flow) -> None:
    global _flow_instance
    _flow_instance = flow


def registered_flow() -> Flow | None:
    if _flow_generator is not None:
        return _flow_generator()
    return _flow_instance
