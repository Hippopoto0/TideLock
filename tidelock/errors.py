"""TideLock exception hierarchy."""

from __future__ import annotations


class TideLockError(Exception):
    """Base class for TideLock-specific errors."""


class ContractError(TideLockError):
    """Raised when a @requires/@ensures contract on a step is violated."""


class BudgetExceeded(TideLockError):  # noqa: N818
    """Raised before a step runs when the run's recorded cost reaches its budget."""


class AgentError(TideLockError):
    """Raised when an @agent step exhausts its loop or misbehaves."""


class StepFailure(TideLockError):  # noqa: N818
    """A step raised; carries the node name so callers can resume precisely."""

    def __init__(self, node_name: str, original: BaseException) -> None:
        super().__init__(f"step '{node_name}' failed: {type(original).__name__}: {original}")
        self.node_name = node_name
        self.original = original
