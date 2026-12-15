"""Core output formats: structured (Pydantic) and JSON output.

Formats are `OutputFormat` implementations (see `tidelock.plugins`):
`prompt_snippet` shapes the reply, `parse` validates/transforms it.
The `max_parse_retries` attribute opts into the runner's repair loop:
on a parse failure the model is re-prompted with the validation
error and asked to respond with corrected output only.
"""

from __future__ import annotations

import json
import re
from typing import Any

from pydantic import BaseModel, ValidationError

from tidelock.errors import TideLockError


class StructuredOutputError(TideLockError):
    """Model output did not validate against the expected shape."""


def _extract_json(text: str) -> str:
    stripped = text.strip()
    fence = re.match(r"^```(?:json)?\s*(.*?)\s*```$", stripped, re.DOTALL)
    if fence:
        return fence.group(1).strip()
    starts = [i for i in (stripped.find("{"), stripped.find("[")) if i >= 0]
    ends = [i for i in (stripped.rfind("}"), stripped.rfind("]")) if i >= 0]
    if starts and ends and max(ends) > min(starts):
        return stripped[min(starts) : max(ends) + 1]
    return stripped


class PydanticOutputFormat:
    """Parse the reply as JSON into a Pydantic model instance.

    The stored `into` value is the validated model instance.
    `retries` is the repair-loop budget (`max_parse_retries`).
    """

    name = "pydantic"

    def __init__(self, model: type[BaseModel], *, retries: int = 2) -> None:
        self.model = model
        self.max_parse_retries = retries

    def prompt_snippet(self, _ctx: Any) -> str:
        schema = json.dumps(self.model.model_json_schema())
        return (
            "Respond with ONLY a JSON object (no prose, no code fences) "
            f"conforming to this JSON schema:\n{schema}"
        )

    def parse(self, text: str, _ctx: Any) -> BaseModel:
        candidate = _extract_json(text)
        try:
            return self.model.model_validate_json(candidate)
        except ValidationError as exc:
            # JSON may be valid but wrong-shaped, or not JSON at all;
            # either way the repair prompt carries the error text.
            detail = exc.errors() if hasattr(exc, "errors") else exc
            raise StructuredOutputError(
                f"output did not validate against {self.model.__name__}: {detail}"
            ) from exc
        except ValueError as exc:
            raise StructuredOutputError(
                f"output is not valid JSON for {self.model.__name__}: {exc}"
            ) from exc


class JsonOutputFormat:
    """Parse the reply as a JSON value (dict/list/scalar).

    The stored `into` value is the decoded Python object.
    """

    name = "json"

    def __init__(self, *, retries: int = 2) -> None:
        self.max_parse_retries = retries

    def prompt_snippet(self, _ctx: Any) -> str:
        return "Respond with ONLY valid JSON (no prose, no code fences)."

    def parse(self, text: str, _ctx: Any) -> Any:
        try:
            return json.loads(_extract_json(text))
        except json.JSONDecodeError as exc:
            raise StructuredOutputError(f"output is not valid JSON: {exc}") from exc
