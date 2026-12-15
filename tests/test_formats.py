"""Tests for structured/JSON output formats and the repair loop."""

from __future__ import annotations

import unittest
from typing import Any

from pydantic import BaseModel

from tidelock import Flow, JsonOutputFormat, PipelineState, PydanticOutputFormat, agent
from tidelock.testing import FakeModel


class Answer(BaseModel):
    name: str
    count: int


class State(PipelineState):
    answer: Any = None
    data: Any = None


class TestStructuredOutput(unittest.TestCase):
    def test_valid_structured_output(self) -> None:
        @agent(model=FakeModel(['{"name": "x", "count": 3}']), into=State.answer, structured=Answer)
        def answerer(s: State):
            """Answer."""
            ...

        result = Flow(answerer).run()
        self.assertEqual(result.status, "completed")
        self.assertIsInstance(result.state.answer, Answer)
        self.assertEqual(result.state.answer.count, 3)

    def test_repair_loop_fixes_invalid_output(self) -> None:
        model = FakeModel(['{"name": "x"}', '{"name": "x", "count": 2}'])

        @agent(model=model, into=State.answer, structured=Answer)
        def answerer(s: State):
            """Answer."""
            ...

        result = Flow(answerer).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.answer.count, 2)
        self.assertEqual(len(model.calls), 2)
        repair_messages = model.calls[1]["messages"]
        self.assertIn("invalid", repair_messages[-1]["content"])

    def test_repair_exhaustion_fails_step(self) -> None:
        model = FakeModel(["nope", "still nope", "nah"])

        @agent(model=model, into=State.answer, structured=Answer)
        def answerer(s: State):
            """Answer."""
            ...

        result = Flow(answerer).run()
        self.assertEqual(result.status, "failed")
        self.assertEqual(len(model.calls), 3)  # initial + 2 retries

    def test_snippet_contains_schema(self) -> None:
        snippet = PydanticOutputFormat(Answer).prompt_snippet(None)
        self.assertIn("count", snippet)
        self.assertIn("integer", snippet)

    def test_json_format(self) -> None:
        fmt = JsonOutputFormat()
        self.assertEqual(fmt.parse('```json\n{"a": 1}\n```', None), {"a": 1})
        self.assertEqual(fmt.parse('here: {"a": 2} done', None), {"a": 2})

    def test_structured_and_output_format_conflict(self) -> None:
        with self.assertRaises(ValueError):

            @agent(
                model=FakeModel(["x"]),
                into=State.answer,
                structured=Answer,
                output_format=JsonOutputFormat(),
            )
            def conflicted(s: State):
                """Answer."""
                ...


if __name__ == "__main__":
    unittest.main()
