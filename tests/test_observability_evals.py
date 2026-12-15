"""Tests for the evals harness and observability plugins."""

from __future__ import annotations

import io
import json
import logging
import tempfile
import unittest
from typing import Any

from tidelock import Flow, PipelineState, agent
from tidelock.observability import LoggingPlugin, OtelPlugin
from tidelock.testing import EvalCase, FakeModel, run_evals


class State(PipelineState):
    topic: str = "t"
    answer: Any = None


class FakeSpan:
    def __init__(self, name: str) -> None:
        self.name = name
        self.attributes: dict[str, Any] = {}
        self.ended = False

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value

    def get_context(self) -> str:
        return f"ctx:{self.name}"

    def end(self) -> None:
        self.ended = True


class FakeTracer:
    def __init__(self) -> None:
        self.spans: list[FakeSpan] = []

    def start_span(self, name: str, context: Any = None) -> FakeSpan:
        span = FakeSpan(name)
        span.attributes["_parent_context"] = context
        self.spans.append(span)
        return span


def _flow() -> Flow:
    @agent(model=FakeModel(["HELLO", "BYE", "BYE"]), into=State.answer)
    def answerer(s: State):
        """Answer about {s.topic}."""
        ...

    return Flow(answerer)


class TestEvals(unittest.TestCase):
    def test_run_evals_pass_fail_and_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            report = run_evals(
                _flow(),
                [
                    EvalCase("good", {"topic": "a"}, {"answer": "HELLO"}),
                    EvalCase("bad", {"topic": "b"}, {"answer": "HELLO"}),
                    EvalCase("pred", {"topic": "c"}, {"answer": lambda v: v.startswith("B")}),
                ],
                runs_dir=tmp,
            )
        self.assertEqual(report.total, 3)
        self.assertEqual(report.passed_count, 2)
        self.assertEqual(report.failed_count, 1)
        self.assertFalse(report.passed)
        failed = [r for r in report.results if not r.passed][0]
        self.assertEqual(failed.name, "bad")
        self.assertIn("expected 'HELLO', got 'BYE'", failed.failures[0])
        with self.assertRaises(AssertionError) as ctx:
            report.assert_all()
        self.assertIn("FAIL bad", str(ctx.exception))
        data = report.to_dict()
        self.assertEqual(data["results"][1]["name"], "bad")

    def test_run_evals_all_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            report = run_evals(
                _flow(), [EvalCase("ok", {"topic": "a"}, {"answer": "HELLO"})], runs_dir=tmp
            )
        self.assertTrue(report.passed)
        self.assertIs(report.assert_all(), report)


class TestObservability(unittest.TestCase):
    def test_logging_plugin_emits_json_lines(self) -> None:
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        logger = logging.getLogger("tidelock-test-logging")
        logger.handlers = [handler]
        logger.setLevel(logging.INFO)
        logger.propagate = False
        try:

            @agent(model=FakeModel(["hi"], chunks=["h", "i"]), into=State.answer)
            def answerer(s: State):
                """Answer."""
                ...

            result = Flow(answerer).use(LoggingPlugin(logger_name="tidelock-test-logging")).run()
            self.assertEqual(result.status, "completed")
        finally:
            logger.handlers = []
        lines = [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]
        events = [line["event"] for line in lines]
        self.assertIn("RunStarted", events)
        self.assertIn("StepCompleted", events)
        # Partial events are suppressed by default.
        self.assertNotIn("StepOutputPartial", events)

    def test_otel_plugin_span_tree_with_fake_tracer(self) -> None:
        tracer = FakeTracer()

        @agent(model=FakeModel(["hi"]), into=State.answer)
        def answerer(s: State):
            """Answer."""
            ...

        result = Flow(answerer).use(OtelPlugin(tracer=tracer)).run()
        self.assertEqual(result.status, "completed")
        names = [s.name for s in tracer.spans]
        self.assertTrue(names[0].startswith("run "))
        self.assertTrue(any(n.startswith("step answerer") for n in names))
        self.assertTrue(all(s.ended for s in tracer.spans))
        step_span = next(s for s in tracer.spans if s.name.startswith("step"))
        self.assertEqual(step_span.attributes["tidelock.node"], "answerer")


if __name__ == "__main__":
    unittest.main()
