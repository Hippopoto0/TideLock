"""Tests for native provider adapters (recorded SSE fixtures, no network)."""

from __future__ import annotations

import json
import os
import unittest
from types import SimpleNamespace
from unittest import mock

from tidelock import Flow, PipelineState, agent
from tidelock.errors import TideLockError
from tidelock.providers import AnthropicModel, OpenAICompatibleModel


class State(PipelineState):
    answer: str = ""


class FakeTransport:
    def __init__(self, lines: list[str], *, fail_times: int = 0) -> None:
        self._lines = lines
        self._fail_times = fail_times
        self.payloads: list[dict] = []
        self.calls = 0

    def __call__(self, payload):
        self.calls += 1
        self.payloads.append(payload)
        if self._fail_times > 0:
            self._fail_times -= 1
            raise RuntimeError("transient boom")
        return iter(list(self._lines))


def _ctx():
    parts: list[str] = []
    return SimpleNamespace(chunk_sink=parts.append), parts


def _openai_lines() -> list[str]:
    chunks = [
        {"choices": [{"delta": {"content": "Hel"}}]},
        {"choices": [{"delta": {"content": "lo"}}]},
        {
            "choices": [
                {
                    "delta": {
                        "tool_calls": [
                            {"index": 0, "function": {"name": "search", "arguments": '{"q": '}}
                        ]
                    }
                }
            ]
        },
        {"choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"arguments": '"x"}'}}]}}]},
        {"choices": [], "usage": {"total_tokens": 9}},
    ]
    return [f"data: {json.dumps(c)}" for c in chunks] + ["data: [DONE]"]


class TestOpenAICompatible(unittest.TestCase):
    def test_streams_text_and_assembles_tool_calls(self) -> None:
        transport = FakeTransport(_openai_lines())
        model = OpenAICompatibleModel("m", transport=transport)
        ctx, parts = _ctx()
        result = model(
            [{"role": "user", "content": "hi"}],
            [
                {
                    "name": "search",
                    "description": "s",
                    "parameters": {"type": "object", "properties": {"q": {"type": "string"}}},
                }
            ],
            ctx=ctx,
        )
        self.assertEqual(parts, ["Hel", "lo"])
        self.assertEqual(result["content"], "Hello")
        self.assertEqual(result["tool_calls"], [{"name": "search", "args": {"q": "x"}}])
        self.assertEqual(result["usage"], {"total_tokens": 9})
        payload = transport.payloads[0]
        self.assertTrue(payload["stream"])
        self.assertEqual(payload["tools"][0]["function"]["name"], "search")

    def test_retries_transient_failure(self) -> None:
        transport = FakeTransport(_openai_lines(), fail_times=1)
        model = OpenAICompatibleModel("m", transport=transport, max_retries=1)
        result = model([{"role": "user", "content": "hi"}])
        self.assertEqual(result["content"], "Hello")
        self.assertEqual(transport.calls, 2)

    def test_missing_api_key_names_env_var(self) -> None:
        model = OpenAICompatibleModel("m", api_key_env="TIDLOCK_TEST_MISSING_KEY")
        with (
            mock.patch.dict(os.environ, {}, clear=True),
            self.assertRaisesRegex(TideLockError, "TIDLOCK_TEST_MISSING_KEY"),
        ):
            model([{"role": "user", "content": "hi"}])

    def test_runner_integration(self) -> None:
        lines = [
            f"data: {json.dumps({'choices': [{'delta': {'content': 'done'}}]})}",
            "data: [DONE]",
        ]
        model = OpenAICompatibleModel("m", transport=FakeTransport(lines))

        @agent(model=model, into=State.answer)
        def answerer(s: State):
            """Answer."""
            ...

        result = Flow(answerer).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.answer, "done")


def _anthropic_lines() -> list[str]:
    events = [
        {"type": "message_start", "message": {"usage": {"input_tokens": 5}}},
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Yo"}},
        {
            "type": "content_block_start",
            "index": 1,
            "content_block": {"type": "tool_use", "id": "toolu_1", "name": "search"},
        },
        {
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": '{"q": "y"}'},
        },
        {"type": "message_delta", "usage": {"output_tokens": 7}},
        {"type": "message_stop"},
    ]
    lines: list[str] = []
    for event in events:
        lines.append(f"event: {event['type']}")
        lines.append(f"data: {json.dumps(event)}")
    return lines


class TestAnthropic(unittest.TestCase):
    def test_streams_and_assembles(self) -> None:
        transport = FakeTransport(_anthropic_lines())
        model = AnthropicModel("m", transport=transport)
        ctx, parts = _ctx()
        result = model(
            [{"role": "system", "content": "Be brief."}, {"role": "user", "content": "hi"}],
            [{"name": "search", "description": "s", "parameters": {"type": "object"}}],
            ctx=ctx,
        )
        self.assertEqual(parts, ["Yo"])
        self.assertEqual(result["content"], "Yo")
        self.assertEqual(result["tool_calls"], [{"name": "search", "args": {"q": "y"}}])
        self.assertEqual(result["usage"], {"input_tokens": 5, "output_tokens": 7})
        payload = transport.payloads[0]
        self.assertEqual(payload["system"], "Be brief.")
        self.assertEqual(payload["tools"][0]["input_schema"], {"type": "object"})


if __name__ == "__main__":
    unittest.main()
