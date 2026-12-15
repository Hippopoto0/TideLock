"""Tests for the optional A2UI plugin (skipped without the SDK installed)."""

from __future__ import annotations

import importlib.util
import json
import shutil
import tempfile
import unittest

import tidelock.execution as exe
from tidelock import (
    Flow,
    PipelineState,
    agent,
    button_component,
    card,
    column,
    path_text_component,
    step,
)

HAS_A2UI = importlib.util.find_spec("a2ui") is not None


class State(PipelineState):
    prompt_text: str = ""
    ui_messages: list[dict]
    answer_text: str = ""


def sample_messages(plugin, surface_id: str = "main") -> list[dict]:
    builder = plugin.builder(surface_id)
    builder.create_surface().update_components(
        [
            column("root", ["card1"]),
            card("card1", "inner"),
            column("inner", ["title", "confirmBtn"]),
            path_text_component("title", "/title"),
            *button_component("confirmBtn", "btnLabel", "Confirm", "confirm", {"choice": "x"}),
        ]
    ).update_data_model({"title": "Kyoto morning"})
    return builder.validated(plugin)


@unittest.skipUnless(HAS_A2UI, "a2ui-agent-sdk not installed (pip install 'tidelock[a2ui]')")
class TestA2uiPlugin(unittest.TestCase):
    def setUp(self) -> None:
        from tidelock.a2ui import A2uiPlugin

        self.plugin = A2uiPlugin()
        self._tmp = tempfile.mkdtemp()
        self._old = exe.DEFAULT_RUNS_DIR
        exe.DEFAULT_RUNS_DIR = self._tmp

    def tearDown(self) -> None:
        exe.DEFAULT_RUNS_DIR = self._old
        shutil.rmtree(self._tmp, ignore_errors=True)

    def test_builder_validates_against_catalog(self) -> None:
        messages = sample_messages(self.plugin)
        self.assertEqual([m["version"] for m in messages], ["1.0"] * 3)
        self.assertEqual(messages[0]["createSurface"]["surfaceId"], "main")

    def test_update_only_messages_validate_after_create(self) -> None:
        # Regression: a second parse() emitting only updates (no
        # createSurface) must validate against the carried surface state.
        sample_messages(self.plugin)
        builder = self.plugin.builder("main")
        builder.update_components(
            [
                column("root", ["card1"]),
                card("card1", "inner"),
                column("inner", ["title"]),
                path_text_component("title", "/title"),
            ]
        ).update_data_model({"title": "Updated title"})
        messages = builder.validated(self.plugin)
        self.assertEqual(len(messages), 2)

    def test_agent_a2ui_flow(self) -> None:
        plugin = self.plugin
        expected = sample_messages(plugin)
        wire_text = "\n".join(f"<a2ui-json>\n{json.dumps(m)}\n</a2ui-json>" for m in expected)

        def fake_model(messages, tool_schemas):
            return wire_text

        @agent(model=fake_model, into=State.ui_messages, a2ui=True, requires=[State.prompt_text])
        def render(s: State):
            """Plan {s.prompt_text} as an interactive card."""
            ...

        @step(requires=[State.ui_messages], writes=[State.answer_text])
        def polish(s: State):
            s.answer_text = "rendered"

        result = Flow(render >> polish, plugins=[plugin]).run(prompt_text="Kyoto morning")
        self.assertEqual(result.status, "completed")
        self.assertEqual(len(result.state.ui_messages), 3)
        self.assertEqual(result.state.answer_text, "rendered")

    def test_invalid_a2ui_output_fails_step(self) -> None:
        def bad_model(messages, tool_schemas):
            return (
                '<a2ui-json>\n{"version": "1.0", "createSurface": {"surfaceId": 1}}\n</a2ui-json>'
            )

        @agent(model=bad_model, into=State.ui_messages, a2ui=True, requires=[State.prompt_text])
        def render(s: State):
            """Plan {s.prompt_text}."""
            ...

        result = Flow(render, plugins=[self.plugin]).run(prompt_text="x")
        self.assertEqual(result.status, "failed")
        self.assertIn("invalid output via output_format", str(result.error))


@unittest.skipUnless(HAS_A2UI, "a2ui-agent-sdk not installed")
class TestA2uiStreaming(unittest.TestCase):
    def test_stream_session_yields_incremental_messages(self) -> None:
        from tidelock.a2ui import A2uiOutputFormat, A2uiPlugin

        plugin = A2uiPlugin()
        fmt = A2uiOutputFormat(plugin)
        session = fmt.open_stream(None)
        wire = [
            {
                "version": "1.0",
                "createSurface": {"surfaceId": "stream1", "catalogId": plugin.catalog_ids[0]},
            },
            {
                "version": "1.0",
                "updateComponents": {
                    "surfaceId": "stream1",
                    "components": [
                        {"id": "root", "component": "Column", "children": ["t"]},
                        {"id": "t", "component": "Text", "text": "Hello"},
                    ],
                },
            },
        ]
        text = "\n".join(f"<a2ui-json>\n{json.dumps(m)}\n</a2ui-json>" for m in wire)
        batches: list = []
        for i in range(0, len(text), 25):
            batches.extend(session.feed(text[i : i + 25]))
        batches.extend(session.finish())
        flat = [m for batch in batches for m in batch]
        self.assertTrue(any("createSurface" in m for m in flat))
        self.assertTrue(any("updateComponents" in m for m in flat))
        # createSurface arrives before the full text has been fed.
        first = next(b for b in batches if b)
        self.assertIn("createSurface", first[0])
        # finish() registered carried state: update-only parse now works.
        update_only = json.dumps(wire[1])
        parsed = plugin.parse(f"<a2ui-json>\n{update_only}\n</a2ui-json>")
        self.assertEqual(parsed[0]["updateComponents"]["surfaceId"], "stream1")


@unittest.skipUnless(HAS_A2UI, "a2ui-agent-sdk not installed")
class TestChatStream(unittest.TestCase):
    def test_collect_cli_text_deltas(self) -> None:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).parent.parent / "examples" / "a2ui_chat"))
        import pipeline

        deltas: list[str] = []
        lines = [
            json.dumps({"type": "step_start", "part": {"id": "p1", "type": "step-start"}}),
            json.dumps({"type": "text", "part": {"id": "p1", "type": "text", "text": "Hel"}}),
            json.dumps({"type": "text", "part": {"id": "p1", "type": "text", "text": "Hello"}}),
            json.dumps({"type": "step_finish", "part": {"id": "p1", "type": "step-finish"}}),
        ]
        result = pipeline.collect_cli_text(lines, deltas.append)
        self.assertEqual(result, "Hello")
        self.assertEqual(deltas, ["Hel", "lo"])

    def test_sse_chat_stream_endpoint(self) -> None:
        import os
        import subprocess
        import sys
        import time
        import urllib.request
        from pathlib import Path

        root = Path(__file__).parent.parent
        env = {**os.environ, "PORT": "8199"}
        env.pop("TIDLOCK_DEMO_MODEL", None)
        proc = subprocess.Popen(
            [sys.executable, str(root / "examples" / "a2ui_chat" / "server.py")],
            cwd=tempfile.mkdtemp(),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            for _ in range(50):
                try:
                    with urllib.request.urlopen(
                        "http://127.0.0.1:8199/api/healthz", timeout=2
                    ) as r:
                        if r.status == 200:
                            break
                except Exception:
                    time.sleep(0.2)
            req = urllib.request.Request(
                "http://127.0.0.1:8199/api/chat/stream",
                data=json.dumps({"text": "Plan a morning in Kyoto"}).encode(),
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=60) as resp:
                body = resp.read().decode()
            self.assertIn("event: progress", body)
            self.assertIn("StepOutputPartial", body)
            self.assertIn("event: result", body)
            self.assertIn('"status": "completed"', body)
        finally:
            proc.terminate()


if __name__ == "__main__":
    unittest.main()
