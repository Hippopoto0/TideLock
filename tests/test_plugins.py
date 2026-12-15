"""Tests for the plugin system: lifecycle, memory, tools, discovery."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from typing import Any

from pydantic import BaseModel

import tidelock.execution as exe
from tidelock import (
    Flow,
    PipelineState,
    Plugin,
    SqliteMemory,
    ToolApprovalPolicy,
    agent,
    discover_plugins,
    get_run,
    has_successful_tool_call,
    step,
    step_count_is,
    tool,
)
from tidelock.events import RunCompleted, RunStarted
from tidelock.memory import InMemoryMemory, MemoryRecord
from tidelock.testing import FakeModel, RecordingPlugin


class State(PipelineState):
    topic: str = "tides"
    claims: str = ""
    brief: str = ""
    out: str = ""


class PluginTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.mkdtemp()
        self._old = exe.DEFAULT_RUNS_DIR
        exe.DEFAULT_RUNS_DIR = self._tmp

    def tearDown(self) -> None:
        exe.DEFAULT_RUNS_DIR = self._old
        shutil.rmtree(self._tmp, ignore_errors=True)


class CountingMemory(InMemoryMemory):
    def __init__(self) -> None:
        super().__init__(name="notes")
        self.recall_calls = 0

    async def recall(self, ctx: Any, query: str, *, limit: int = 5) -> list[MemoryRecord]:
        self.recall_calls += 1
        return await super().recall(ctx, query, limit=limit)


class TestPluginRegistration(PluginTestCase):
    def test_duplicate_and_version_checked(self) -> None:
        @step
        def only(s: State):
            s.out = "x"

        flow = Flow(only).use(RecordingPlugin("dup"))
        with self.assertRaisesRegex(ValueError, "duplicate plugin"):
            flow.use(RecordingPlugin("dup"))

        class Future(Plugin):
            name = "future"
            api_version = 99

        with self.assertRaisesRegex(ValueError, "api_version"):
            flow.use(Future())

    def test_recording_plugin_sees_lifecycle(self) -> None:
        recorder = RecordingPlugin()

        @step
        def only(s: State):
            s.out = "done"

        result = Flow(only, plugins=[recorder]).run()
        self.assertEqual(result.status, "completed")
        kinds = [type(e).__name__ for e in recorder.events]
        self.assertEqual(kinds[0], "RunStarted")
        self.assertIn("StepStarted", kinds)
        self.assertIn("StepCompleted", kinds)
        self.assertEqual(kinds[-1], "RunCompleted")
        self.assertIn(("before_step", "only"), recorder.hooks)
        self.assertIn(("after_step", "only"), recorder.hooks)
        self.assertIsInstance(recorder.events[0], RunStarted)
        self.assertIsInstance(recorder.events[-1], RunCompleted)

    def test_step_receives_context(self) -> None:
        @step
        def priced(s: State, ctx):
            ctx.record_cost(0.5)
            s.out = "priced"

        result = Flow(priced).run()
        self.assertEqual(result.status, "completed")
        self.assertAlmostEqual(result.cost_usd, 0.5)


class TestMemoryBackends(PluginTestCase):
    def test_inmemory_recall_ranking(self) -> None:
        async def run() -> None:
            mem = InMemoryMemory()
            await mem.remember(
                None,
                [MemoryRecord(text="solar solar capacity"), MemoryRecord(text="wind turbines")],
            )
            hits = await mem.recall(None, "solar capacity")
            self.assertEqual(len(hits), 1)
            self.assertIn("solar", hits[0].text)

        import asyncio

        asyncio.run(run())

    def test_sqlite_memory_persists_across_instances(self) -> None:
        import asyncio
        import os

        path = os.path.join(self._tmp, "mem.sqlite")

        async def run() -> None:
            first = SqliteMemory(path, name="notes")
            await first.remember(None, [MemoryRecord(text="tidal energy grows", metadata={"k": 1})])
            second = SqliteMemory(path, name="notes")
            hits = await second.recall(None, "tidal energy")
            self.assertEqual(len(hits), 1)
            self.assertEqual(hits[0].metadata["k"], 1)

        asyncio.run(run())


class TestAgentMemory(PluginTestCase):
    def test_recall_injected_and_remembered_across_runs(self) -> None:
        memory = InMemoryMemory(name="notes")
        model = FakeModel(["first answer", "second answer"])

        @agent(model=model, into=State.claims, memory="notes", requires=[State.topic])
        def research(s: State):
            """Research {s.topic} thoroughly."""
            ...

        flow = Flow(research, plugins=[memory])
        first = flow.run()
        self.assertEqual(first.status, "completed")
        self.assertEqual(len(memory.records), 1)
        second = flow.run()
        self.assertEqual(second.status, "completed")
        second_messages = model.calls[1]["messages"]
        self.assertTrue(any("first answer" in m["content"] for m in second_messages))

    def test_recall_journaled_across_resume(self) -> None:
        memory = CountingMemory()
        attempts = {"n": 0}

        def flaky_model(messages, tool_schemas):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("provider down")
            return "recovered answer"

        @agent(model=flaky_model, into=State.claims, memory="notes")
        def research(s: State):
            """Research {s.topic}."""
            ...

        flow = Flow(research, plugins=[memory])
        failed = flow.run()
        self.assertEqual(failed.status, "failed")
        resumed = get_run(failed.pid, flow).resume()
        self.assertEqual(resumed.status, "completed")
        self.assertEqual(resumed.state.claims, "recovered answer")
        # The live backend was queried once; resume replayed the journal.
        self.assertEqual(memory.recall_calls, 1)
        self.assertEqual(len(memory.records), 1)


class SearchInput(BaseModel):
    q: str


class TestTypedTools(PluginTestCase):
    def test_tool_validation_error_goes_back_to_model(self) -> None:
        called = {"n": 0}

        @tool(input_model=SearchInput)
        def search(ctx, parsed: SearchInput) -> str:
            called["n"] += 1
            return parsed.q

        def model(messages, tool_schemas):
            last = messages[-1]
            if last.get("role") == "tool" and "Tool error" in last["content"]:
                return "handled the error"
            return {"content": "", "tool_calls": [{"name": "search", "args": {"q": 123}}]}

        @agent(model=model, tools=[search], into=State.claims)
        def researcher(s: State):
            """Research {s.topic}."""
            ...

        result = Flow(researcher).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.claims, "handled the error")
        self.assertEqual(called["n"], 0)

    def test_approval_policy_can_deny_tool(self) -> None:
        called = {"n": 0}

        @tool(input_model=SearchInput, needs_approval=True)
        def search(ctx, parsed: SearchInput) -> str:
            called["n"] += 1
            return "found"

        def model(messages, tool_schemas):
            last = messages[-1]
            if last.get("role") == "tool" and "denied" in last["content"]:
                return "proceeded without the tool"
            return {"content": "", "tool_calls": [{"name": "search", "args": {"q": "x"}}]}

        @agent(model=model, tools=[search], into=State.claims)
        def researcher(s: State):
            """Research {s.topic}."""
            ...

        policy = ToolApprovalPolicy("policy", lambda ctx, tool_obj, parsed: False)
        result = Flow(researcher, plugins=[policy]).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.claims, "proceeded without the tool")
        self.assertEqual(called["n"], 0)

    def test_stop_when_has_successful_tool_call(self) -> None:
        @tool(input_model=SearchInput)
        def search(ctx, parsed: SearchInput) -> str:
            return "found"

        model = FakeModel([{"content": "", "tool_calls": [{"name": "search", "args": {"q": "x"}}]}])

        @agent(
            model=model,
            tools=[search],
            into=State.claims,
            stop_when=[has_successful_tool_call("search"), step_count_is(5)],
        )
        def researcher(s: State):
            """Research {s.topic}."""
            ...

        result = Flow(researcher).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(len(model.calls), 1)


class TestDiscovery(PluginTestCase):
    def test_discover_plugins_from_entry_points(self) -> None:
        class FakeEP:
            name = "fake"

            def load(self):
                return lambda: RecordingPlugin("discovered")

        found = discover_plugins([FakeEP()])
        self.assertEqual([p.name for p in found], ["discovered"])


class TestOutputFormatAndRegistry(PluginTestCase):
    def test_generic_output_format_transforms_agent_output(self) -> None:
        class UpperFormat:
            name = "upper"

            def prompt_snippet(self, ctx):
                return "Respond concisely."

            def parse(self, text, ctx):
                return text.upper()

        @agent(
            model=lambda messages, schemas: "quiet answer",
            into=State.brief,
            output_format=UpperFormat(),
        )
        def shouter(s: State):
            """Answer about {s.topic}."""
            ...

        result = Flow(shouter).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.brief, "QUIET ANSWER")

    def test_streaming_format_emits_partial_events(self) -> None:
        from tidelock import StepOutputPartial

        class ChunkSession:
            def feed(self, chunk):
                return [chunk.upper()]

            def finish(self):
                return []

        class ChunkFormat:
            name = "chunk"

            def prompt_snippet(self, ctx):
                return ""

            def parse(self, text, ctx):
                return {"final": text}

            def open_stream(self, ctx):
                return ChunkSession()

        @agent(
            model=FakeModel(["abcd"], chunks=["ab", "cd"]),
            into=State.brief,
            output_format=ChunkFormat(),
        )
        def streamer(s: State):
            """Stream."""
            ...

        recorder = RecordingPlugin()
        result = Flow(streamer).use(recorder).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.brief, {"final": "abcd"})
        partials = [e.value for e in recorder.events if isinstance(e, StepOutputPartial)]
        self.assertEqual(partials, ["AB", "CD"])

    def test_plain_text_agent_streams_deltas_by_default(self) -> None:
        from tidelock import StepOutputPartial

        @agent(model=FakeModel(["hello world"], chunks=["hello ", "world"]), into=State.brief)
        def texter(s: State):
            """Answer."""
            ...

        recorder = RecordingPlugin()
        result = Flow(texter).use(recorder).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.brief, "hello world")
        partials = [e.value for e in recorder.events if isinstance(e, StepOutputPartial)]
        self.assertEqual(partials, ["hello ", "world"])

    def test_plain_text_agent_emits_final_partial_without_chunking(self) -> None:
        from tidelock import StepOutputPartial

        @agent(model=lambda messages, schemas: "instant answer", into=State.brief)
        def instant(s: State):
            """Answer."""
            ...

        recorder = RecordingPlugin()
        result = Flow(instant).use(recorder).run()
        self.assertEqual(result.status, "completed")
        partials = [e.value for e in recorder.events if isinstance(e, StepOutputPartial)]
        self.assertEqual(partials, ["instant answer"])

    def test_capability_registry_resolve_and_conflict(self) -> None:
        from tidelock import CapabilityRegistry
        from tidelock.memory import Memory

        registry = CapabilityRegistry()
        memory = InMemoryMemory(name="notes")
        registry.register(Memory, "notes", memory)
        self.assertIs(registry.resolve(Memory, "notes"), memory)
        self.assertEqual(registry.snapshot(), {"Memory": ["notes"]})
        with self.assertRaisesRegex(ValueError, "already registered"):
            registry.register(Memory, "notes", InMemoryMemory(name="notes"))

    def test_step_resolves_memory_capability_via_ctx(self) -> None:
        seen: dict[str, Any] = {}

        @step(writes=[State.out])
        async def reader(s: State, ctx):
            memory = ctx.memory("notes")
            seen["type"] = type(memory).__name__
            s.out = "read"

        flow = Flow(reader).use(InMemoryMemory(name="notes"))
        result = flow.run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(seen["type"], "InMemoryMemory")


if __name__ == "__main__":
    unittest.main()
