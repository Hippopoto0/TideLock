"""Tests for TideLock's core execution, checkpointing, and DX surface.

Run with:  uv run python -m unittest discover -s tests
"""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from enum import StrEnum

import pandas as pd

import tidelock.execution as exe
from tidelock import (
    AgentError,
    BudgetExceeded,
    Flow,
    PipelineState,
    agent,
    get_run,
    map,
    record_cost,
    show_run,
    step,
)


class State(PipelineState):
    topic: str = "demo"
    items: list[str]
    pages: list[str]
    values: list[str]
    out: str = ""
    brief: str = ""


class DFState(PipelineState):
    model_config = {"arbitrary_types_allowed": True}

    df: pd.DataFrame | None = None
    seen_ts_dtype: str = ""


class Route(StrEnum):
    HAS_DATA = "has_data"
    EMPTY = "empty"


class TideLockTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.mkdtemp()
        self._old_runs = exe.DEFAULT_RUNS_DIR
        exe.DEFAULT_RUNS_DIR = self._tmp

    def tearDown(self) -> None:
        exe.DEFAULT_RUNS_DIR = self._old_runs
        shutil.rmtree(self._tmp, ignore_errors=True)


class TestGraphAndInference(TideLockTestCase):
    def test_chain_and_state_inference_and_run_kwargs(self) -> None:
        @step
        def alpha(s: State):
            s.values.append("a")

        @step("beta")
        def beta(s: State):
            s.values.append("b")

        @step
        def gamma(s: State):
            s.values.append(f"{s.topic}:c")

        flow = Flow(alpha >> beta >> gamma)
        self.assertIs(flow.state_cls, State)
        result = flow.run(topic="demo")
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.values, ["a", "b", "demo:c"])
        self.assertTrue(result.store.load_run_summary(result.pid)["fingerprint"])

    def test_bare_node_list_chain(self) -> None:
        @step
        def alpha(s: State):
            s.values.append("a")

        @step
        def beta(s: State):
            s.values.append("b")

        result = Flow([alpha, beta]).run()
        self.assertEqual(result.state.values, ["a", "b"])

    def test_enum_routing_with_on(self) -> None:
        @step
        def validate(s: State) -> Route:
            return Route.HAS_DATA if s.items else Route.EMPTY

        @step
        def process(s: State):
            s.out = "processed"

        @step
        def fallback(s: State):
            s.out = "fallback"

        flow = Flow(
            validate.on(Route.HAS_DATA) >> process,
            validate.on(Route.EMPTY) >> fallback,
            state_cls=State,
        )
        self.assertEqual(flow.run(items=["x"]).state.out, "processed")
        self.assertEqual(flow.run(items=[]).state.out, "fallback")


class TestFailureAndResume(TideLockTestCase):
    def test_failure_then_resume_skips_completed(self) -> None:
        calls = {"a": 0, "b": 0}

        @step
        def alpha(s: State):
            calls["a"] += 1
            s.values.append("a")

        @step
        def beta(s: State):
            calls["b"] += 1
            if calls["b"] == 1:
                raise RuntimeError("boom")
            s.values.append("b")

        flow = Flow(alpha >> beta)
        failed = flow.run()
        self.assertEqual(failed.status, "failed")
        self.assertEqual(failed.failed_node, "beta")
        self.assertIsInstance(failed.error, RuntimeError)
        self.assertEqual(failed.store.resolve_run_ref("last-failed"), failed.pid)

        resumed = get_run("last-failed", flow).resume()
        self.assertEqual(resumed.status, "completed")
        self.assertEqual(calls, {"a": 1, "b": 2})
        self.assertEqual(resumed.state.values, ["a", "b"])


class TestMap(TideLockTestCase):
    def test_map_resumes_only_failed_items(self) -> None:
        calls: list[str] = []
        failed_once: set[str] = set()

        def fetch_page(item: str) -> str:
            calls.append(item)
            if item == "bad" and item not in failed_once:
                failed_once.add(item)
                raise RuntimeError("nope")
            return f"page:{item}"

        @step
        def plan(s: State):
            s.items = ["good1", "bad", "good2"]

        flow = Flow(plan >> map(fetch_page, over=State.items, into=State.pages, concurrency=2))
        failed = flow.run()
        self.assertEqual(failed.status, "failed")
        calls.clear()
        resumed = flow.execute(mode="resume", pid=failed.pid, from_node="fetch_page")
        self.assertEqual(resumed.status, "completed")
        self.assertEqual(calls, ["bad"])
        self.assertEqual(resumed.state.pages, ["page:good1", "page:bad", "page:good2"])


class TestCache(TideLockTestCase):
    def test_cache_replays_without_rerunning(self) -> None:
        calls = {"n": 0}

        @step(cache=True)
        def expensive(s: State):
            calls["n"] += 1
            s.out = f"call-{calls['n']}"

        flow = Flow(expensive)
        first = flow.run(topic="same")
        second = flow.run(topic="same")
        self.assertEqual(first.status, "completed")
        self.assertEqual(second.state.out, "call-1")
        self.assertEqual(calls["n"], 1)


class TestContracts(TideLockTestCase):
    def test_requires_fails_fast(self) -> None:
        @step(requires=["values"])
        def needy(s: State):
            s.out = "never"

        @step
        def first(s: State):
            s.out = "first"

        result = Flow(first >> needy).run()
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_node, "needy")

    def test_ensures_fails_when_field_still_empty(self) -> None:
        @step(ensures=["brief"])
        def lazy(s: State):
            s.out = "did other things"

        result = Flow(lazy).run()
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_node, "lazy")


class TestAgent(TideLockTestCase):
    def test_agent_loop_with_tools_and_cost(self) -> None:
        def search(q: str) -> str:
            return f"results about {q}"

        rounds = {"n": 0}

        def fake_model(messages, tool_schemas):
            rounds["n"] += 1
            if rounds["n"] == 1:
                self.assertEqual(tool_schemas[0]["name"], "search")
                return {"content": "", "tool_calls": [{"name": "search", "args": {"q": "x"}}]}
            return {"content": "final brief", "usage": {"cost_usd": 0.25}}

        @agent(model=fake_model, tools=[search], into="brief")
        def researcher(s: State):
            """Research {s.topic} and write a brief."""
            ...

        result = Flow(researcher).run(topic="tides")
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.brief, "final brief")
        self.assertAlmostEqual(result.cost_usd, 0.25)

    def test_agent_step_cap(self) -> None:
        def looping_model(messages, tool_schemas):
            return {"content": "", "tool_calls": [{"name": "noop", "args": {}}]}

        def noop() -> str:
            return "ok"

        @agent(model=looping_model, tools=[noop], into="brief", max_steps=2)
        def looper(s: State):
            """Loop forever."""
            ...

        result = Flow(looper).run()
        self.assertEqual(result.status, "failed")
        self.assertIsInstance(result.error, AgentError)


class TestBudget(TideLockTestCase):
    def test_budget_stops_before_next_step(self) -> None:
        calls = {"b": 0}

        @step
        def pricey(s: State):
            record_cost(2.0)

        @step
        def later(s: State):
            calls["b"] += 1

        result = Flow(pricey >> later, budget=1.0).run()
        self.assertEqual(result.status, "failed")
        self.assertIsInstance(result.error, BudgetExceeded)
        self.assertEqual(calls["b"], 0)


class TestForkAndDiff(TideLockTestCase):
    def test_fork_with_edits_and_diff(self) -> None:
        @step
        def make(s: State):
            s.out = s.topic

        @step
        def finish(s: State):
            s.out = f"done:{s.out}"

        flow = Flow(make >> finish)
        original = flow.run(topic="orig")
        forked = original.fork(at="finish", edits={"topic": "changed", "out": "changed"})
        self.assertEqual(forked.status, "forked")
        rerun = forked.run()
        self.assertEqual(rerun.state.out, "done:changed")
        diff = original.diff(rerun)
        self.assertIn("out", diff)


class TestShowAliases(TideLockTestCase):
    def test_last_alias_and_show(self) -> None:
        @step
        def only(s: State):
            s.out = "hello"

        result = Flow(only).run()
        self.assertEqual(result.store.resolve_run_ref("last"), result.pid)
        self.assertIn("only", show_run(result.store, "last"))
        self.assertIn("hello", show_run(result.store, "last", "only"))


class TestSplitBranchPreservesSiblings(TideLockTestCase):
    def test_fork_at_failed_branch_keeps_completed_siblings(self) -> None:
        calls = {"news": 0, "filings": 0, "reports": 0}
        failed_once = {"done": False}

        @step
        def plan(s: State):
            s.values = []

        @step
        async def branch_news(s: State):
            calls["news"] += 1
            s.values.append("news")

        @step
        async def branch_filings(s: State):
            calls["filings"] += 1
            if not failed_once["done"]:
                failed_once["done"] = True
                raise RuntimeError("rate limit")
            s.values.append("filings")

        @step
        async def branch_reports(s: State):
            calls["reports"] += 1
            s.values.append("reports")

        @step
        def merge(s: State):
            s.out = ",".join(s.values)

        from tidelock import split

        flow = Flow(plan >> split(branch_news, branch_filings, branch_reports) >> merge)
        failed = flow.run()
        self.assertEqual(failed.status, "failed")
        self.assertEqual(calls, {"news": 1, "filings": 1, "reports": 1})

        calls.update(news=0, filings=0, reports=0)
        rerun = failed.fork(at="branch_filings").run()
        self.assertEqual(rerun.status, "completed")
        # Completed siblings must NOT re-run; only the failed branch does.
        self.assertEqual(calls, {"news": 0, "filings": 1, "reports": 0})


class TestDataFrameSQLite(TideLockTestCase):
    def test_dataframe_dtypes_survive_checkpoint_and_resume(self) -> None:
        attempts = {"n": 0}

        @step
        def make(s: DFState):
            s.df = pd.DataFrame(
                {
                    "ts": pd.to_datetime(["2026-01-01", "2026-01-02"]),
                    "i": pd.array([1, None], dtype="Int64"),
                    "f": [1.5, 2.5],
                    "label": ["a", "b"],
                }
            )

        @step
        def check(s: DFState):
            attempts["n"] += 1
            s.seen_ts_dtype = str(s.df["ts"].dtype)
            if attempts["n"] == 1:
                raise RuntimeError("crash so the next attempt resumes from checkpoint")

        flow = Flow(make >> check)
        failed = flow.run()
        self.assertEqual(failed.status, "failed")

        # Checkpoint on disk is SQLite, with dtypes intact.
        fields = failed.store.load_checkpoint_fields(failed.pid, "make")
        df = fields["df"]
        self.assertTrue(str(df["ts"].dtype).startswith("datetime64"))
        self.assertEqual(str(df["i"].dtype), "Int64")
        self.assertEqual(df["i"].isna().sum(), 1)
        self.assertEqual(df["label"].tolist(), ["a", "b"])

        resumed = get_run(failed.pid, flow).resume()
        self.assertEqual(resumed.status, "completed")
        self.assertTrue(resumed.state.seen_ts_dtype.startswith("datetime64"))

    def test_legacy_csv_checkpoint_still_loads(self) -> None:
        @step
        def make(s: DFState):
            s.df = pd.DataFrame({"x": [1, 2]})

        flow = Flow(make)
        result = flow.run()
        self.assertEqual(result.status, "completed")
        # Simulate a pre-SQLite run by writing the legacy CSV encoding.
        node_dir = os.path.join(result.store.runs_dir, result.pid, "make")
        pd.DataFrame({"x": [7, 8]}).to_csv(os.path.join(node_dir, "df.csv"), index=True)
        os.unlink(os.path.join(node_dir, "df.sqlite"))
        fields = result.store.load_checkpoint_fields(result.pid, "make")
        self.assertEqual(fields["df"]["x"].tolist(), [7, 8])


class TestNodeReuseAndStores(TideLockTestCase):
    def test_same_node_shared_by_two_flows(self) -> None:
        @step
        def shared_step(s: State):
            s.values.append("shared")

        @step
        def ending_a(s: State):
            s.out = "a"

        @step
        def ending_b(s: State):
            s.out = "b"

        flow_a = Flow(shared_step >> ending_a)
        flow_b = Flow(shared_step >> ending_b)
        # Nodes are immutable specs: building flow_b must not rewire flow_a.
        result_a = flow_a.run()
        result_b = flow_b.run()
        self.assertEqual((result_a.state.out, result_a.state.values), ("a", ["shared"]))
        self.assertEqual((result_b.state.out, result_b.state.values), ("b", ["shared"]))

    def test_custom_runs_dir_isolates_runs(self) -> None:
        @step
        def only(s: State):
            s.out = "custom"

        custom = os.path.join(self._tmp, "custom-runs")
        result = Flow(only, runs_dir=custom).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.store.runs_dir, custom)
        self.assertIn(result.pid, result.store._list_run_ids())
        # The default (patched) runs dir did not gain this run.
        from tidelock.store import RunStore

        self.assertNotIn(result.pid, RunStore(self._tmp)._list_run_ids())


class TestTypedContracts(TideLockTestCase):
    def test_fieldref_requires_and_writes(self) -> None:
        @step(writes=[State.values])
        def produce(s: State):
            s.values.append("x")

        @step(requires=[State.values], writes=[State.out])
        def consume(s: State):
            s.out = ",".join(s.values)

        result = Flow(produce >> consume).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.out, "x")

    def test_empty_dataframe_fails_requires(self) -> None:
        @step
        def make_empty(s: DFState):
            s.df = pd.DataFrame({"x": []})

        @step(requires=[DFState.df])
        def needy(s: DFState):
            s.seen_ts_dtype = "ran"

        # Undeclared upstream producer: construction is permissive, but the
        # runtime contract now treats an empty DataFrame as empty.
        result = Flow(make_empty >> needy).run()
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_node, "needy")

    def test_writes_presence_checked_at_runtime(self) -> None:
        @step(writes=[DFState.df])
        def liar(s: DFState):
            s.seen_ts_dtype = "changed"

        result = Flow(liar).run()  # df stayed None despite declaring writes
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_node, "liar")

    def test_graph_validation_rejects_unproduced_requires(self) -> None:
        @step(writes=[State.values])
        def produce(s: State):
            s.values.append("x")

        @step(requires=[State.brief])
        def consume(s: State):
            s.out = s.brief

        with self.assertRaisesRegex(ValueError, "requires field 'brief'"):
            Flow(produce >> consume)

    def test_graph_validation_permissive_for_undeclared_upstream(self) -> None:
        @step
        def produce(s: State):
            s.brief = "hi"

        @step(requires=[State.brief])
        def consume(s: State):
            s.out = s.brief

        # Legacy steps declare no writes: construction stays permissive.
        result = Flow(produce >> consume).run()
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.state.out, "hi")

    def test_agent_and_map_declare_writes_automatically(self) -> None:
        def fake_model(messages, tool_schemas):
            return {"content": "answer"}

        @agent(model=fake_model, into=State.brief)
        def researcher(s: State):
            """Answer about {s.topic}."""
            ...

        self.assertEqual(researcher.writes, ("brief",))
        self.assertEqual(map(str, over=State.items, into=State.pages).writes, ("pages",))


if __name__ == "__main__":
    unittest.main()
