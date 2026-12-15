# TideLock

**Zero-infrastructure workflow orchestration with automatic checkpointing.**

TideLock lets you write data/agent pipelines as a DAG of Python steps. Every
step is automatically checkpointed to plain files — so when a step fails, you
fix the bug (or fix the *state*) and resume from exactly that node, skipping
everything that already completed. No database, no scheduler, no web UI, no
cloud.

```bash
pip install tidelock
```

The whole framework in one screen — step names and the state class are
inferred, `>>` chains, and `cli()` gives you `run`/`resume`/`runs`/`show`/
`diff`/`fork`/`inspect` for free:

```python
from tidelock import Flow, PipelineState, cli, step


class State(PipelineState):
    records: list[dict]
    total: int = 0


@step
def fetch(s: State):
    s.records = [{"id": 1, "value": 21}, {"id": 2, "value": 21}]


@step
def process(s: State):
    for record in s.records:
        record["value"] *= 2
    s.total = sum(r["value"] for r in s.records)


flow = Flow(fetch >> process)  # state class inferred from annotations

if __name__ == "__main__":
    cli()
```

```bash
python pipeline.py run
python pipeline.py runs
python pipeline.py show last process
python pipeline.py resume last-failed
```

---

## Why TideLock?

Every workflow orchestration tool asks you to set up infrastructure before you
can run a pipeline:

| Tool | Infrastructure needed |
|------|----------------------|
| **Prefect** | Server + database |
| **Metaflow** | AWS stack (S3, metadata service) |
| **Airflow** | Database + scheduler + web server |
| **Dagster** | Dagit web UI + database + daemon |
| **LangGraph** (for durable runs) | Checkpointer backend (usually Postgres) + app server to hold pauses |
| **TideLock** | **Nothing** — `pip install` and run |

If you're building a pipeline on a single machine — ETL, batch processing,
research analysis, or LLM/agent workflows whose steps cost real money — you
shouldn't need a platform team to get crash recovery, forking, and replay.
TideLock is the middle ground between "a raw Python script that loses all
progress on failure" and "a full orchestration platform that needs a
`docker-compose up`".

It is deliberately **not** a smaller LangGraph. It doesn't do model-provider
abstraction, multi-agent roleplay, or hosted tracing. What it does, locally
and as plain files, is the operational loop around a run: **checkpoint,
resume, fork, diff, edit, replay**.

---

## How it works

### Steps

A step is a function taking shared state and optionally returning a routing
label. Sync and async both work. `@step` works bare (name inferred), with a
name, or with options:

```python
@step
async def fetch(s: State): ...


@step("gather", retries=3, retry_delay=2.0, cache=True)
async def gather(s: State) -> Route | None: ...


@step(retry=RetryPolicy(attempts=4, delay=1.0, backoff=2.0, jitter=0.25, on=RateLimitError))
async def gather(s: State): ...
```

Useful step-level helpers:

- **Typed contracts** — declare step inputs/outputs with FieldRefs
  (`State.findings`), not magic strings: a typo'd field fails at import,
  not mid-run. `requires` gates entry (non-empty; empty DataFrames count
  as empty), `ensures` gates exit (non-empty output), and `writes`
  declares produced fields (presence-checked after the step). The
  `@requires`/`@ensures` decorators take the same FieldRefs (or strings).

  ```python
  @step(requires=[State.context], ensures=[State.answer], writes=[State.answer])
  async def answer(s: State):
      s.answer = await llm(f"Answer using:\n{s.context}")
  ```

  When every upstream step declares `writes`, `Flow(...)` validates at
  construction time that each `requires` is actually produced upstream
  (or has a non-empty initial default). Undeclared legacy steps stay
  permissive, so adoption is incremental. `@agent(..., into=State.claims,
  requires=[State.topic])` and `map(..., into=State.sources)` declare
  their output field as `writes` automatically.
- **Approval gates** — `approve("Send 40 emails?")` prompts on a TTY and
  assumes the default when headless, so CI stays runnable:

  ```python
  if not approve(f"Publish {len(s.drafts)} drafts?"):
      return "skipped"
  ```
- **Cost recording** — `record_cost(0.12)` inside any step feeds the run's
  recorded spend, which `--budget` enforces (see CLI). TideLock can't know
  what your API calls cost unless you tell it; recording is explicit.
- **Caching** — `@step(cache=True)` memoises the step by a hash of the full
  input state. Identical inputs replay from `.pipeline_runs/_cache/`
  instead of re-calling (watch for the `↺` line). `resume --replay` applies
  this to every step. Caches are shared across runs on the same machine and
  only cover msgpack-serialisable fields (DataFrames are excluded).

### Graph DSL

Edges chain freely, and routing labels can be `StrEnum` members (a typo is
then a type error, not a silently dead branch):

```python
class Route(StrEnum):
    HAS_DATA = "has_data"
    EMPTY = "empty"


Flow(
    fetch >> validate >> process,  # chains just work
    validate.on(Route.HAS_DATA) >> enrich >> audit,
    validate.on(Route.EMPTY) >> fallback,
    # legacy spelling also works: (validate - "empty") >> fallback
)
```

`state_cls=` is inferred from step annotations when every step agrees;
pass it explicitly if it doesn't. A bare sequence
(`Flow([fetch, validate, process])` or `Flow(fetch, validate, process)`)
chains sequentially. The start node is the unique node that is only a
source; cycles are caught by an execution guard rather than looping forever.

### Concurrent steps (`split`)

```python
Flow(plan >> split(fetch_news, fetch_filings, fetch_reports) >> merge)
```

Branches run via `asyncio.gather`, checkpoint independently, and — when you
fork/resume at a failed branch — completed siblings are preserved and not
re-run. Branches share one state object, so write to distinct fields.

### Fan-out over a list (`map`)

For runtime-sized lists, `map()` runs a plain callable per item with each
item checkpointed individually. Resume re-calls only unfinished items:

```python
Flow(plan >> map(fetch_page, over=State.queries, into=State.pages, concurrency=5) >> merge)
```

`fetch_page(item)` (or `fetch_page(item, index)`) may be sync or async;
results must be msgpack-serialisable plain values and are collected in
order into the `into` field.

### Agent steps (`@agent`)

Keep the LLM loop inside one checkpointed node while the graph around it
stays deterministic. The decorated function's docstring is the prompt
(`{field}` / `{s.field}` are filled from state); its body must be trivial
(`...`) — TideLock raises if you write one, since it would never run.

```python
@agent(model=my_model, tools=[search], into="brief", max_steps=8)
def research(s: State):
    """Research {s.topic} and write a brief citing primary sources."""
    ...
```

`my_model` is any callable `(messages, tool_schemas) -> str | dict`
(sync or async) returning either text or
`{"content": ..., "tool_calls": [{"name": ..., "args": {...}}], "usage": {"cost_usd": 0.01}}`.
Adapt any provider SDK to that shape in ~10 lines. Tools are plain
callables (schemas generated from name/docstring/signature), usage cost is
recorded against the run budget, and exceeding `max_steps` fails the step.
See `examples/agent_research.py` for a runnable offline fake model.

### Plugins & memory

Cross-cutting behaviour — memory backends, model providers, observability,
tool packs, approval policies, alternative stores — lives in **plugins**,
registered explicitly on the flow:

```python
flow = Flow(plan >> research >> polish).use(SqliteMemory("memory.db", name="notes"))


@agent(model=..., into=State.claims, memory="notes", requires=[State.topic])
def research(s: State):
    """Research {s.topic}…"""  # recalled memory injected; answer remembered
    ...
```

Plugins receive lifecycle hooks and events (`StepCompleted`, `ToolCalled`,
usage…), memory recall/remember is journalled per run so resume/fork stay
faithful, and typed tools (`@tool` with Pydantic input models) carry
capabilities and per-tool approval. Full author guide:
[`docs/plugins.md`](docs/plugins.md); runnable demo: `examples/plugin_memory.py`.

### State

State is a Pydantic model. `PipelineState` adds bare-collection defaults
(`list`/`dict`/`set` annotations get `default_factory`) and `FieldRef`s
(`State.queries`) so `map()` etc. need no magic strings.

State classes are inferred from step annotations (disable by passing
`state_cls=`), and initial state can be given at run time:
`flow.run(topic="renewables")` or `flow.run(State(topic="renewables"))`.

### Checkpointing

After every step the full state is written atomically (tempfile + rename)
under `.pipeline_runs/<pid>/<node>/`:

```text
.pipeline_runs/
  run_20261215_010020610775/
    metadata.json            # node order, status, cost, code fingerprint
    fetch/
      _action.msgpack        # routing label
      _meta.msgpack          # timing/status/error/cached
      records.msgpack        # per-field checkpoints
    fetch_page/
      _items/                # map() per-item checkpoints
  _cache/<step>/<hash>.msgpack
```

- Plain Python values → msgpack. `pd.DataFrame` fields → a per-field
  SQLite file (`<field>.sqlite`, tables `data` + dtype sidecar tables),
  written atomically via tempfile + rename — inspectable with the
  `sqlite3` CLI, and dtypes survive the round trip. Frames SQLite refuses
  (duplicate column names, 0-column frames with rows) fall back to the
  legacy CSV encoding. Pre-SQLite CSV checkpoints still load. `None`
  fields are skipped.
- On `resume`, completed nodes are skipped and checkpoints restored through
  Pydantic validation, so schema drift fails loudly at the node that
  changed instead of mysteriously downstream.
- Each run's `metadata.json` carries a **fingerprint** (graph + state schema
  + step sources). Resuming after editing code prints a warning when it no
  longer matches — it warns rather than blocks, because sometimes you know
  exactly what changed. *Check the warning.*
- Resume branches: the source run is **never modified**; a new run is
  created containing every checkpoint that is not downstream of the resume
  node (completed `split()` siblings included).

### Programmatic API (`Run`)

`flow.run(...)` returns a `Run` handle instead of exiting the process:

```python
result = flow.run(topic="renewables", budget="$5")
result.status  # "completed" | "failed"
result.failed_node  # node to resume from, when failed
result.cost_usd  # spend recorded via record_cost/@agent
result.state  # final shared state

trial = result.fork(at="summarise", edits={"topic": "terse version"})
trial.run()  # branches, patches predecessor state, executes
print(result.diff(trial))

# Hermetic tests: throwaway runs directory, no files left behind
run = flow.test(topic="example")
assert run.state.total > 0
```

`get_run("last-failed", flow).resume()`, `list_runs()`, and `show_run()`/
`diff_runs()` cover the same operations from Python.

---

## CLI

Run references accept a PID, `last`, `last-failed`, and fork syntax
`last@node` — e.g. `tidelock resume last-failed`,
`tidelock show last@fetch_filings`.

| Command | What it does |
|---|---|
| `run [--budget 5] [--replay]` | Execute from the start node |
| `resume <ref> [-f node] [--edit] [--budget N] [--replay]` | Branch a run and resume; `--edit` opens the predecessor checkpoint as JSON in `$EDITOR` (msgpack fields only) before resuming |
| `runs` | List stored runs with status, progress, recorded cost |
| `show <ref> [node]` | Run summary, or one node's checkpointed fields + metadata |
| `diff <refA> <refB>` | Per-node, per-field differences between two runs |
| `fork <ref> [-f node] [--set field=json] [--run]` | Create a branched run, optionally patching predecessor state |
| `inspect <ref> [node]` | Textual TUI: browse node state (JSON / DataFrame tables), regex search with `/` |

On a TTY, a failing `run`/`resume` renders a failure card (what failed,
what is safely checkpointed, the exact resume command) and offers
**retry this node / edit checkpoint state & branch-resume / quit**.
Headless runs skip the prompt and exit 1 with the card printed.

Budgets count *recorded* cost only (`record_cost(...)` inside steps,
`usage.cost_usd` from `@agent` models). When recorded spend reaches the
budget, the run fails *before* the next step with `BudgetExceeded` and a
checkpoint you can resume with a larger `--budget`.

---

## Examples

| File | What it shows |
|------|--------------|
| `examples/quickstart.py` | The minimal new API: inference, chaining, `cli()` |
| `examples/conditional_routing.py` | `StrEnum` routing with `.on(...)`, chains after conditionals |
| `examples/failure_and_resume.py` | Crash → `show` → `resume last-failed` (or `--edit`); `cache=True` replay |
| `examples/agent_research.py` | Flagship: `map()` per-item resume, `@agent` loop, contracts, `approve()`, budgets (offline fake model) |
| `examples/plugin_memory.py` | `SqliteMemory` plugin: agent recall/remember across runs, run journalling |
| `examples/a2ui_chat/` | A2UI plugin demo: agent emits generative UI to a React chat app (shadcn, green theme); button actions resume the run via fork+edit. See its README |
| `examples/split_pipeline.py` | Concurrent `split()` branches, retries, partial-failure resume |
| `examples/sales_pipeline.py` | DataFrame pipeline, contracts, TUI inspection |
| `examples/financial_accuracy.py` | Deterministic statement verification: footing, balance identity, roll-forwards, chevron (`›`/`»`) annotations on breaks; CSV or PDF input (text layer / OCR fallback) |

```bash
uv run python examples/quickstart.py run
uv run python examples/agent_research.py run
uv run python examples/agent_research.py resume last-failed
uv run python examples/agent_research.py show last researcher
```

Finishing a script with `cli()` is all the CLI wiring there is; your
pipeline module just needs a module-level `flow = Flow(...)` (or an
`@pipeline()` constructor). The installed `tidelock` console script runs
the built-in demo in `tidelock/main.py`.

---

## Comparison

| | TideLock | Prefect | Metaflow | Airflow | LangGraph |
|---|---|---|---|---|---|
| Setup | `pip install` | Server + DB | AWS stack | DB + scheduler + web UI | Checkpointer DB for durable runs |
| Checkpointing | Per-step, file-based, atomic | Task retries only | Per-step, S3 | None | Per-superstep, DB |
| Resume / fork | `resume last-failed`, `fork last@node --set ...` | Manual retry | `--origin-run-id` | None | Thread re-invocation + interrupt |
| Replay edited runs | Fork + state edits + diff, local files | — | — | — | Time travel via checkpointer |
| State inspection | `show` CLI + terminal TUI | Web UI | Web UI + CLI | Web UI | LangSmith (hosted) |
| Concurrent branches | `split()` + `map()` per-item checkpoints | Task runners | `@parallel` | Pools | Graph fan-out |
| Scheduling / distribution | No | Yes | Yes | Yes | Via hosting |

TideLock is not a replacement for Prefect/Airflow/LangGraph in production —
it's for the stage *before* that, and for the local/audit-friendly corner
the hosted platforms don't serve well: iterating on a pipeline (or agent)
city shouldn't cost you the last hour, and where you want
your run history as diffable files you own.

---

## Limitations (honest list)

- **DataFrame storage is per-field SQLite, not one database per run.**
  That keeps the file-per-field layout (easy branching/copying/inspection)
  while gaining typed, atomic storage via the stdlib — no new dependency.
  Caveats: a column literally named `index` can collide with the stored
  index column, exotic frames fall back to legacy CSV (dtype loss
  applies there), and `.sqlite` checkpoints are binary — use
  `tidelock show`/`inspect` rather than eyeballing them.
- **msgpack types only** for non-DataFrame fields. Arbitrary objects fail
  at checkpoint time; wrap them in plain values.
- **`--edit` cannot edit DataFrame fields** (they're stored frames, not
  JSON values). Branch from an earlier node instead.
- **Caches are machine-local and input-hash based.** Two steps with the
  same name in different scripts share a cache namespace; the hash covers
  the full state dump, so irrelevant field changes bust the cache.
- **Budgets count recorded cost only.** Unrecorded API spend is invisible.
- **`split()` branches share one mutable state object** (asyncio tasks).
  Write distinct fields per branch; checkpoints can therefore capture a
  sibling's in-progress field — keep branches field-disjoint.
- **Fingerprint mismatches warn, they don't block.** Resuming edited code
  against old checkpoints is your call; `show`/`diff` are the inspection tools.
- **One local filesystem, one user.** No locking against two processes
  resuming the same run concurrently; PIDs are microsecond timestamps but
  runs are not a concurrent-workflow store.
- Version `0.1.x`: APIs `agent`, `map`, `cache`, `Run.fork` are new and may
  still change. The classic spellings (`@step("name")`, `state_cls=`,
  `(node - "label")`, `@pipeline()`) are kept working.

---

## Requirements & development

Python 3.12+. Dependencies: `pydantic`, `msgpack`, `pandas`, `typer`,
`textual`, `questionary` (see `pyproject.toml`).

```bash
uv run python -m unittest discover -s tests   # test suite (stdlib unittest)
uv run ruff check . && uv run ruff format --check .
```

Package layout (each submodule has one job; `tidelock.engine` is a
compatibility shim re-exporting the old single-module API):

| Module | Responsibility |
|---|---|
| `tidelock.state` | `PipelineState`, `FieldRef`, state inference |
| `tidelock.graph` | `Node` (immutable), edges, `split()`/`map()`, `RetryPolicy` |
| `tidelock.store` | `RunStore`: all checkpoint files under the runs directory |
| `tidelock.runtime` | `ExecutionContext`, cost/budget plumbing |
| `tidelock.steps` | `@step`, contracts, `@agent`, `approve()` |
| `tidelock.execution` | `Flow`, `Run`, graph execution |
| `tidelock.display` / `tidelock.editing` | `show`/`diff` rendering; `$EDITOR` checkpoint editing |
| `tidelock.cli` | Typer commands (`cli()`, `start_flow`) |
| `tidelock.tui` | Textual checkpoint inspector |

The runs directory defaults to `./.pipeline_runs`; override per-flow with
`Flow(..., runs_dir="path")` or globally with the `TIDLOCK_RUNS_DIR`
environment variable. Nodes are immutable specs owned by no flow — graph
adjacency lives on the `Flow` — so one step can be shared across flows
and runs safely.

See `CHANGELOG.md` for what changed in each release.
