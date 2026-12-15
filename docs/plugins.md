# TideLock plugins

Plugins extend TideLock without forking it: memory backends, model
providers, observability, tool packs, approval policies, and alternative
stores are all plugins registered on a `Flow`. This guide is the contract
for plugin authors.

## Registering plugins

Registration is explicit — nothing is auto-loaded behind your back:

```python
from tidelock import Flow, SqliteMemory

flow = Flow(plan >> research >> polish).use(SqliteMemory("memory.db", name="notes"))
# or: Flow(..., plugins=[SqliteMemory(...)])
```

`Flow.use(plugin)` validates at registration: `plugin.name` must be unique
on the flow, and `plugin.api_version` must equal `1` (the version this
release implements). Plugins are duck-typed — subclass
`tidelock.plugins.Plugin` for lifecycle defaults, or just provide the
attributes/methods you need.

Installed packages can *advertise* factories through the
`tidelock.plugins` entry-point group. `discover_plugins()` lists/loads
them; you still opt in with `.use(...)`:

```python
from tidelock import discover_plugins

for plugin in discover_plugins():
    flow.use(plugin)
```

> **Security:** a plugin is code execution, exactly like importing a
> library. Only register/discover plugins you trust. TideLock offers
> least-privilege tool declarations and approval gates — it does not
> sandbox plugin code.

## Lifecycle and events

Plugins receive an `ExecutionContext` (`ctx`) exposing the run id, the
store, cost/budget state, the plugin registry (`ctx.plugin(name)`,
`ctx.memory(name)`), and `ctx.emit(event)`.

| Hook | When | Can it change behaviour? |
|---|---|---|
| `on_run_start(ctx, state)` | After initial state is built | Mutate `state` (seed fields) |
| `before_step(ctx, node, state)` | Before each step body | Mutate `state` (inject context) |
| `after_step(ctx, node, state, event)` | After a successful step's checkpoint | Observe / commit side effects |
| `on_step_failed(ctx, node, state, event)` | A step raised (state already saved) | Observe |
| `on_failure(ctx, failure)` | Interactive failure prompt | Return `"retry"` / `"edit"` / `"quit"` to decide for the user |
| `on_run_end(ctx, run)` | Run finished (any status) | Observe / flush |
| `on_event(ctx, event)` | Every `Event` (see `tidelock.events`) | Observe |

Events are frozen dataclasses: `RunStarted`, `StepStarted`, `StepSkipped`,
`StepCompleted` (duration, `cached`, `cost_delta_usd`), `StepFailed`,
`ToolCalled`, `ToolResult`, `RunCompleted`. The legacy
`on_node_start`/`on_node_skip` Flow callbacks still fire alongside them.
`tidelock.testing.RecordingPlugin` records all of the above — the fastest
way to see exactly what a flow emits.

Plugin hook exceptions propagate (they fail the step/run): plugins are
the user’s code and silent swallowing hides bugs. Observability plugins
that must never break a run should catch their own exceptions.

## Memory plugins

A memory backend implements the `Memory` protocol
(`tidelock.memory.Memory`):

```python
async def recall(self, ctx, query: str, *, limit: int = 5) -> list[MemoryRecord]: ...
async def remember(self, ctx, records: list[MemoryRecord]) -> None: ...
```

`MemoryRecord` carries `text`, free-form `metadata` (source, run id,
node, tags…), `created_at`, and an `id`.

Shipped backends: `InMemoryMemory` (ephemeral, tests) and
`SqliteMemory` (stdlib SQLite, keyword ranking, zero dependencies).
Semantic/vector memory is deliberately an external plugin: implement
`Memory` over your store of choice and pass your own embedder.

### Scopes and journalling (read this before writing a backend)

Two scopes exist, kept distinct on purpose:

- **Run memory** — what one run saw. Recall/remember inside `@agent`
  steps go through the *run journal* (`RunStore.plugin_journal_*`, stored
  under `<run>/_plugins/<namespace>/`):
  - `recall` results are journalled keyed by node + query, so resume and
    fork replay the original context instead of re-querying a live,
    possibly mutated backend.
  - `remember` first journals an *intent*, then commits to the backend,
    then journals a *committed* flag — a crash/resume can never
    double-write the same record within a run.
  - Forks copy the journal; global backends are **not** forked.
- **Global memory** — the backend itself, shared across runs. Register the
  same backend instance on every flow that should share learning.

Backend authors: implement only `recall`/`remember`; journalling is
provided by `tidelock.memory.recall_journaled` / `remember_journaled`
(used automatically by `@agent(memory=...)`). If you call a backend
directly from a step via `ctx.memory("notes")`, journalling is your
responsibility.

### Using memory from `@agent`

```python
@agent(model=..., into=State.claims, memory="notes", requires=[State.topic])
def research(s: State):
    """Research {s.topic}…"""
    ...
```

`memory=` names a plugin registered on the Flow (or pass a backend
object directly). Before the loop, recalled records are injected as a
system message; after a non-empty final answer, the exchange is
remembered (journalled + committed once). See `examples/plugin_memory.py`
— run it twice and watch the second run recall the first.

## Typed tools and approval

Plain functions still work as agent tools. For production, prefer typed
tools (`tidelock.tools`):

```python
from pydantic import BaseModel
from tidelock import tool


class SearchInput(BaseModel):
    q: str


@tool(input_model=SearchInput, capabilities=["net"], needs_approval=True)
async def search(ctx, parsed: SearchInput) -> str:
    ctx.record_cost(0.01)
    return await brave.search(parsed.q)
```

The input model is simultaneously the JSON schema shown to the model,
the runtime validator for model-supplied arguments (untrusted input),
and the handler’s static type. Handlers may be `handler(input)` or
`handler(ctx, input)`, sync or async; return values can be validated
with `output_model`. Validation/tool errors are returned to the model as
tool results it can react to — they do not kill the step. Unknown tool
names still raise (that’s a programming error, not model behaviour).

Bundle tools with `ToolPack(name, tools)`; register the pack on the Flow
and pass it to the agent: `@agent(..., tools=[pack])`.

Approval composes independently of tools. A tool declares
`needs_approval` (bool or predicate `(ctx, input) -> bool`); a
`ToolApprovalPolicy(name, decide)` plugin can allow/deny/abstain per
call via `approve_tool(ctx, tool, input) -> bool | None`. With no policy
verdict, approval falls back to an interactive prompt (`approve()` —
defaults to yes headless, so CI stays runnable). Denied calls return a
descriptive tool result to the model instead of executing.

## Stop conditions

`@agent(stop_when=[...])` accepts an int (step cap), a predicate
`(messages, rounds, successful_tools) -> bool`, or a list thereof
(OR-ed, checked after each round’s tool calls):

```python
from tidelock import has_successful_tool_call, step_count_is

@agent(..., stop_when=[has_successful_tool_call("search"), step_count_is(5)])
```

`max_steps` remains the hard fallback cap.

## Model providers

A model satisfies `AgentModel` (`tidelock.plugins.AgentModel`)
structurally: any callable `(messages, tool_schemas) -> str | dict`
(sync or async) returning text or
`{"content", "tool_calls", "usage": {"cost_usd": …}}`. Provider adapters
(OpenAI, Anthropic, local …) belong in separate packages/extras, not
core — core stays dependency-light. `tidelock.testing.FakeModel` is the
reference fake for tests.

## Stores

Execution depends on the `Store` protocol (`tidelock.store.Store`), not
on `RunStore` concretely. Implement it for alternative layouts
(single-file SQLite, object storage); `Flow(..., runs_dir=...)` and
`TIDLOCK_RUNS_DIR` select the default filesystem store’s location.

## Testing plugins

`tidelock.testing` ships `FakeModel` (scripted responses, records calls),
`RecordingPlugin` (every hook/event), and re-exports the in-memory
memory backend. Pair with `Flow.test(...)` or a `RunStore` on a temp
directory for hermetic suites. Plugin tests should cover: registration
validation, hook ordering, journal replay across resume, and fork
semantics for any state your plugin persists.

## Capability registry

Plugins contribute *capabilities* — implementations of named kinds —
via `install(registry)`, called by `Flow.use(...)`:

```python
class MyMemory:
    name = "notes"

    def install(self, registry):
        registry.register(Memory, self.name, self)  # kind = the Protocol class
```

Kinds in use: `Memory`, `OutputFormat`, `Tool`, `Plugin`. Core resolves
by `(kind, name)` through `ctx.resolve(kind, name)` / `ctx.memory(name)`
and never learns vendor names. Duplicate registrations fail fast unless
a plugin passes `override=True` deliberately. `registry.snapshot()`
returns `{kind: [names]}` and is suitable for run metadata, so a
checkpoint records which implementations produced it.

## Output formats (`@agent`)

`@agent` has one generic extension slot, `output_format=`, for turning
raw model text into the stored `into` value. It is the `OutputFormat`
protocol (`prompt_snippet(ctx)` appended to the system prompt;
`parse(text, ctx)` transforming the final text; both may be async).
JSON-mode, Pydantic structured output, and A2UI are all just formats:

```python
@agent(model=..., into=State.answer, output_format=MyJsonFormat())
```

### Streaming partials

A format may also implement `open_stream(ctx)` returning a
`StreamParser` (`feed(chunk) -> partials`, `finish() -> partials`,
both sync). While a model call is in flight the runner sets
`ctx.chunk_sink`; models that accept a `ctx` argument call it with
each text delta, the runner feeds the parser, and every yielded
partial is emitted as a `StepOutputPartial` plugin event as it
arrives. The final `parse()` of the complete text stays
authoritative — partials are for live rendering (e.g. transports
forwarding them over SSE). Tool-call rounds discard the session;
only the final response finishes it. `tidelock.testing.FakeModel`
with `chunks=[...]` streams scripted responses for testing formats.

Streaming works for plain text with no format at all: without a
format session the partials are the raw text deltas, and a model
that never chunks still produces one `StepOutputPartial` carrying
the final text — so any `@agent` gives transports live feedback
by default.

**A2UI specifically** ships in `tidelock.a2ui` (extra: `tidelock[a2ui]`):
`A2uiOutputFormat(plugin)` adapts `A2uiPlugin`, and the plugin-owned
`@a2ui_agent(model=..., into=State.ui_messages, plugin=my_plugin)`
decorator is the canonical spelling. The legacy `@agent(a2ui=True)`
argument is deprecated (warns, then behaves identically via a registry
lookup) and will be removed in a future release — the framework core
deliberately does not know the name “a2ui”.

## Provider adapters (`tidelock.providers`)

Native `AgentModel` adapters with real token streaming into
`ctx.chunk_sink`, stdlib-only (urllib SSE), no network in tests
(injectable `transport` replays recorded fixtures):

```python
from tidelock.providers import AnthropicModel, OpenAICompatibleModel

model = OpenAICompatibleModel(
    "gpt-5", base_url="https://api.openai.com/v1"
)  # key from OPENAI_API_KEY
model = AnthropicModel("claude-sonnet-4-5")  # key from ANTHROPIC_API_KEY
```

Any OpenAI-compatible endpoint works via `base_url` (OpenRouter,
Ollama, vLLM…). Retries with backoff on 429/5xx before any tokens
stream; tool calls and usage are assembled into the runner's
dict contract.

## Structured output (`tidelock.formats`)

```python
from pydantic import BaseModel


class Answer(BaseModel):
    name: str
    count: int


@agent(
    model=..., into=State.answer, structured=Answer
)  # or output_format=PydanticOutputFormat(Answer)
def answerer(s): ...
```

The schema goes into the prompt; the stored value is the validated
model instance. Parse failures enter the runner's repair loop when
the format declares `max_parse_retries` (default 2): the model is
re-prompted with the validation error and asked for corrected
output only. `JsonOutputFormat` does the same for raw JSON values.

## MCP tools (`tidelock.mcp`)

`McpToolPack(["python", "my_server.py"])` spawns an MCP server over
stdio, handshakes, and wraps each advertised tool as a typed
`Tool` (input model derived from its JSON schema). Explicit
lifecycle — start before decorating:

```python
with McpToolPack(["python", "my_server.py"]) as pack:

    @agent(model=..., tools=[pack], into=...)
    def worker(s): ...
```

## Evals and observability

`tidelock.testing.run_evals(flow, [EvalCase(...)])` runs a Flow per
case and checks state-field expectations (values or predicates),
returning an `EvalReport` with readable diffs and `assert_all()`
for unittest/pytest. `tidelock.observability.LoggingPlugin` emits
one-line JSON logs per event; `OtelPlugin` (extra: `tidelock[otel]`)
maps hooks/events to run→step→tool OpenTelemetry spans.

## Versioning

- `api_version = 1` is the current plugin API. `Flow.use` rejects other
  versions at registration — loudly, at import/construction time rather
  than mid-run.
- Breaking hook/context changes bump `api_version` and get a
  `MIGRATION.md` entry with the rename/replacement, following the
  project changelog conventions.
- Discoverable plugins should declare their TideLock compatibility range
  in their own package metadata; entry-point factories must be
  zero-argument and return plugin instance(s).
