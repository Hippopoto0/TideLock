# Parity plan: Pydantic-AI-class features, TideLock-simple shape

> **Status: implemented** — providers (`tidelock/providers.py`),
> structured output (`tidelock/formats.py` + runner repair loop),
> MCP (`tidelock/mcp.py`), evals (`tidelock.testing.run_evals`),
> observability (`tidelock/observability.py`). The sketches below
> record the design as built.

Goal: feature-for-feature user-visible parity with frameworks like
Pydantic AI, achieved with TideLock's existing seams and no new
abstractions. Rules for every item:

- One small new module per feature; reuse `AgentModel`, `OutputFormat`,
  `Tool`/`ToolPack`, `Plugin` events/hooks, `tidelock.testing`.
- Stdlib first. Optional dependencies lazy-imported with a helpful
  error (the `A2uiPlugin` pattern); core gains no required deps.
- Explicit construction. No registries/scanning/magic beyond what
  already exists; config is constructor arguments, context is `ctx`.
- Sync-first (the runner already tolerates async where it matters).

Suggested order: 2 → 4 → 5 → 1 → 3 (value/risk). Estimates are
focused-time including tests.

## 1. Native provider adapters (`tidelock/providers.py`, stdlib only)

An `AgentModel` is already just `model(messages, schemas) -> str | dict`
with an optional `ctx` for streaming — adapters are plain classes:

```python
class OpenAICompatibleModel:
    def __init__(
        self,
        model: str,
        *,
        base_url="https://api.openai.com/v1",
        api_key_env="OPENAI_API_KEY",
        transport=None,
        max_retries=2,
        temperature=None,
    ): ...
    def __call__(self, messages, tool_schemas=(), ctx=None): ...
```

- Default transport: `urllib` POST `{base_url}/chat/completions` with
  `stream=True`; SSE `data:` lines parsed incrementally. `transport`
  is an injectable `Callable[[dict], Iterator[str]]` (request → SSE
  lines) so tests use recorded fixtures, never the network.
- Streaming: `delta.content` → `ctx.chunk_sink(delta)`; `delta.tool_calls`
  accumulated by index (name + partial JSON string); at end return
  `{"content", "tool_calls": [{"name", "args": json.loads(...)}], "usage"}`
  — exactly the runner's existing dict contract, so usage/cost
  recording works unchanged.
- Retries: 429/5xx/urllib errors retried `max_retries` times with
  `0.5 * 2**n` sleep, then `TideLockError`. API key read from
  `os.environ[api_key_env]` at call time; missing → error naming the
  variable; headers never logged.
- `AnthropicModel`: same shape — translate system prompt out of
  messages, tools to `input_schema`, stream `content_block_delta`
  text into `chunk_sink`, accumulate `tool_use` blocks from
  `input_json_delta`, usage from `message_delta`.
- One shared `_post_sse(url, headers, payload)` helper; each adapter
  is ~100 lines of translation. Works for OpenAI, OpenRouter, Ollama,
  vLLM, LM Studio via `base_url` — no per-vendor classes.

Parity: native token streaming, tool calling, usage accounting.
Non-goals v1: async transport, embeddings/files APIs, reasoning-
content passthrough. Effort: 2–3 days for both adapters + fixtures.

## 2. Structured output (`tidelock/formats.py` + ~10-line runner change)

```python
class PydanticOutputFormat:
    name = "pydantic"
    def __init__(self, model: type[BaseModel], *, retries: int = 2): ...
    def prompt_snippet(self, ctx) -> str:
        return "Respond with ONLY a JSON object conforming to:\n" + json.dumps(model.model_json_schema())
    def parse(self, text, ctx) -> BaseModel:
        # strip fences; model_validate_json; else raise StructuredOutputError(str(errors))
```

- Repair loop lives in the runner, generically: when a format exposes
  `max_parse_retries`, a failed final `parse` appends the assistant's
  bad output + a user repair message ("Invalid output: ... respond
  with ONLY corrected JSON") and continues the existing tool loop
  instead of raising `AgentError`. This also fixes the same behaviour
  for any future format (JSON mode, A2UI-with-repair).
- Sugar mirroring `a2ui_agent`: `@agent(..., structured=Answer)`
  translates to `output_format=PydanticOutputFormat(Answer)`.
  The stored value is the model instance (state field typed as such).
- Tests: `FakeModel(["not json", valid_json])` → state holds an
  `Answer`, model called twice, second prompt contains the validation
  error.

Parity: typed validated output + self-repair retries. Non-goal v1:
provider-native `response_format` json-schema mode (a one-line
passthrough kwarg on `OpenAICompatibleModel` when wanted). Effort: ~0.5 day.

## 3. MCP tools (`tidelock/mcp.py`, stdlib subprocess)

```python
class McpToolPack(ToolPack):
    def __init__(self, command: list[str], *, env=None, name="mcp"): ...
    def start(self): ...  # spawn, initialize handshake, tools/list → build Tools
    def close(self): ...

    __enter__ / __exit__  # context manager owns the subprocess
```

- Stdio transport is line-delimited JSON-RPC: lockstep
  request/response with an id counter, skipping notifications.
  No threads, no async client — sequential agent tool calls are
  already sequential.
- Each MCP tool becomes a `Tool`: description from the server,
  input model built with `pydantic.create_model` from the JSON
  schema (string→`str`, integer→`int`, number→`float`, boolean→`bool`,
  array→`list[Any]`, object/other→`dict[str, Any]`/`Any`; `required`
  → required fields). Handler: `tools/call`, joins text content;
  `isError` raises → the runner's existing tool-error feedback
  returns it to the model.
- Lifecycle is explicit: `with McpToolPack(["python", "srv.py"]) as pack:`
  then `@agent(tools=[pack])` (start before decorating, since tools
  are discovered at `start()`).
- Tests: a stdlib fake MCP server script under `tests/fixtures/`.

Parity: discover + call MCP tools with validated inputs. Non-goals
v1: sampling, resources/prompts, HTTP transport (same Tool-building
core can add it later). Effort: 1–2 days.

## 4. Evals harness (`tidelock/testing.py` additions, zero deps)

```python
@dataclass
class EvalCase:
    name: str
    inputs: dict  # kwargs to flow.run(...)
    expect: dict | Callable  # field → value-or-predicate, or whole-state predicate


def run_evals(flow, cases: list[EvalCase], *, runs_dir=None) -> EvalReport: ...


# EvalReport: .results, .passed/.failed/.total, .summary(), .assert_all()
```

- Mechanics: per case `flow.run(**inputs)`; `runs_dir` (if given)
  temporarily swaps `flow.store` and restores it, keeping eval runs
  hermetic. Dict expectations compare per-field (callables are
  predicates); failures render as `field 'x': expected ..., got ...`.
- `assert_all()` raises `AssertionError` with the failure list, so it
  drops straight into unittest/pytest. `EvalCase.from_dict({...})`
  later if a file format is wanted — not v1.

Parity: scripted eval cases with readable diffs (your `diff_runs`
idea, at state-field granularity). Non-goals: LLM-as-judge scorers,
dataset files, variance/statistics. Effort: ~0.5 day.

## 5. Observability plugins (`tidelock/observability.py`)

- `LoggingPlugin(level=INFO, *, partials=False)`: `on_event` → stdlib
  `logging` one-line JSON per event on the `tidelock` logger;
  `StepOutputPartial` at DEBUG and suppressed unless `partials=True`.
- `OtelPlugin`: lazy-imports `opentelemetry-api` (new `otel` extra:
  `opentelemetry-api` only — user supplies SDK/exporter, the correct
  layering). Span tree from existing hooks: `before_step`/`after_step`
  (+ failed hook) for step spans under a run root span, ToolCalled/
  ToolResult events for tool spans; attributes `tidelock.pid`,
  `node`, `tool`, `ok`, `duration_s` from `StepCompleted`. Missing
  SDK → `ImportError` with install hint (A2UI pattern).
- Tests: `LoggingPlugin` against a `StringIO` handler; `OtelPlugin`
  with an injected fake tracer (constructor param) — no SDK needed.

Parity: structured logs + OTel traces from the events we already
emit. Non-goals: metrics, dashboards. Effort: ~0.5 day.

## Parity definition

User-visible capability parity, not API-identical surface. Where v1
is intentionally narrower (sync providers, no MCP sampling, no
LLM-judge evals) it's listed as a non-goal rather than hidden —
each can grow inside its module without core changes.
