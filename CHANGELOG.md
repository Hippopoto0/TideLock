# Changelog

All notable changes to TideLock are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

### Added

- **PDF/OCR input for the financial-accuracy demo**: `examples/financial_accuracy.py`
  now accepts a filing PDF — text-layer extraction via PyMuPDF with
  per-page OCR fallback (tesseract CLI or RapidOCR) on scanned pages,
  word-box column reconstruction, canonical label resolution, and
  Companies House-style identity rules that skip lines a filing lacks.
  Verified against a real scanned Companies House filing (Bromcom
  Computers PLC): gross-profit footing and net-assets identity both
  chevron-verified from OCR alone.
- **Parity features** (see `docs/parity-plan.md`): native provider
  adapters (`OpenAICompatibleModel`, `AnthropicModel` — stdlib urllib
  SSE with real token streaming into `ctx.chunk_sink`, tool-call
  assembly, backoff retries, injectable transport for tests);
  structured output (`PydanticOutputFormat` / `@agent(structured=...)`
  / `JsonOutputFormat`) with a generic runner repair loop driven by
  `max_parse_retries`; MCP tools (`McpToolPack` over stdio, typed
  `Tool`s generated from advertised schemas); evals harness
  (`run_evals`/`EvalCase`/`EvalReport` in `tidelock.testing`);
  observability plugins (`LoggingPlugin`, `OtelPlugin` via the new
  `tidelock[otel]` extra). Checkpoint storage now packs BaseModel
  state values (structured outputs) natively.
- **Text streaming by default**: `@agent` steps without a streaming
  format emit raw text-delta `StepOutputPartial`s (and one final-text
  partial for non-chunking models), so plain-text agents stream and
  give live feedback out of the box.
- **Streaming output partials**: formats can implement
  `open_stream(ctx)` returning a `StreamParser`; models accepting
  `ctx` feed deltas via `ctx.chunk_sink` and partials emit as
  `StepOutputPartial` events. `A2uiOutputFormat` streams validated
  wire messages incrementally (SDK `open_stream()`), so A2UI surfaces
  render component-by-component during generation.
- **Stream mode for the A2UI demo**: `POST /api/chat/stream` (SSE)
  forwards TideLock lifecycle/tool events and live model text deltas
  (from `opencode run --format json` in the CLI-backed model) as they
  happen, ending with the validated result event. The React chat shows
  stage labels and a streaming preview while the agent works.
- **Generic `output_format=` for `@agent`** plus a capability registry
  (`tidelock.capabilities.CapabilityRegistry`): plugins `install()`
  themselves as kind+name providers (memory, output formats, tools),
  resolved via `ctx.resolve(kind, name)`. The A2UI plugin ships
  `A2uiOutputFormat` and the `@a2ui_agent` decorator; `@agent(a2ui=...)`
  is deprecated in favour of them (core no longer names A2UI).
  Start-node `requires` are entry contracts and are exempt from
  construction-time wiring validation.
- **A2UI plugin** (`tidelock[a2ui]` extra): `@a2ui_agent(...)` / `@agent(..., output_format=A2uiOutputFormat(...))`
  appends the negotiated catalog prompt snippet and parses model output
  into catalog-validated wire messages stored in the step's `into`
  field; `A2uiBuilder` + component helpers for deterministic messages.
  Processor surface state is carried across `parse()` calls so
  update-only turns validate. Demo: `examples/a2ui_chat/` (React +
  shadcn chat app; button actions resume runs via fork+edit).
- **Plugin system.** Explicit `.use(plugin)` / `plugins=[...]` registration
  with name + `api_version` validation; lifecycle hooks and an event bus
  (`RunStarted`, `StepCompleted`, `ToolCalled`, … in `tidelock.events`)
  replacing ad-hoc callbacks; `ExecutionContext` plugin registry with
  `ctx.plugin()`/`ctx.memory()` accessors. Entry-point discovery via
  `discover_plugins()` (`tidelock.plugins` group) — listing only,
  registration stays explicit.
- **Memory plugins.** `Memory` protocol + `MemoryRecord`; `InMemoryMemory`
  and stdlib-only `SqliteMemory` backends. `@agent(memory=...)` recalls
  context before the loop and remembers the exchange after, through a
  per-run journal (`RunStore.plugin_journal_*`, copied on fork) so
  resume/replay are faithful and backend commits happen exactly once.
- **Typed tools.** `@tool` with Pydantic input/output models (schema +
  runtime validation + handler types), capabilities, per-tool
  `needs_approval`, `ToolContext` injection, `ToolPack` bundles, and
  `ToolApprovalPolicy` plugins. Tool/validation errors are fed back to
  the model as tool results. `@agent(stop_when=[...])` adds composable
  stop conditions (`step_count_is`, `has_successful_tool_call`).
- **Store protocol** (`tidelock.store.Store`) for alternative backends,
  `AgentModel` protocol for providers, and `tidelock.testing` utilities
  (`FakeModel`, `RecordingPlugin`).
- `docs/plugins.md` plugin author guide and `examples/plugin_memory.py`.

- **Typed step contracts.** `requires`/`ensures`/`writes` accept
  `FieldRef`s (`State.cleaned`) — typo'd fields now fail at import via
  `AttributeError` instead of mid-run. `@step(writes=[...])` declares a
  step's outputs: presence-checked after the step runs, and used by
  `Flow` to validate at construction time that every `requires` is
  produced upstream (or non-empty by default); undeclared legacy steps
  keep construction permissive. `@agent` gained `requires=` and declares
  its `into` field as `writes` automatically, as does `map()` for its
  `into` field. Examples and README now use FieldRefs canonically.

### Fixed

- Contract emptiness now treats an empty `pd.DataFrame` as empty
  (previously only str/sequence containers counted, so
  `requires=[State.cleaned]` passed on an empty frame).

## [0.2.0] - 2026-12-15

The developer-experience release: pipelines need less ceremony to write,
runs are addressable as `last`/`last-failed`, failures offer recovery
instead of a traceback, and runs can be forked, edited, diffed, and
replayed. The classic APIs (`@step("name")`, `state_cls=`,
`(node - "label")`, `@pipeline()`, legacy `flow.run("run", pid)`) keep
working.

### Added

- **Chainable `>>`** — `a >> b >> c >> d` and chains after conditional
  edges. Bare node sequences (`Flow(a, b)` / `Flow([a, b])`) and
  single-node flows (`Flow(step)`) also work.
- **Inference** — `@step` bare (name from the function), `state_cls`
  inferred from step annotations, initial state via
  `flow.run(topic=...)` / `flow.run(State(...))`. A module-level
  `flow = Flow(...)` is enough for `cli()`; `@pipeline()` still supported.
- **`Run` handle** — `flow.run(...)` returns `Run(pid, status, state,
  error, failed_node, cost_usd)` instead of exiting the process.
  `Run.fork(at, edits={...})`, `Run.diff()`, `Run.show()`, `Run.resume()`,
  plus `get_run()` / `list_runs()` and a hermetic `flow.test()`.
- **Typed routing** — `node.on(Route.HAS_DATA)` accepting `StrEnum`
  labels (the `- "label"` spelling still works).
- **`map()` fan-out** — per-item checkpoints under `<node>/_items/`;
  resume re-calls only unfinished items.
- **`@agent` steps** — docstring-as-prompt agent loop contained in one
  checkpointed node; plain-function tools, `max_steps` cap, model
  `usage.cost_usd` recorded. The decorated body must be trivial.
- **Step caching / replay** — `@step(cache=True)` memoises by input-state
  hash under `.pipeline_runs/_cache/`; `--replay` on `run`/`resume`/`fork`
  forces cache lookup for all steps.
- **Contracts** — `@step(requires=..., ensures=...)` and the `@requires` /
  `@ensures` decorators, failing fast with `ContractError`.
- **Budgets & human gates** — `record_cost()` / `current_cost()`,
  `--budget` (fails with `BudgetExceeded` before the step that would
  exceed recorded spend), and `approve()` prompts inside steps.
- **Run references** — `last`, `last-failed`, and `ref@node` accepted
  everywhere a PID was.
- **New CLI commands** — `runs`, `show [node]`, `diff <A> <B>`,
  `fork <ref> [--set k=json] [--run]`; `resume --edit` opens the
  predecessor checkpoint as JSON in `$EDITOR`.
- **Interactive failure recovery** — on a TTY, a failed step offers
  retry-node / edit-state-and-branch-resume / quit; headless runs print a
  failure card with the exact resume command. Pretty progress lines
  (`▸ node`, `✓ node · 0.12s`, `↩ skip (checkpoint)`).
- **`show_run` / `diff_runs` / `apply_state_edits` / `edit_checkpoint_state`**
  programmatic helpers backing the CLI.
- **Examples** — `quickstart`, `conditional_routing`,
  `failure_and_resume`, `agent_research` (flagship); `sales_pipeline`
  and `split_pipeline` rewritten in the new idiom (their hand-rolled
  CLIs are gone — `cli()` covers them).
- **Test suite** — `tests/` (stdlib `unittest`, no new dependency):
  chaining/inference, routing, failure+resume, per-item map resume,
  cache replay, contracts, agent loop, budgets, fork+diff, split-sibling
  preservation. CI now runs it.

### Changed

- **Package reorganised into focused modules** (`state`, `graph`,
  `store`, `runtime`, `steps`, `execution`, `display`, `editing`, `cli`,
  `tui`), with `tidelock.engine` kept as a compatibility shim re-exporting
  the old single-module API (including legacy free persistence functions
  bound to the default store). The public `tidelock` API is unchanged.
- **`Node` is now an immutable spec** and graph adjacency lives on the
  `Flow`, so one step can be shared across flows/runs without objects
  rewiring each other. Execution state lives in an explicit
  `ExecutionContext` instead of node attributes and holder-dict plumbing.
- **Checkpoint storage is owned by `RunStore`** (`tidelock.store`) instead
  of a module-global runs directory. Configure it per flow with
  `Flow(..., runs_dir=...)` or globally via `TIDLOCK_RUNS_DIR`.
- `KeyboardInterrupt`/`SystemExit` during a run are recorded as a failed
  run and then re-raised, instead of being swallowed into a returned
  `Run`. Internally deduplicated: single checkpoint-field reader,
  step-metadata builder, and contract decorators.
- The generated `examples/logs/brief_split.txt` sample output is no
  longer tracked in git.
- Checkpoint writes are **atomic** (tempfile + `os.replace`) for msgpack,
  CSV, `_meta`, and `metadata.json`.
- Restored checkpoints are **validated** through the state's Pydantic
  model; schema drift raises a node-naming `TideLockError`.
- Branching copies **every checkpoint not downstream of the resume node**
  (previously a BFS prefix, which dropped completed `split()` siblings
  that sorted after the resume node and forced wasteful re-runs).
- Run metadata gains `cost_usd` and a code **fingerprint** (graph + state
  schema + step sources); resuming with mismatched code warns loudly
  instead of silently loading incompatible state.
- PIDs carry a microsecond suffix — same-second runs no longer collide.
- **DataFrame checkpoints are now SQLite** (`<field>.sqlite` per field:
  a `data` table plus dtype/column sidecar tables, written atomically).
  Dtypes (datetimes, nullable ints, bools) round-trip through resume —
  the old CSV encoding silently lost them. Frames SQLite refuses fall
  back to legacy CSV, and pre-SQLite CSV checkpoints still load.
  `save_dataframe_checkpoint` / `load_dataframe_checkpoint` are exported.
  (CSV was the original encoding because it is human-readable and needs
  no dependency; typed, transactional storage won once resume fidelity
  mattered more than eyeballing raw files.)
- `tidelock/main.py` (the console-script entry) is now an explicit demo
  pipeline in the new idiom; the stray `hello.py` was removed.
- Execution is capped at 10,000 node visits to fail fast on cycles.

### Fixed

- `_most_recent_run` / run listing no longer trip over the `_cache`
  directory or non-run directories.
- Agent cost recorded inside the asyncio task now propagates to the
  returned `Run.cost_usd` (ContextVar writes don't escape tasks).
- Fingerprint no longer includes function `repr`s (memory addresses),
  which caused spurious mismatch warnings between processes.

### Documentation

- README rewritten around the new API: quickstart, feature tour
  (contracts, cache, map, agent protocol, budgets), CLI table,
  programmatic `Run` API, honest limitations list, updated comparison.
- This changelog.
