# TideLock × A2UI chat demo

A TideLock agent that answers with **generative UI** instead of text:
it emits A2UI v1.0 wire messages (validated server-side against the
basic catalog), the React app renders them natively, and buttons in the
rendered surface send actions back — resuming the run via TideLock
fork + checkpoint edits.

## Run it

```bash
# terminal 1 — API server (port 8000)
uv run --extra a2ui python examples/a2ui_chat/server.py

# terminal 2 — web app (port 5173, proxies /api)
cd examples/a2ui_chat/web && npm install && npm run dev
```

Open http://localhost:5173, ask for a plan, then click the
**Confirm this plan** button the agent drew. The surface updates in
place to “Booked”.

Production build instead of Vite dev: `npm run build` in `web/`, then
the Python server serves `web/dist` at http://localhost:8000.

## Stream mode

`POST /api/chat/stream` is the SSE twin of `/api/chat`: the browser
consumes it with a `ReadableStream` and renders three event kinds live —
`progress` (TideLock lifecycle/tool events via a tap plugin), `text`
(model token deltas forwarded from `opencode run --format json` when
`TIDLOCK_DEMO_MODEL=opencode`), and `result` (the final validated A2UI
messages + answer text). `StepOutputPartial` progress events carry
*incremental* A2UI wire messages (the format’s streaming parser over
the SDK’s `open_stream()`), and the client applies them to the live
surface as they arrive — the card builds up component by component
while the model is still generating, then the authoritative `result`
lands. The scripted fake model also honours the stream endpoint
(its wire text is emitted in chunks), so the transport is testable
offline.

## How it fits together

- `pipeline.py` — TideLock flow (`ingest >> research >> polish`) with a
  scripted fake model (offline, no API key): calls a typed `search`
  tool, then emits A2UI JSON for a plan card. On a `USER ACTION:`
  prompt it emits update-only messages flipping the card to “Booked”.
- `server.py` — stdlib HTTP server: `POST /api/chat` runs the flow;
  `POST /api/action` forks the last run at the agent node with the
  action written into checkpoint state and resumes it.
- `web/` — React + Vite + Tailwind v4 + shadcn (green theme):
  `@a2ui/react` `A2uiSurface` rendering, `MessageProcessor` from
  `@a2ui/web_core`, action callback forwarding to `/api/action`.
  The client deletes+recreates surfaces when the agent re-creates an
  existing surface id.
- `tidelock/a2ui.py` — the reusable plugin (`A2uiPlugin`, `A2uiBuilder`)
  any TideLock app can use with its own renderer/transport.
