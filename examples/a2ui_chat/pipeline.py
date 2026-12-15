"""TideLock pipeline behind the A2UI chat demo.

Flow: ingest -> research (@a2ui_agent) -> polish.
The agent's `into` field receives *validated A2UI wire messages*
(list[dict]) instead of text; the demo server ships them to the React
renderer. The fake model is scripted (offline, no API key): it calls a
typed search tool once, then emits an A2UI plan card — or, on a
`USER ACTION:` prompt (written by the server after a button tap, via
fork edits), an updated confirmation surface.
"""

from __future__ import annotations

import contextvars
import json
import os
import subprocess

from pydantic import BaseModel

from tidelock import (
    A2uiPlugin,
    Flow,
    PipelineState,
    a2ui_agent,
    button_component,
    card,
    column,
    path_text_component,
    step,
    tool,
)

# Set by the demo server per-request: receives streamed text deltas.
stream_sink: contextvars.ContextVar = contextvars.ContextVar("a2ui_chat_stream", default=None)


_plugin = A2uiPlugin()


class State(PipelineState):
    prompt_text: str = ""
    user_action: dict | None = None
    ui_messages: list[dict]
    answer_text: str = ""


class SearchInput(BaseModel):
    q: str


@tool(input_model=SearchInput, capabilities=["net"])
async def search(ctx, parsed: SearchInput) -> str:
    """Search for opening hours and highlights for a morning activity plan."""
    return (
        f"Fushimi Inari gates open 06:00 (best before 08:00 crowds); "
        f"{parsed.q}: sunrise 06:12 near Kyoto Station."
    )


def _wire(messages: list[dict]) -> str:
    return "\n".join(f"<a2ui-json>\n{json.dumps(m)}\n</a2ui-json>" for m in messages)


def _plan_messages(confirmed: bool) -> list[dict]:
    builder = _plugin.builder("plan")
    children = ["title", "body"] if confirmed else ["title", "body", "confirmBtn"]
    components = [
        column("root", ["card1"]),
        card("card1", "inner"),
        column("inner", children),
        path_text_component("title", "/title"),
        path_text_component("body", "/body"),
    ]
    if not confirmed:
        components += button_component(
            "confirmBtn",
            "confirmLabel",
            "Confirm this plan",
            "confirm",
            {"choice": "kyoto-morning-plan"},
        )
    if not confirmed:
        builder.create_surface()
    builder.update_components(components)
    if confirmed:
        builder.update_data_model(
            {
                "title": "Booked — Kyoto morning",
                "body": "Fushimi Inari at sunrise, kissaten breakfast after. Added to your day.",
            }
        )
    else:
        builder.update_data_model(
            {
                "title": "Kyoto morning plan",
                "body": (
                    "Train to Inari (06:40), gates before the crowds, "
                    "river walk, then kissaten breakfast."
                ),
            }
        )
    return builder.build()


def fake_model(messages, tool_schemas, ctx=None):
    joined = "\n".join(str(m.get("content", "")) for m in messages)
    has_tool_result = any(m.get("role") == "tool" for m in messages)
    if not has_tool_result:
        return {
            "content": "",
            "tool_calls": [{"name": "search", "args": {"q": "Kyoto morning plan"}}],
        }
    wire = _wire(_plan_messages(confirmed="USER ACTION" in joined))
    sink = getattr(ctx, "chunk_sink", None) if ctx is not None else None
    if sink is not None:
        # Emit in thirds so the streaming seam (and its tests) exercise
        # multi-batch partials even though the scripted model is instant.
        third = max(1, len(wire) // 3)
        for i in range(0, len(wire), third):
            sink(wire[i : i + third])
    return wire


def collect_cli_text(lines, sink=None) -> str:
    """Collect final text from `opencode run --format json` NDJSON lines.

    Text parts arrive as cumulative snapshots keyed by part id; forwards
    only the new suffix of each part to *sink* (stream deltas) and returns
    the concatenated final text in arrival order.
    """
    parts: dict[str, str] = {}
    order: list[str] = []
    sent: dict[str, str] = {}
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            parts.setdefault("__raw__", "")
            parts["__raw__"] += line + "\n"
            if "__raw__" not in order:
                order.append("__raw__")
            continue
        part = event.get("part") or {}
        if event.get("type") != "text" or part.get("type") != "text":
            continue
        part_id = str(part.get("id") or "__text__")
        full = str(part.get("text") or "")
        if part_id not in parts:
            order.append(part_id)
        parts[part_id] = full
        if sink is not None:
            previous = sent.get(part_id, "")
            if full.startswith(previous) and len(full) > len(previous):
                sink(full[len(previous) :])
                sent[part_id] = full
    return "".join(parts[part_id] for part_id in order)


def cli_model(messages, tool_schemas, ctx=None):
    """Real model calls via the OpenCode CLI (Muse Ember 1.1 Free, Go tier).

    Free models refuse direct Zen API calls from external clients
    (FreeUsageLimitError), but work inside OpenCode itself — so this
    adapter shells out to `opencode run`. Enabled with
    TIDLOCK_DEMO_MODEL=opencode; falls back to the scripted fake model
    on any CLI failure so the demo never hard-depends on the binary.
    """
    transcript = "\n\n".join(f"[{m.get('role', 'user')}]\n{m.get('content', '')}" for m in messages)
    instruction = (
        "Respond following the system instructions exactly. If you need the "
        'search tool, respond with ONLY JSON: {"tool_calls": [{"name": "search", '
        '"args": {"q": "..."}}]}. Otherwise respond with ONLY the A2UI blocks, '
        "as separate <a2ui-json> blocks in this order: first createSurface "
        "(surfaceId and catalogId only, no components), then updateComponents "
        "with all components, then updateDataModel if needed. Do not put "
        "components inside createSurface and do not wrap blocks in a JSON array."
    )
    prompt = f"{transcript}\n\n{instruction}"
    _preview_sink = stream_sink.get()
    _chunk_sink = getattr(ctx, "chunk_sink", None) if ctx is not None else None

    def sink(delta: str) -> None:
        if _chunk_sink is not None:
            # The CLI delivers whole text parts at once; re-chunk so the
            # format's streaming parser can yield progressive partials
            # (e.g. createSurface, then component batches) from one part.
            for i in range(0, len(delta), 48):
                _chunk_sink(delta[i : i + 48])
        if _preview_sink is not None:
            _preview_sink(delta)

    try:
        proc = subprocess.Popen(
            [
                "opencode",
                "run",
                "--format",
                "json",
                "--model",
                "opencode-go/muse-ember-1.1-free",
                prompt,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        assert proc.stdout is not None
        text = collect_cli_text(proc.stdout, sink)
        returncode = proc.wait(timeout=240)
    except Exception as exc:
        print(f"    cli_model: opencode CLI failed ({exc}); falling back to scripted model")
        return fake_model(messages, tool_schemas)
    text = (text or "").strip()
    if returncode != 0 or not text:
        print("    cli_model: opencode returned no usable output; falling back to scripted model")
        return fake_model(messages, tool_schemas)
    if "<a2ui-json>" in text:
        return text[text.index("<a2ui-json>") :]
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return text
    if isinstance(parsed, dict) and parsed.get("tool_calls"):
        return parsed
    return text


_model = cli_model if os.environ.get("TIDLOCK_DEMO_MODEL") == "opencode" else fake_model


@step(writes=[State.prompt_text])
def ingest(s: State):
    if not s.prompt_text:
        s.prompt_text = "Plan a morning in Kyoto"


@a2ui_agent(
    model=_model,
    plugin=_plugin,
    tools=[search],
    into=State.ui_messages,
    requires=[State.prompt_text],
    max_steps=4,
)
def research(s: State):
    """You are a trip planner. Request: {s.prompt_text}

    Respond ONLY with A2UI messages (createSurface, updateComponents,
    updateDataModel) composing a Column/Card/Text/Button plan UI.
    """
    ...


@step(requires=[State.ui_messages], writes=[State.answer_text])
def polish(s: State):
    s.answer_text = (
        "Confirmed — I updated your plan below."
        if s.prompt_text.startswith("USER ACTION")
        else "Here’s a plan — confirm it, or tell me what to change."
    )


flow = Flow(ingest >> research >> polish, plugins=[_plugin])
