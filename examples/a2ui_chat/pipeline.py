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

import json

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


def fake_model(messages, tool_schemas):
    joined = "\n".join(str(m.get("content", "")) for m in messages)
    has_tool_result = any(m.get("role") == "tool" for m in messages)
    if not has_tool_result:
        return {
            "content": "",
            "tool_calls": [{"name": "search", "args": {"q": "Kyoto morning plan"}}],
        }
    return _wire(_plan_messages(confirmed="USER ACTION" in joined))


@step(writes=[State.prompt_text])
def ingest(s: State):
    if not s.prompt_text:
        s.prompt_text = "Plan a morning in Kyoto"


@a2ui_agent(
    model=fake_model,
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
