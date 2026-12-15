"""A2UI plugin: let @agent steps emit validated generative-UI messages.

Optional extra: `pip install "tidelock[a2ui]"` (pulls `a2ui-agent-sdk`).
Nothing in this module imports the SDK at module load time — the plugin
constructs its generator lazily so `import tidelock` stays light.

Wire flow: a client advertises `supportedCatalogIds` per protocol
version; `processor_for(capabilities)` negotiates a request processor;
`@agent(a2ui=True)` appends `processor.prompt_snippet` to the system
prompt and parses the model’s reply with `parse()` into validated
A2UI wire messages (dicts), which land in the step’s `into` state field
for the host app’s transport (SSE/WebSocket/JSON) to deliver to an
`@a2ui/react` (or other) renderer. Deterministic steps can build
messages with `A2uiBuilder` instead of a model.
"""

from __future__ import annotations

import json
import re
from typing import Any

from tidelock.plugins import Plugin


class A2uiBuilder:
    """Fluent builder for deterministic v1.0 wire messages."""

    def __init__(self, surface_id: str, catalog_id: str, version: str = "1.0") -> None:
        self.surface_id = surface_id
        self.catalog_id = catalog_id
        self.version = version
        self.messages: list[dict[str, Any]] = []

    def create_surface(self) -> A2uiBuilder:
        self.messages.append(
            {
                "version": self.version,
                "createSurface": {"surfaceId": self.surface_id, "catalogId": self.catalog_id},
            }
        )
        return self

    def update_components(self, components: list[dict[str, Any]]) -> A2uiBuilder:
        self.messages.append(
            {
                "version": self.version,
                "updateComponents": {"surfaceId": self.surface_id, "components": components},
            }
        )
        return self

    def update_data_model(self, value: dict[str, Any], path: str = "/") -> A2uiBuilder:
        self.messages.append(
            {
                "version": self.version,
                "updateDataModel": {"surfaceId": self.surface_id, "path": path, "value": value},
            }
        )
        return self

    def build(self) -> list[dict[str, Any]]:
        return list(self.messages)

    def validated(self, plugin: A2uiPlugin) -> list[dict[str, Any]]:
        """Round-trip through the SDK validator; returns normalized dicts."""
        text = "\n".join(f"<a2ui-json>\n{json.dumps(m)}\n</a2ui-json>" for m in self.messages)
        return plugin.parse(text)


def text_component(component_id: str, text: str) -> dict[str, Any]:
    return {"id": component_id, "component": "Text", "text": text}


def path_text_component(component_id: str, path: str) -> dict[str, Any]:
    return {"id": component_id, "component": "Text", "text": {"@path": path}}


def button_component(
    component_id: str,
    label_id: str,
    label: str,
    action_name: str,
    context: dict[str, Any] | None = None,
    variant: str = "primary",
) -> list[dict[str, Any]]:
    """A Button plus its child label Text component (v1.0 shape)."""
    return [
        {"id": label_id, "component": "Text", "text": label},
        {
            "id": component_id,
            "component": "Button",
            "child": label_id,
            "variant": variant,
            "action": {"event": {"name": action_name, "context": context or {}}},
        },
    ]


def column(component_id: str, children: list[str]) -> dict[str, Any]:
    return {"id": component_id, "component": "Column", "children": children}


def card(component_id: str, child: str) -> dict[str, Any]:
    return {"id": component_id, "component": "Card", "child": child}


class A2uiPlugin(Plugin):
    """Negotiates catalogs/versions and parses model output into wire messages."""

    def __init__(self, version: str = "1.0", catalogs: Any = None) -> None:
        self.name = "a2ui"
        self.api_version = 1
        self.version = version
        try:
            from a2ui.core.basic_catalog import BasicCatalog
            from a2ui.core.schema import ProtocolVersion
            from a2ui.inference_formats import DirectJsonFormatFactory
            from a2ui.processor import A2uiGenerator, CatalogConfig
        except ImportError as exc:
            raise ImportError(
                "A2uiPlugin needs the A2UI Python SDK: pip install 'tidelock[a2ui]'"
            ) from exc
        version_map = {
            "v0.8": ProtocolVersion.V0_8,
            "v0.9": ProtocolVersion.V0_9,
            "v0.9.1": ProtocolVersion.V0_9_1,
            "1.0": ProtocolVersion.V1_0,
        }
        if version not in version_map:
            raise ValueError(
                f"unsupported A2UI version {version!r}; expected one of {sorted(version_map)}"
            )
        chosen = catalogs or [BasicCatalog(version_map[version])]
        self._catalogs = chosen
        self.catalog_ids = [c.catalog_id for c in chosen]
        self._generator = A2uiGenerator(
            [CatalogConfig(c) for c in chosen],
            inference_format_factory=DirectJsonFormatFactory(),
        )
        self._to_message_dicts = __import__(
            "a2ui.inference_formats", fromlist=["to_message_dicts"]
        ).to_message_dicts
        # Per-surface renderer state carried across parse() calls, so
        # update-only messages (no createSurface) validate in later turns.
        self._states: dict[str, Any] = {}

    def capabilities(self) -> dict[str, Any]:
        """Default renderer capabilities for clients that don’t advertise any."""
        return {self.version: {"supportedCatalogIds": list(self.catalog_ids)}}

    def processor_for(self, capabilities: dict[str, Any] | None = None) -> Any:
        """A fresh request processor negotiated against client capabilities."""
        return self._generator.create_processor(capabilities or self.capabilities())

    def _processor_for_surface(
        self, capabilities: dict[str, Any], surface_id: str | None, *, force_fresh: bool
    ) -> tuple[Any, Any]:
        """(processor, state) for a surface: carried state when tracked and
        not being re-created, otherwise a fresh renderer state."""
        if surface_id is not None and surface_id in self._states and not force_fresh:
            state = self._states[surface_id]
            return self._generator.create_processor(capabilities, state=state), state
        state = self._generator.create_processor(capabilities).create_state()
        return self._generator.create_processor(capabilities, state=state), state

    @staticmethod
    def _surface_ids_of(messages: list[dict[str, Any]]) -> set[str]:
        surface_ids: set[str] = set()
        for message in messages:
            for key in ("createSurface", "updateComponents", "updateDataModel", "deleteSurface"):
                section = message.get(key) or {}
                surface_id = section.get("surfaceId") if isinstance(section, dict) else None
                if surface_id:
                    surface_ids.add(str(surface_id))
        return surface_ids

    def _register_state(self, messages: list[dict[str, Any]], state: Any) -> set[str]:
        surface_ids = self._surface_ids_of(messages)
        for surface_id in surface_ids:
            self._states[surface_id] = state
        return surface_ids

    def parse(self, text: str, capabilities: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Parse + validate model A2UI output into wire-message dicts.

        Raises the SDK’s `A2uiError` subclasses on invalid output — callers
        (the `@agent` runner) convert that into an actionable AgentError.
        """
        surface_ids = re.findall(r'"surfaceId"\s*:\s*"([^"]+)"', text)
        creating = set(
            re.findall(r'"createSurface"\s*:\s*\{[^}]*"surfaceId"\s*:\s*"([^"]+)"', text)
        )
        caps = capabilities or self.capabilities()
        # Fresh state for a re-create of a tracked surface (mirrors the
        # client's delete-then-create handling of duplicate surfaces).
        processor, state = self._processor_for_surface(
            caps,
            surface_ids[0] if surface_ids else None,
            force_fresh=bool(creating.intersection(self._states)),
        )
        parts = processor.parse_response(text)
        messages: list[dict[str, Any]] = []
        for part in parts:
            payload = getattr(part, "a2ui", None)
            if payload is not None:
                messages.extend(self._to_message_dicts(payload))
        self._register_state(messages, state)
        return messages

    def builder(self, surface_id: str) -> A2uiBuilder:
        return A2uiBuilder(surface_id, self.catalog_ids[0], version=self.version)

    def prompt_snippet(self, capabilities: dict[str, Any] | None = None) -> str:
        return str(self.processor_for(capabilities).prompt_snippet)

    def install(self, registry: Any) -> None:
        from tidelock.plugins import OutputFormat

        registry.register(OutputFormat, "a2ui", A2uiOutputFormat(self))


class A2uiOutputFormat:
    """`OutputFormat` adapter over an `A2uiPlugin` (the generic core slot).

    Capabilities are read from `state.a2ui_capabilities` when present.
    """

    name = "a2ui"

    def __init__(self, plugin: A2uiPlugin | None = None) -> None:
        self.plugin = plugin or A2uiPlugin()

    def _capabilities(self, ctx: Any) -> dict[str, Any] | None:
        state = getattr(ctx, "state", None) if ctx is not None else None
        caps = getattr(state, "a2ui_capabilities", None) if state is not None else None
        return caps if isinstance(caps, dict) else None

    def prompt_snippet(self, ctx: Any) -> str:
        return self.plugin.prompt_snippet(self._capabilities(ctx))

    def parse(self, text: str, ctx: Any) -> Any:
        return self.plugin.parse(text, self._capabilities(ctx))

    def open_stream(self, ctx: Any) -> _A2uiStreamSession:
        return _A2uiStreamSession(self.plugin, self._capabilities(ctx))


class _A2uiStreamSession:
    """Incremental A2UI parse over one streamed model response.

    Wraps the SDK processor's `open_stream()`: each `feed` returns a
    single-item list holding the batch of wire messages that became
    ready (feed `[]` batches are dropped by the runner emitting them).
    Partial/invalid prefixes yield nothing rather than raising — the
    authoritative result still comes from `parse()` on the full text.
    """

    def __init__(self, plugin: A2uiPlugin, capabilities: dict[str, Any] | None) -> None:
        self._plugin = plugin
        self._capabilities = capabilities or plugin.capabilities()
        self._buffer = ""
        self._stream: Any = None
        self._state: Any = None
        self._broken = False
        self._surface_ids: set[str] = set()

    def _ensure_stream(self) -> None:
        if self._stream is not None or self._broken:
            return
        match = re.search(r'"surfaceId"\s*:\s*"([^"]+)"', self._buffer)
        if match is None:
            return
        surface_id = match.group(1)
        creating = '"createSurface"' in self._buffer
        processor, self._state = self._plugin._processor_for_surface(
            self._capabilities, surface_id, force_fresh=creating
        )
        self._stream = processor.open_stream(state=self._state)
        self._surface_ids.add(surface_id)

    def _to_messages(self, parts: Any) -> list[dict[str, Any]]:
        messages: list[dict[str, Any]] = []
        for part in parts or []:
            payload = getattr(part, "a2ui", None)
            if payload is not None:
                messages.extend(self._plugin._to_message_dicts(payload))
        self._surface_ids.update(self._plugin._surface_ids_of(messages))
        return messages

    def feed(self, chunk: str) -> list[list[dict[str, Any]]]:
        if self._broken or not chunk:
            return []
        self._buffer += chunk
        self._ensure_stream()
        if self._stream is None:
            return []
        pending, self._buffer = self._buffer, ""
        try:
            parts = self._stream.feed(pending)
        except Exception as exc:
            self._broken = True
            messages = self._to_messages(getattr(exc, "partial_results", None))
            return [messages] if messages else []
        messages = self._to_messages(parts)
        return [messages] if messages else []

    def finish(self) -> list[list[dict[str, Any]]]:
        if self._broken or self._stream is None:
            return []
        self._broken = True  # stream is single-use; close() ends it
        try:
            parts = self._stream.close()
        except Exception as exc:
            parts = getattr(exc, "partial_results", None)
        messages = self._to_messages(parts)
        for surface_id in self._surface_ids:
            self._plugin._states[surface_id] = self._state
        return [messages] if messages else []


def a2ui_agent(
    *args: Any, plugin: A2uiPlugin | None = None, output_format: Any = None, **kwargs: Any
):
    """Decorator: `@agent` whose output is parsed as A2UI wire messages.

    Plugin-owned convenience over the generic `output_format=` slot:

        @a2ui_agent(model=..., into=State.ui_messages, plugin=my_plugin)
        def research(s: State): ...
    """
    from tidelock.steps import agent

    fmt = output_format or A2uiOutputFormat(plugin)
    return agent(*args, output_format=fmt, **kwargs)
