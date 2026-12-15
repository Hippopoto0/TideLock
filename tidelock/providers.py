"""Native provider `AgentModel` adapters (stdlib only).

Adapters satisfy the `AgentModel` contract: `model(messages,
tool_schemas, ctx=None)` returning a string or
`{"content", "tool_calls": [{"name", "args"}], "usage"}`.
When `ctx` is supplied, streamed text deltas are forwarded to
`ctx.chunk_sink` (the framework's streaming seam). Transports are
injectable callables `payload -> Iterable[lines]` so tests replay
recorded SSE fixtures without network access; the default transport
is `urllib` — no third-party HTTP dependency.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Iterator
from typing import Any

from tidelock.errors import TideLockError

Transport = Callable[[dict[str, Any]], Iterable[Any]]


def _api_key(env_name: str, adapter: str) -> str:
    key = os.environ.get(env_name)
    if not key:
        raise TideLockError(
            f"{adapter} needs an API key in environment variable {env_name} (not set)"
        )
    return key


def _urllib_transport(url: str, headers: dict[str, str], *, timeout: float = 120.0) -> Transport:
    def call(payload: dict[str, Any]) -> Iterable[Any]:
        request = urllib.request.Request(
            url,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", **headers},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            yield from response

    return call


def _retrying_stream(
    adapter: str,
    transport: Transport,
    payload: dict[str, Any],
    max_retries: int,
    emitted: Callable[[], bool],
) -> Iterator[str]:
    """Yield transport lines, retrying pre-stream failures with backoff."""
    attempt = 0
    while True:
        try:
            for raw in transport(payload):
                yield raw.decode() if isinstance(raw, bytes) else str(raw)
            return
        except Exception as exc:
            status = getattr(exc, "code", None)
            retryable = status is None or status == 429 or 500 <= int(status) < 600
            if emitted() or not retryable or attempt >= max_retries:
                raise TideLockError(f"{adapter} request failed: {exc}") from exc
            attempt += 1
            time.sleep(0.5 * (2 ** (attempt - 1)))


def _sink(ctx: Any) -> Callable[[str], None] | None:
    sink = getattr(ctx, "chunk_sink", None) if ctx is not None else None
    return sink if callable(sink) else None


def _openai_tools(tool_schemas: Any) -> list[dict[str, Any]]:
    tools = []
    for schema in tool_schemas or []:
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": schema["name"],
                    "description": schema.get("description", ""),
                    "parameters": schema.get("parameters") or {"type": "object", "properties": {}},
                },
            }
        )
    return tools


def _openai_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Translate runner messages to Chat Completions shape, inventing
    deterministic tool-call ids (`call_0`, ...) that tool results reuse."""
    out: list[dict[str, Any]] = []
    pending_ids: list[str] = []
    counter = 0
    for message in messages:
        role = message.get("role", "user")
        if role == "tool":
            tool_call_id = pending_ids.pop(0) if pending_ids else f"call_{counter}"
            out.append(
                {
                    "role": "tool",
                    "tool_call_id": tool_call_id,
                    "content": str(message.get("content") or ""),
                }
            )
            continue
        entry: dict[str, Any] = {"role": role, "content": str(message.get("content") or "")}
        tool_calls = message.get("tool_calls") or []
        if tool_calls:
            entry["tool_calls"] = []
            for call in tool_calls:
                call_id = call.get("id") or f"call_{counter}"
                counter += 1
                pending_ids.append(call_id)
                entry["tool_calls"].append(
                    {
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": call.get("name"),
                            "arguments": json.dumps(call.get("args") or {}),
                        },
                    }
                )
        out.append(entry)
    return out


class OpenAICompatibleModel:
    """Chat Completions streaming adapter (OpenAI/OpenRouter/Ollama/vLLM…).

    `base_url` is the API root (no trailing path). Tool schemas use
    TideLock's `{name, description, parameters}` shape.
    """

    def __init__(
        self,
        model: str,
        *,
        base_url: str = "https://api.openai.com/v1",
        api_key_env: str = "OPENAI_API_KEY",
        transport: Transport | None = None,
        max_retries: int = 2,
        temperature: float | None = None,
        timeout: float = 120.0,
    ) -> None:
        self.model = model
        self._url = base_url.rstrip("/") + "/chat/completions"
        self._api_key_env = api_key_env
        self._transport = transport
        self._max_retries = max_retries
        self._temperature = temperature
        self._timeout = timeout

    def __call__(
        self, messages: list[dict[str, Any]], tool_schemas: Any = (), ctx: Any = None
    ) -> dict[str, Any]:
        transport = self._transport or _urllib_transport(
            self._url,
            {"Authorization": f"Bearer {_api_key(self._api_key_env, type(self).__name__)}"},
            timeout=self._timeout,
        )
        payload: dict[str, Any] = {
            "model": self.model,
            "stream": True,
            "messages": _openai_messages(messages),
        }
        tools = _openai_tools(tool_schemas)
        if tools:
            payload["tools"] = tools
        if self._temperature is not None:
            payload["temperature"] = self._temperature
        sink = _sink(ctx)
        emitted = [False]

        def emit(text: str) -> None:
            emitted[0] = True
            if sink is not None:
                sink(text)

        content_parts: list[str] = []
        tool_acc: dict[int, dict[str, str]] = {}
        usage: dict[str, Any] = {}
        for line in _retrying_stream(
            type(self).__name__, transport, payload, self._max_retries, lambda: emitted[0]
        ):
            line = line.strip()
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            try:
                chunk = json.loads(data)
            except json.JSONDecodeError:
                continue
            if isinstance(chunk.get("usage"), dict):
                usage = chunk["usage"]
            for choice in chunk.get("choices") or []:
                delta = choice.get("delta") or {}
                text = delta.get("content") or ""
                if text:
                    content_parts.append(text)
                    emit(text)
                for tc in delta.get("tool_calls") or []:
                    slot = tool_acc.setdefault(int(tc.get("index", 0)), {"name": "", "args": ""})
                    fn = tc.get("function") or {}
                    slot["name"] += fn.get("name") or ""
                    slot["args"] += fn.get("arguments") or ""
        tool_calls = [
            {"name": slot["name"], "args": json.loads(slot["args"] or "{}")}
            for _, slot in sorted(tool_acc.items())
            if slot["name"]
        ]
        return {"content": "".join(content_parts), "tool_calls": tool_calls, "usage": usage}


def _anthropic_messages(messages: list[dict[str, Any]]) -> tuple[str, list[dict[str, Any]]]:
    system_parts: list[str] = []
    out: list[dict[str, Any]] = []
    counter = 0
    for message in messages:
        role = message.get("role", "user")
        content = str(message.get("content") or "")
        if role == "system":
            system_parts.append(content)
            continue
        if role == "tool":
            out.append(
                {
                    "role": "user",
                    "content": f"[tool result: {message.get('name', '')}]\n{content}",
                }
            )
            continue
        if role == "assistant" and message.get("tool_calls"):
            blocks: list[dict[str, Any]] = []
            if content:
                blocks.append({"type": "text", "text": content})
            for call in message["tool_calls"]:
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": call.get("id") or f"toolu_{counter}",
                        "name": call.get("name"),
                        "input": call.get("args") or {},
                    }
                )
                counter += 1
            out.append({"role": "assistant", "content": blocks})
            continue
        out.append({"role": role, "content": content})
    return "\n\n".join(system_parts), out


class AnthropicModel:
    """Anthropic Messages streaming adapter.

    Tool results are rendered as user text (`[tool result: name]…`)
    because TideLock's runner message shape carries no provider
    tool-use ids — functional, intentionally simple.
    """

    def __init__(
        self,
        model: str,
        *,
        base_url: str = "https://api.anthropic.com/v1",
        api_key_env: str = "ANTHROPIC_API_KEY",
        transport: Transport | None = None,
        max_retries: int = 2,
        max_tokens: int = 4096,
        timeout: float = 120.0,
    ) -> None:
        self.model = model
        self._url = base_url.rstrip("/") + "/messages"
        self._api_key_env = api_key_env
        self._transport = transport
        self._max_retries = max_retries
        self._max_tokens = max_tokens
        self._timeout = timeout

    def __call__(
        self, messages: list[dict[str, Any]], tool_schemas: Any = (), ctx: Any = None
    ) -> dict[str, Any]:
        transport = self._transport or _urllib_transport(
            self._url,
            {
                "x-api-key": _api_key(self._api_key_env, type(self).__name__),
                "anthropic-version": "2023-06-01",
            },
            timeout=self._timeout,
        )
        system, translated = _anthropic_messages(messages)
        payload: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self._max_tokens,
            "stream": True,
            "messages": translated,
        }
        if system:
            payload["system"] = system
        tools = [
            {
                "name": schema["name"],
                "description": schema.get("description", ""),
                "input_schema": schema.get("parameters") or {"type": "object", "properties": {}},
            }
            for schema in (tool_schemas or [])
        ]
        if tools:
            payload["tools"] = tools
        sink = _sink(ctx)
        emitted = [False]

        def emit(text: str) -> None:
            emitted[0] = True
            if sink is not None:
                sink(text)

        content_parts: list[str] = []
        tool_blocks: dict[int, dict[str, Any]] = {}
        usage: dict[str, Any] = {}
        for line in _retrying_stream(
            type(self).__name__, transport, payload, self._max_retries, lambda: emitted[0]
        ):
            line = line.strip()
            if not line.startswith("data:"):
                continue
            try:
                event = json.loads(line[5:].strip())
            except json.JSONDecodeError:
                continue
            etype = event.get("type")
            if etype == "message_start":
                usage.update((event.get("message") or {}).get("usage") or {})
            elif etype == "message_delta":
                usage.update(event.get("usage") or {})
            elif etype == "content_block_start":
                block = event.get("content_block") or {}
                if block.get("type") == "tool_use":
                    tool_blocks[int(event.get("index", 0))] = {
                        "name": block.get("name", ""),
                        "json": "",
                    }
            elif etype == "content_block_delta":
                delta = event.get("delta") or {}
                if delta.get("type") == "text_delta" and delta.get("text"):
                    content_parts.append(delta["text"])
                    emit(delta["text"])
                elif delta.get("type") == "input_json_delta":
                    slot = tool_blocks.setdefault(
                        int(event.get("index", 0)), {"name": "", "json": ""}
                    )
                    slot["json"] += delta.get("partial_json") or ""
        tool_calls = [
            {"name": slot["name"], "args": json.loads(slot["json"] or "{}")}
            for _, slot in sorted(tool_blocks.items())
            if slot["name"]
        ]
        return {"content": "".join(content_parts), "tool_calls": tool_calls, "usage": usage}
