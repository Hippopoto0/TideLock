"""MCP tool loading over stdio (stdlib subprocess, no async client).

`McpToolPack` spawns a Model Context Protocol server, performs the
`initialize` handshake + `tools/list`, and wraps each advertised
tool as a typed TideLock `Tool`. Requests are lockstep
request/response (agent tool calls are sequential), so no threads
or event-loop plumbing are needed. Explicit lifecycle:

    with McpToolPack(["python", "my_mcp_server.py"]) as pack:
        @agent(model=..., tools=[pack], into=...)
        def worker(s): ...

Start the pack before decorating (tools are discovered at start).
Sampling/resources/prompts and HTTP transports are out of scope.
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
from typing import Any

from pydantic import BaseModel, create_model

from tidelock.tools import Tool, ToolPack

_TYPE_MAP: dict[str, Any] = {
    "string": str,
    "integer": int,
    "number": float,
    "boolean": bool,
    "array": list[Any],
    "object": dict[str, Any],
}


def _model_from_schema(schema: dict[str, Any], model_name: str) -> type[BaseModel]:
    properties = schema.get("properties") or {}
    required = set(schema.get("required") or [])
    fields: dict[str, Any] = {}
    for field_name, spec in properties.items():
        field_type = _TYPE_MAP.get((spec or {}).get("type"), Any)
        if field_name in required:
            fields[field_name] = (field_type, ...)
        else:
            fields[field_name] = (field_type | None, None)
    return create_model(model_name, **fields)


class McpToolPack(ToolPack):
    """A `ToolPack` backed by a spawned MCP server process."""

    def __init__(
        self,
        command: list[str],
        *,
        env: dict[str, str] | None = None,
        name: str = "mcp",
    ) -> None:
        super().__init__(name, [])
        self._command = list(command)
        self._env = env
        self._proc: subprocess.Popen[str] | None = None
        self._next_id = 1
        self._lock = threading.Lock()

    def __enter__(self) -> McpToolPack:
        return self.start()

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def start(self) -> McpToolPack:
        if self._proc is not None:
            return self
        env = {**os.environ, **(self._env or {})}
        self._proc = subprocess.Popen(
            self._command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=env,
        )
        self._request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "tidelock", "version": "0"},
            },
        )
        self._notify("notifications/initialized", {})
        listing = self._request("tools/list", {}) or {}
        tools = []
        for spec in listing.get("tools") or []:
            tools.append(self._make_tool(spec))
        self.tools = {tool.name: tool for tool in tools}
        return self

    def close(self) -> None:
        proc, self._proc = self._proc, None
        if proc is not None:
            with proc.stdin:
                pass
            try:
                proc.terminate()
                proc.wait(timeout=5)
            except Exception:
                proc.kill()

    def _send(self, payload: dict[str, Any]) -> None:
        assert self._proc is not None and self._proc.stdin is not None
        self._proc.stdin.write(json.dumps(payload) + "\n")
        self._proc.stdin.flush()

    def _notify(self, method: str, params: dict[str, Any]) -> None:
        with self._lock:
            self._send({"jsonrpc": "2.0", "method": method, "params": params})

    def _request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            if self._proc is None:
                raise RuntimeError("MCP server not started; call start() or use as context manager")
            request_id = self._next_id
            self._next_id += 1
            self._send({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
            assert self._proc.stdout is not None
            while True:
                line = self._proc.stdout.readline()
                if not line:
                    raise RuntimeError(f"MCP server exited while awaiting {method}")
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if message.get("id") != request_id:
                    continue  # notification or unrelated response
                if "error" in message:
                    raise RuntimeError(f"MCP {method} failed: {message['error']}")
                return message.get("result") or {}

    def _make_tool(self, spec: dict[str, Any]) -> Tool:
        tool_name = spec["name"]
        input_model = _model_from_schema(
            spec.get("inputSchema") or {"type": "object", "properties": {}},
            f"{tool_name}_input",
        )

        def _handler(parsed: Any) -> str:
            args = parsed.model_dump() if isinstance(parsed, BaseModel) else dict(parsed)
            result = self._request("tools/call", {"name": tool_name, "arguments": args})
            texts = [
                str(block.get("text", ""))
                for block in (result.get("content") or [])
                if isinstance(block, dict) and block.get("type") == "text"
            ]
            text = "\n".join(texts)
            if result.get("isError"):
                raise RuntimeError(text or f"MCP tool {tool_name} failed")
            return text

        # Tool.run dispatches on handler arity: _handler must stay 1-arg.
        return Tool(
            name=tool_name,
            handler=_handler,
            description=spec.get("description", ""),
            input_model=input_model,
        )
