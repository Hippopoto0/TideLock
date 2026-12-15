"""Tests for McpToolPack against a stdlib fake MCP server subprocess."""

from __future__ import annotations

import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from tidelock import Flow, PipelineState, agent
from tidelock.mcp import McpToolPack
from tidelock.testing import FakeModel

FAKE_SERVER = textwrap.dedent(
    """
    import sys, json
    for line in sys.stdin:
        msg = json.loads(line)
        if "id" not in msg:
            continue
        method = msg.get("method")
        if method == "initialize":
            result = {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "serverInfo": {"name": "fake", "version": "0"},
            }
        elif method == "tools/list":
            echo_schema = {
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"],
            }
            add_schema = {
                "type": "object",
                "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
                "required": ["a", "b"],
            }
            result = {"tools": [
                {"name": "echo", "description": "Echo text", "inputSchema": echo_schema},
                {"name": "add", "description": "Add two ints", "inputSchema": add_schema},
            ]}
        elif method == "tools/call":
            params = msg.get("params") or {}
            args = params.get("arguments") or {}
            if params.get("name") == "echo":
                result = {"content": [{"type": "text", "text": str(args.get("text", ""))}]}
            elif params.get("name") == "add":
                total = int(args.get("a", 0)) + int(args.get("b", 0))
                result = {"content": [{"type": "text", "text": str(total)}]}
            else:
                result = {"content": [{"type": "text", "text": "unknown tool"}], "isError": True}
        else:
            result = {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}) + "\\n")
        sys.stdout.flush()
    """
)


class State(PipelineState):
    answer: Any = None


class TestMcpToolPack(unittest.TestCase):
    def test_discovery_validation_and_agent_call(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "fake_mcp_server.py"
            script.write_text(FAKE_SERVER)
            model = FakeModel(
                [
                    {"content": "", "tool_calls": [{"name": "echo", "args": {"text": "hi"}}]},
                    "done",
                ]
            )
            with McpToolPack([sys.executable, str(script)]) as pack:
                self.assertEqual(set(pack.tools), {"echo", "add"})
                # Required-field validation comes from the advertised schema.
                with self.assertRaises(ValidationError):
                    pack.tools["echo"].validate_input({})

                @agent(model=model, tools=[pack], into=State.answer)
                def worker(s: State):
                    """Work."""
                    ...

                result = Flow(worker).run()
            self.assertEqual(result.status, "completed")
            self.assertEqual(result.state.answer, "done")
            second_call_messages = model.calls[1]["messages"]
            tool_messages = [m for m in second_call_messages if m.get("role") == "tool"]
            self.assertEqual(tool_messages[0]["content"], "hi")


if __name__ == "__main__":
    unittest.main()
