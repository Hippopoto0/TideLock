"""Demo server for the A2UI chat app (stdlib http.server, no framework).

Endpoints:
  POST /api/chat    {"text": "..."}                 -> run the flow, return A2UI messages
  POST /api/action  {"surfaceId", "action", "dataModel"} -> fork+edit resume
  GET  /api/healthz                                  -> {"ok": true}
  GET  /                                             -> serves web/dist if built

Run:  uv run python examples/a2ui_chat/server.py        (port 8000)
Dev:  pair with `npm run dev` in web/ (Vite proxies /api here).
"""

from __future__ import annotations

import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from pipeline import flow  # noqa: E402

_DIST = Path(__file__).parent / "web" / "dist"
_last_run = None


def _run_result(result) -> dict:
    body = {
        "runId": result.pid,
        "status": result.status,
        "messages": result.state.ui_messages if result.state else [],
        "answerText": result.state.answer_text if result.state else "",
    }
    if result.error is not None:
        body["error"] = f"{type(result.error).__name__}: {result.error}"
    return body


class Handler(BaseHTTPRequestHandler):
    def _send_json(self, payload: dict, status: int = 200) -> None:
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(data)

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length) or b"{}")

    def do_OPTIONS(self) -> None:  # noqa: N802 - http.server API
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/api/healthz":
            self._send_json({"ok": True})
            return
        if _DIST.is_dir():
            target = (
                _DIST / ("index.html" if self.path in ("/", "") else self.path.lstrip("/"))
            ).resolve()
            if _DIST.resolve() in target.parents and target.is_file():
                data = target.read_bytes()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.send_header(
                    "Content-Type",
                    "text/html" if target.suffix == ".html" else "application/octet-stream",
                )
                self.end_headers()
                self.wfile.write(data)
                return
        self._send_json(
            {"error": "not found (run the Vite dev server in web/, or npm run build)"}, 404
        )

    def do_POST(self) -> None:  # noqa: N802
        global _last_run
        try:
            payload = self._body()
            if self.path == "/api/chat":
                result = flow.run(prompt_text=str(payload.get("text") or ""))
            elif self.path == "/api/action":
                action = payload.get("action") or {}
                prompt_text = f"USER ACTION: {json.dumps(action)}"
                if _last_run is not None:
                    forked = _last_run.fork(
                        at="research",
                        edits={"prompt_text": prompt_text, "user_action": action},
                    )
                    result = forked.run()
                else:
                    result = flow.run(prompt_text=prompt_text, user_action=action)
            else:
                self._send_json({"error": "not found"}, 404)
                return
        except Exception as exc:  # demo server: surface errors as JSON
            self._send_json({"error": f"{type(exc).__name__}: {exc}"}, 500)
            return
        _last_run = result
        self._send_json(_run_result(result), 200 if result.status == "completed" else 500)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - stdlib signature
        pass


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"tidelock-a2ui-chat server on http://127.0.0.1:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
