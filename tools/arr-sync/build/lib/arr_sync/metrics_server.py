"""Read-only /metrics and /health endpoint for the sync loop."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .metrics import Metrics


@dataclass
class Status:
    started_at: float = field(default_factory=time.time)
    last_cycle_ok: bool | None = None
    last_cycle_at: float | None = None
    last_error: str | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_success(self) -> None:
        with self._lock:
            self.last_cycle_ok = True
            self.last_cycle_at = time.time()
            self.last_error = None

    def record_failure(self, message: str) -> None:
        with self._lock:
            self.last_cycle_ok = False
            self.last_cycle_at = time.time()
            self.last_error = message

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "status": "ok" if self.last_cycle_ok is not False else "error",
                "started_at": self.started_at,
                "last_cycle_at": self.last_cycle_at,
                "last_cycle_ok": self.last_cycle_ok,
                "last_error": self.last_error,
            }


class MetricsServer:
    """A daemon-thread HTTP server; disabled unless a port is configured."""

    def __init__(self, port: int, metrics: Metrics, status: Status) -> None:
        self._metrics = metrics
        self._status = status
        self._httpd = ThreadingHTTPServer(("0.0.0.0", port), self._handler_class())
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, name="arr-sync-metrics", daemon=True
        )

    @property
    def port(self) -> int:
        return int(self._httpd.server_address[1])

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5)

    def _handler_class(self) -> type[BaseHTTPRequestHandler]:
        metrics = self._metrics
        status = self._status

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/metrics":
                    payload = metrics.render().encode()
                    self._respond(200, "text/plain; version=0.0.4; charset=utf-8", payload)
                elif self.path == "/health":
                    snapshot = status.snapshot()
                    code = 200 if snapshot["last_cycle_ok"] is not False else 503
                    payload = json.dumps(snapshot, sort_keys=True).encode()
                    self._respond(code, "application/json", payload)
                else:
                    self._respond(404, "text/plain; charset=utf-8", b"not found\n")

            def _respond(self, code: int, content_type: str, payload: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, _format: str, *_args: object) -> None:
                return

        return Handler
