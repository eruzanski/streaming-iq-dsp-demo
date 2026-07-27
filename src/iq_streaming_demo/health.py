from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest


@dataclass(slots=True)
class ServiceHealth:
    _live: bool = True
    _ready: bool = False
    _details: dict[str, Any] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def set_ready(self, ready: bool, **details: Any) -> None:
        with self._lock:
            self._ready = ready
            self._details.update(details)

    def set_live(self, live: bool, **details: Any) -> None:
        with self._lock:
            self._live = live
            self._details.update(details)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"live": self._live, "ready": self._ready, **self._details}


class HealthMetricsServer:
    def __init__(
        self,
        *,
        host: str,
        port: int,
        health: ServiceHealth,
        registry: CollectorRegistry,
    ) -> None:
        self.health = health
        self.registry = registry
        self.server: ThreadingHTTPServer | None = None
        self.thread: threading.Thread | None = None
        if port >= 0:
            handler = self._handler_type()
            self.server = ThreadingHTTPServer((host, port), handler)
            self.thread = threading.Thread(
                target=self.server.serve_forever,
                name="health-metrics-server",
                daemon=True,
            )
            self.thread.start()

    @property
    def actual_port(self) -> int | None:
        if self.server is None:
            return None
        return int(self.server.server_address[1])

    def close(self) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=2.0)

    def _handler_type(self) -> type[BaseHTTPRequestHandler]:
        health = self.health
        registry = self.registry

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/metrics":
                    payload = generate_latest(registry)
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return

                if self.path in {"/livez", "/readyz"}:
                    snapshot = health.snapshot()
                    healthy = bool(snapshot["live"])
                    if self.path == "/readyz":
                        healthy = healthy and bool(snapshot["ready"])
                    payload = json.dumps(snapshot, sort_keys=True).encode()
                    self.send_response(HTTPStatus.OK if healthy else HTTPStatus.SERVICE_UNAVAILABLE)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return

                self.send_error(HTTPStatus.NOT_FOUND)

            def log_message(self, format: str, *args: object) -> None:
                return

        return Handler
