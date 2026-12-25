"""Lightweight stdlib HTTP server simulating a paginated REST API with transient 429/503 faults."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse


class MockVerifierApiServer:
    """Context-managed local REST API serving paginated voyage verification records."""

    def __init__(
        self,
        records: list[dict[str, Any]],
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        inject_transient_faults: bool = True,
    ) -> None:
        self.records = records
        self.host = host
        self.port = port
        self.inject_transient_faults = inject_transient_faults
        self._lock = threading.Lock()
        self._request_count = 0
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @classmethod
    def from_json_file(
        cls,
        path: str | Path,
        *,
        inject_transient_faults: bool = True,
    ) -> MockVerifierApiServer:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls(data, inject_transient_faults=inject_transient_faults)

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("MockVerifierApiServer is not started.")
        host, port = self._server.server_address
        return f"http://{host}:{port}/api/v1/verifications"

    def start(self) -> str:
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                if parsed.path != "/api/v1/verifications":
                    self._send_json(404, {"error": "Not found"})
                    return

                with parent._lock:
                    parent._request_count += 1
                    req_num = parent._request_count

                # Deterministically inject 429 and 503 on early calls to verify retry/backoff end-to-end.
                if parent.inject_transient_faults:
                    if req_num == 2:
                        self._send_json(
                            429,
                            {"error": "Rate limit exceeded"},
                            extra_headers={"Retry-After": "0"},
                        )
                        return
                    if req_num == 4:
                        self._send_json(503, {"error": "Upstream temporarily unavailable"})
                        return

                qs = parse_qs(parsed.query)
                page_size = max(1, int(qs.get("page_size", ["5"])[0]))
                cursor_raw = qs.get("cursor", [None])[0]
                if cursor_raw is not None:
                    start = int(cursor_raw)
                    page_items = parent.records[start : start + page_size]
                    next_start = start + page_size
                    has_more = next_start < len(parent.records)
                    self._send_json(
                        200,
                        {
                            "data": page_items,
                            "total": len(parent.records),
                            "has_more": has_more,
                            "next_cursor": str(next_start) if has_more else None,
                        },
                    )
                    return

                page = max(1, int(qs.get("page", ["1"])[0]))
                start = (page - 1) * page_size
                page_items = parent.records[start : start + page_size]
                has_more = (start + page_size) < len(parent.records)
                self._send_json(
                    200,
                    {
                        "data": page_items,
                        "page": page,
                        "page_size": page_size,
                        "total": len(parent.records),
                        "has_more": has_more,
                    },
                )

            def _send_json(
                self,
                status: int,
                body: dict[str, Any],
                extra_headers: dict[str, str] | None = None,
            ) -> None:
                payload = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                if extra_headers:
                    for key, value in extra_headers.items():
                        self.send_header(key, value)
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        self._server = ThreadingHTTPServer((self.host, self.port), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self.url

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> MockVerifierApiServer:
        self.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.stop()
