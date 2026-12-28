#!/usr/bin/env python3
"""Slow-to-warm HTTP demo server for Vessi (R9 memory survival & R16 latency benchmark).

Generates a 128-bit random token AFTER warm-up and keeps it ONLY in process memory.
Never writes the token to disk, stdout/stderr logs, or environment variables.
"""

from __future__ import annotations

import json
import os
import secrets
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


PORT = int(os.environ.get("PORT", "8080"))
WARMUP_SECONDS = float(os.environ.get("WARMUP_SECONDS", "5"))


class AppState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.ready = False
        self.token: str | None = None
        self.warm_seconds = 0.0
        self.requests = 0
        # Real in-memory state built during warm-up (survives point capture/restore).
        self.table: list[int] = []


STATE = AppState()


def do_warmup() -> None:
    print("demo app starting", flush=True)
    start = time.monotonic()
    deadline = start + max(0.0, WARMUP_SECONDS)
    # Allocate ~16 MiB of deterministic lookup data incrementally over the warmup window.
    chunk_count = 10
    chunk_size = 200_000
    for i in range(chunk_count):
        STATE.table.extend(range(i * chunk_size, (i + 1) * chunk_size))
        remaining = deadline - time.monotonic()
        steps_left = chunk_count - i - 1
        if steps_left > 0 and remaining > 0:
            time.sleep(remaining / steps_left)
    remaining = deadline - time.monotonic()
    if remaining > 0:
        time.sleep(remaining)

    # Generated post-warmup, stored strictly in RAM (never logged, written to disk, or exported).
    token = secrets.token_hex(16)
    elapsed = time.monotonic() - start
    with STATE.lock:
        STATE.token = token
        STATE.warm_seconds = round(elapsed, 3)
        STATE.ready = True
    print(f"demo app warm in {elapsed:.3f}s", flush=True)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/healthz":
            with STATE.lock:
                ok = STATE.ready
            if ok:
                self._send(200, b"ok\n", "text/plain")
            else:
                self._send(503, b"warming\n", "text/plain")
            return

        if self.path == "/state":
            with STATE.lock:
                if not STATE.ready or STATE.token is None:
                    self._send(503, b'{"ready":false}\n', "application/json")
                    return
                STATE.requests += 1
                payload = {
                    "ready": True,
                    "token": STATE.token,
                    "hostname": socket.gethostname(),
                    "pid": os.getpid(),
                    "warm_seconds": STATE.warm_seconds,
                    "table_len": len(STATE.table),
                    "requests": STATE.requests,
                }
            body = (json.dumps(payload) + "\n").encode("utf-8")
            self._send(200, body, "application/json")
            return

        self._send(404, b"not found\n", "text/plain")

    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        # Suppress per-request access logs so /state stays clean and silent.
        return


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    worker = threading.Thread(target=do_warmup, daemon=True)
    worker.start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
