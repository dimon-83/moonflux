#!/usr/bin/env python3
"""A local HTTP/HTTPS fixture that only speaks chunked transfer coding.

This stands in for Tencent's web.ifzq.gtimg.cn endpoint during tests: the
response has Transfer-Encoding: chunked, no Content-Length, and the
connection is deliberately kept alive after the terminal chunk. A client
that reads to EOF instead of honoring chunked framing will stall here.

The JSON payload mirrors the qfqday shape: positional arrays whose numeric
columns are JSON strings (the API's actual wire format).
"""

from __future__ import annotations

import argparse
import json
import ssl
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROWS = [
    ["2026-12-29", "28.10", "28.58", "28.70", "28.00", "12345.000"],
    ["2026-12-30", "28.20", "28.40", "28.60", "28.05", "23456.000"],
    ["2026-12-31", "28.40", "28.58", "28.80", "28.20", "34567.000"],
]
PAYLOAD = json.dumps(
    {"code": 0, "msg": "", "data": {"sz002164": {"qfqday": ROWS}}},
    separators=(",", ":"),
).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _log(self, entry: dict) -> None:
        if not self.server.log_path:
            return
        entry["time"] = time.time()
        with self.server.lock:
            with open(self.server.log_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
                fh.flush()

    def _send_chunked(self, body: bytes, hold_open: bool, truncated: bool) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Transfer-Encoding", "chunked")
        self.send_header(
            "Connection", "keep-alive" if hold_open else "close",
        )
        self.end_headers()
        try:
            if truncated:
                piece = body[:23]
                self.wfile.write(
                    f"{len(piece):x}\r\n".encode("ascii") + piece + b"\r\n"
                )
                self.wfile.flush()
                self.close_connection = True
                return
            # Split inside JSON tokens and numbers, with a chunk extension.
            sizes = [7, 13, 5, 31, 11, 23]
            pos = 0
            idx = 0
            while pos < len(body):
                piece = body[pos:pos + sizes[idx % len(sizes)]]
                pos += len(piece)
                ext = ";fixture=1" if idx == 0 else ""
                self.wfile.write(
                    f"{len(piece):x}{ext}\r\n".encode("ascii") + piece + b"\r\n"
                )
                idx += 1
            self.wfile.write(b"0\r\nX-Fixture-Trailer: moonflux-chunked\r\n\r\n")
            self.wfile.flush()
            # Keep the connection open even though the request asked for
            # Connection: close. The terminal chunk is the only stop signal.
            self.close_connection = not hold_open
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def do_GET(self) -> None:  # noqa: N802 (stdlib naming)
        truncated = self.path.startswith("/truncated")
        hold_open = not truncated
        self._send_chunked(PAYLOAD, hold_open=hold_open, truncated=truncated)
        self._log({
            "method": self.command,
            "path": self.path,
            "tls": bool(self.server.is_tls),
            "chunked": True,
            "truncated": truncated,
            "held_open": hold_open,
            "connection": self.headers.get("Connection", ""),
        })

    def log_message(self, *_args) -> None:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--log")
    parser.add_argument("--tls-cert")
    parser.add_argument("--tls-key")
    args = parser.parse_args()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.log_path = args.log
    server.is_tls = bool(args.tls_cert)
    server.lock = threading.Lock()
    scheme = "http"
    if args.tls_cert:
        if not args.tls_key:
            print("--tls-cert needs --tls-key", file=sys.stderr)
            return 2
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(args.tls_cert, args.tls_key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        scheme = "https"
    print(f"chunked fixture on {scheme}://127.0.0.1:{args.port}", flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
