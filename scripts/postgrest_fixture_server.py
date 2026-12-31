#!/usr/bin/env python3
"""A tiny PostgREST-shaped GET fixture for the database-bridge gate.

It is deliberately not a database or a PostgREST implementation. It speaks
the slice the product uses: `GET /items?select=...&order=...&limit=N&offset=N`
with an `Accept-Profile` header, a bearer JWT-shaped token, and JSON-array
responses. Missing profile returns a PostgREST-style 404; wrong token returns
401. Only request metadata is logged (never the Authorization value).
"""
import argparse
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _json(self, status, payload, content_range=None):
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        if content_range is not None:
            self.send_header("Content-Range", content_range)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _log(self, entry):
        if not self.server.log_path:
            return
        entry["time"] = time.time()
        with self.server.lock, open(self.server.log_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            fh.flush()

    def do_GET(self):  # noqa: N802
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query, keep_blank_values=True)
        auth = self.headers.get("Authorization", "")
        accept_profile = self.headers.get("Accept-Profile", "")
        auth_ok = auth == "Bearer " + self.server.token
        entry = {
            "method": "GET",
            "path": self.path,
            "accept_profile": accept_profile,
            "auth_ok": auth_ok,
            "select": query.get("select", [""])[0],
            "order": query.get("order", [""])[0],
        }
        if parsed.path != "/items":
            entry["status"] = 404
            self._log(entry)
            self._json(404, {"code": "PGRST205", "message": "relation not found"})
            return
        if not auth_ok:
            entry["status"] = 401
            self._log(entry)
            self._json(401, {"code": "PGRST301", "message": "JWT invalid"})
            return
        if accept_profile != self.server.profile:
            entry["status"] = 404
            self._log(entry)
            self._json(
                404,
                {
                    "code": "PGRST205",
                    "message": "Could not find the table 'public.items' in the schema cache",
                },
            )
            return
        try:
            limit = int(query.get("limit", ["100"])[0])
            offset = int(query.get("offset", ["0"])[0])
        except ValueError:
            entry["status"] = 400
            self._log(entry)
            self._json(400, {"code": "PGRST103", "message": "invalid limit/offset"})
            return
        if limit < 0 or limit > 1000 or offset < 0:
            entry["status"] = 400
            self._log(entry)
            self._json(400, {"code": "PGRST103", "message": "limit/offset out of range"})
            return
        rows = self.server.rows
        page = rows[offset : offset + limit]
        entry.update({"limit": limit, "offset": offset, "status": 200,
                      "returned": len(page)})
        self._log(entry)
        if page:
            last = offset + len(page) - 1
            content_range = "%d-%d/%d" % (offset, last, len(rows))
        else:
            content_range = "*/%d" % len(rows)
        self._json(200, page, content_range=content_range)

    def log_message(self, *_args):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--rows", required=True, help="JSON array of row objects")
    ap.add_argument("--token", required=True, help="expected bearer token")
    ap.add_argument("--profile", default="public")
    ap.add_argument("--log")
    args = ap.parse_args()
    with open(args.rows, encoding="utf-8") as fh:
        rows = json.load(fh)
    if not isinstance(rows, list):
        raise SystemExit("--rows must be a JSON array")
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.rows = rows
    server.token = args.token
    server.profile = args.profile
    server.log_path = args.log
    import threading
    server.lock = threading.Lock()
    print("postgrest fixture on 127.0.0.1:%d" % args.port, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
