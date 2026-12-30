#!/usr/bin/env python3
"""A tiny stateful HTTP API fixture for the http_api source gate.

Endpoints:
  POST /oauth/token  form client_credentials -> access_token + expires_in
  POST /api/page     JSON {"page":N} -> {"data":{"items":[...]}} (two pages)
  POST /api/cursor   JSON {"cursor":"..."} -> {"items":[...],"next":"..."}

Each issued token is usable for --token-uses API requests. With the default 1,
the second page of a traversal receives 401, forcing the source to reacquire a
token and retry the same page. The log records only request metadata (never
the client secret or token value).
"""
import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _json(self, status, payload):
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _log(self, entry):
        if not self.server.log_path:
            return
        entry["time"] = time.time()
        with self.server.lock:
            with open(self.server.log_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
                fh.flush()

    def _read_body(self):
        length = int(self.headers.get("Content-Length", "0"))
        return self.rfile.read(length) if length else b""

    def _new_token(self):
        with self.server.lock:
            self.server.token_seq += 1
            token = f"tok-{self.server.token_seq}"
            self.server.tokens[token] = self.server.token_uses
            return token

    def _valid_token(self):
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return False
        token = auth[len("Bearer "):]
        with self.server.lock:
            left = self.server.tokens.get(token, 0)
            if left <= 0:
                return False
            if left == 1:
                del self.server.tokens[token]
            else:
                self.server.tokens[token] = left - 1
            return True

    def do_POST(self):  # noqa: N802
        body = self._read_body()
        ctype = self.headers.get("Content-Type", "")
        entry = {"method": "POST", "path": self.path, "content_type": ctype}
        if self.path == "/oauth/token":
            form = parse_qs(body.decode("utf-8", "replace"))
            good = (
                ctype.startswith("application/x-www-form-urlencoded")
                and form.get("grant_type") == ["client_credentials"]
                and form.get("client_id") == [self.server.client_id]
                and form.get("client_secret") == [self.server.client_secret]
            )
            entry["credentials_ok"] = good
            if not good:
                self._log({**entry, "status": 401})
                self._json(401, {"error": "invalid_client"})
                return
            token = self._new_token()
            self._log({**entry, "status": 200})
            self._json(200, {"access_token": token, "expires_in": 3600})
            return

        if self.path not in ("/api/page", "/api/cursor"):
            self._log({**entry, "status": 404})
            self._json(404, {"error": "not_found"})
            return

        if not ctype.startswith("application/json"):
            self._log({**entry, "status": 415})
            self._json(415, {"error": "content_type"})
            return
        try:
            query = json.loads(body.decode("utf-8")) if body else {}
        except json.JSONDecodeError:
            self._log({**entry, "status": 400})
            self._json(400, {"error": "bad_json"})
            return

        if self.path == "/api/page":
            entry["page"] = query.get("page")
        else:
            entry["cursor"] = query.get("cursor")

        if not self._valid_token():
            entry["auth_ok"] = False
            self._log({**entry, "status": 401})
            self._json(401, {"error": "unauthorized"})
            return
        entry["auth_ok"] = True

        if self.path == "/api/page":
            page = query.get("page")
            if page == 1:
                payload = {"data": {"items": [
                    {"id": "a", "value": 1},
                    {"id": "b", "value": 2},
                ]}}
            elif page == 2:
                payload = {"data": {"items": [{"id": "c", "value": 3}]}}
            elif isinstance(page, int) and page > 2:
                payload = {"data": {"items": []}}
            else:
                self._log({**entry, "status": 400})
                self._json(400, {"error": "bad_page"})
                return
        else:
            cursor = query.get("cursor", "")
            if cursor == "":
                payload = {"items": [
                    {"id": "a", "value": 1},
                    {"id": "b", "value": 2},
                ], "next": "p2"}
            elif cursor == "p2":
                payload = {"items": [{"id": "c", "value": 3}], "next": ""}
            else:
                self._log({**entry, "status": 400})
                self._json(400, {"error": "bad_cursor"})
                return
        self._log({**entry, "status": 200})
        self._json(200, payload)

    def log_message(self, *_args):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--log")
    ap.add_argument("--client-id", default="test-client")
    ap.add_argument("--client-secret", default="test-secret")
    ap.add_argument("--token-uses", type=int, default=1)
    args = ap.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.log_path = args.log
    server.client_id = args.client_id
    server.client_secret = args.client_secret
    server.token_uses = args.token_uses
    server.tokens = {}
    server.token_seq = 0
    server.lock = threading.Lock()
    print(f"http_api fixture on 127.0.0.1:{args.port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
