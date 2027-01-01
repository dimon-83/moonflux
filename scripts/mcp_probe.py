#!/usr/bin/env python3
"""Standard-library-only MCP client probe for moonflux MCP E2E gates and debugging.

Independent client (no MCP SDK) for 2026-07-28 modern (stateless, per-request _meta)
and 2025-* legacy; responses print as canonical JSON lines preserving id.

Usage:
  mcp_probe.py stdio --cmd "<server command line>" [--modern|--legacy [VERSION]] [--json REQUEST]...
      [--discover] [--raw] [--fail-on-error] [--timeout SECONDS] [--verbose]
  mcp_probe.py http --url http://127.0.0.1:PORT/mcp [--modern|--legacy [VERSION]] [--token TOKEN]
      [--header 'Name: value']... [--json REQUEST]... [--discover] [--raw] [--fail-on-error]
      [--allow-http-error] [--timeout SECONDS]
  mcp_probe.py --selftest

Default modern 2026-07-28; --legacy uses initialize (default 2025-11-25; also 2025-06-18,
2025-03-26). Each --json is one JSON-RPC message: jsonrpc=2.0 is ensured, an id is
preserved, no id means notification (sent, not awaited, nothing printed). Modern requests
with id get missing params._meta keys stamped (protocolVersion, clientCapabilities,
clientInfo; explicit keys win). --discover sends server/discover or initialize first and
prints it, then continues with --json. --raw prints the raw HTTP body (SSE: up to the final
response) or stdio line. --fail-on-error exits 1 on a printed JSON-RPC error or
result.isError=true; otherwise errors print but exit 0 when the conversation worked.
Exit: 0 ok, 1 transport/protocol/HTTP error or --fail-on-error, 2 usage.

stdio drains stderr (forwarded with "[server stderr] " only with --verbose/--stderr,
dumped on failure), skips interleaved notifications, times out per request (10s default),
closes stdin then SIGTERM -> SIGKILL. http POSTs each message (Accept: application/json,
text/event-stream), adds MCP-Protocol-Version/Mcp-Method/Mcp-Name (=?base64?...?= when
needed), runs legacy initialize sessions (Mcp-Session-Id + negotiated version on later
requests), and accepts JSON or SSE. --token adds Bearer auth; --header repeats (later
wins); precedence defaults < --header < --token < automatic headers. Non-2xx prints
status + body to stderr and exits 1; --allow-http-error prints the body to stdout and
continues. http/https only, no URL credentials, no gzip.
"""

from __future__ import annotations

import argparse, base64, http.client, json, os, queue, re, shlex, ssl, subprocess, sys, threading, time
from urllib.parse import urlsplit

MODERN_VERSION, LEGACY_VERSIONS = "2026-07-28", ("2025-11-25", "2025-06-18", "2025-03-26")
HANDSHAKE_ID, CLIENT_NAME, CLIENT_VERSION = "mcp-probe", "moonflux-mcp-probe", "1.0.0"
META_PROTOCOL, META_CAPABILITIES, META_INFO = (
    "io.modelcontextprotocol/protocolVersion", "io.modelcontextprotocol/clientCapabilities", "io.modelcontextprotocol/clientInfo")
NAME_PARAMS = {"tools/call": "name", "prompts/get": "name", "resources/read": "uri"}
DEFAULT_TIMEOUT, SHUTDOWN_GRACE, STDERR_PREFIX = 10.0, 2.0, "[server stderr] "
B64_SENTINEL_RE = re.compile(r"^=\?base64\?(?P<payload>.*)\?=$")
HEADER_SAFE_RE = re.compile(r"^[\x20-\x7E]*$")
HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")

class UsageError(Exception):
    """Bad CLI input (exit 2)."""

class ProbeError(Exception):
    """Transport or protocol failure (exit 1)."""

# --- output

def canonical_json(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
def wout(data: bytes):
    sys.stdout.buffer.write(data)
    sys.stdout.buffer.flush()
def emit_json(obj): wout((canonical_json(obj) + "\n").encode("utf-8"))
def emit_raw(data: bytes):
    if data and not data.endswith(b"\n"): data += b"\n"
    if data: wout(data)
def eprint(text):
    sys.stderr.buffer.write((text if text.endswith("\n") else text + "\n").encode("utf-8", "replace"))
    sys.stderr.buffer.flush()
def emit_response(response, raw, raw_mode): emit_raw(raw) if raw_mode else emit_json(response)

# --- headers and routing

def check_header_value(name, value):
    if any((ord(c) < 0x20 and c != "\t") or ord(c) > 0x7E for c in value):
        raise UsageError(f"{name} value must be printable ASCII (got {value!r})")
def set_header(headers, name, value):
    for key in [k for k in headers if k.lower() == name.lower()]: del headers[key]
    headers[name] = value
def parse_custom_header(text):
    name, sep, value = text.partition(":")
    name, value = name.strip(), value.strip()
    if not sep or not HEADER_NAME_RE.fullmatch(name): raise UsageError(f"--header must be 'Name: value' (got {text!r})")
    check_header_value(name, value)
    return name, value
def build_base_headers(token, custom_headers):
    headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "User-Agent": f"{CLIENT_NAME}/{CLIENT_VERSION}"}
    for name, value in custom_headers: set_header(headers, name, value)
    if token is not None:
        check_header_value("Authorization", f"Bearer {token}")
        set_header(headers, "Authorization", f"Bearer {token}")
    return headers
def encode_header_value(value):
    """The spec's =?base64?...?= encoding for Mcp-Name / Mcp-Param-*."""
    if HEADER_SAFE_RE.fullmatch(value) and value == value.strip() and not B64_SENTINEL_RE.fullmatch(value): return value
    return "=?base64?" + base64.b64encode(value.encode("utf-8")).decode("ascii") + "?="
def modern_routing_headers(message, chosen_version):
    method, params = message["method"], message.get("params") or {}
    meta = params.get("_meta") if isinstance(params, dict) else None
    version = meta[META_PROTOCOL] if isinstance(meta, dict) and isinstance(meta.get(META_PROTOCOL), str) else chosen_version
    headers = {"MCP-Protocol-Version": version, "Mcp-Method": method}
    key = NAME_PARAMS.get(method)
    if key and isinstance(params, dict) and isinstance(params.get(key), str): headers["Mcp-Name"] = encode_header_value(params[key])
    return headers

# --- requests and responses

def id_key(value): return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
def has_id(message): return "id" in message

def load_requests(payloads):
    requests = []
    for index, text in enumerate(payloads, 1):
        try: message = json.loads(text)
        except json.JSONDecodeError as exc: raise UsageError(f"--json #{index} is not valid JSON: {exc}") from exc
        if not isinstance(message, dict) or not isinstance(message.get("method"), str) or not message["method"]:
            raise UsageError(f"--json #{index} must be an object with a non-empty string 'method'")
        if "id" in message and not (message["id"] is None or (
            isinstance(message["id"], (str, int, float)) and not isinstance(message["id"], bool)
        )):
            raise UsageError(f"--json #{index} id must be a string, number, or null")
        if message.get("params") is not None and not isinstance(message["params"], dict):
            raise UsageError(f"--json #{index} params must be a JSON object")
        requests.append(message)
    return requests

def prepare_request(message, mode, version):
    """Ensure jsonrpc=2.0; modern requests get missing params._meta keys stamped."""
    message["jsonrpc"] = "2.0"
    if mode != "modern" or not has_id(message): return message
    params = message.get("params")
    if params is None: params = message["params"] = {}
    if not isinstance(params, dict): raise UsageError("modern request params must be a JSON object")
    meta = params.get("_meta")
    if meta is None: meta = params["_meta"] = {}
    if not isinstance(meta, dict): raise UsageError("params._meta must be a JSON object")
    meta.setdefault(META_PROTOCOL, version)
    meta.setdefault(META_CAPABILITIES, {})
    meta.setdefault(META_INFO, {"name": CLIENT_NAME, "version": CLIENT_VERSION})
    if not isinstance(meta[META_PROTOCOL], str) or not meta[META_PROTOCOL]: raise UsageError(f"params._meta[{META_PROTOCOL!r}] must be a non-empty string")
    return message
def initialize_request(version, request_id):
    return {"jsonrpc": "2.0", "id": request_id, "method": "initialize",
            "params": {"protocolVersion": version, "capabilities": {},
                       "clientInfo": {"name": CLIENT_NAME, "version": CLIENT_VERSION}}}
def validate_response(response, expected_id):
    if not isinstance(response, dict) or response.get("jsonrpc") != "2.0" or "method" in response:
        return "not a JSON-RPC 2.0 response object"
    if ("result" in response) == ("error" in response):
        return "response must carry exactly one of 'result' or 'error'"
    if "id" not in response or id_key(response["id"]) != id_key(expected_id):
        return f"response id does not match request id {expected_id!r}"
    return None
def is_error_response(response):
    if not isinstance(response, dict):
        return False
    return (response.get("jsonrpc") == "2.0" and "error" in response) or (
        isinstance(response.get("result"), dict) and response["result"].get("isError") is True)

# --- SSE

class SSEParser:
    """Incremental text/event-stream parser for JSON-RPC messages."""
    def __init__(self): self._reset()
    def _reset(self): self.event, self.data, self.event_id = None, [], None
    def _dispatch(self):
        if not self.data:
            self._reset(); return None
        event = {"event": self.event or "message", "data": "\n".join(self.data), "id": self.event_id}
        self._reset(); return event
    def feed_line(self, line):
        line = line.rstrip("\r\n")
        if line == "": return self._dispatch()
        if not line.startswith(":"):
            field, sep, value = line.partition(":")
            if sep and value.startswith(" "): value = value[1:]
            if field == "event": self.event = value
            elif field == "data": self.data.append(value)
            elif field == "id": self.event_id = value
        return None
    def flush(self):
        """Dispatch a pending event at EOF (some servers omit the final blank line)."""
        return self._dispatch() if self.data else None
def sse_event_to_response(event, expected_id):
    data = event.get("data", "")
    if not data.strip():
        return None, None
    try:
        message = json.loads(data)
    except json.JSONDecodeError as exc:
        return None, f"SSE event data is not valid JSON: {exc}"
    if not isinstance(message, dict):
        return None, "SSE event data is not a JSON-RPC object"
    if "method" in message:
        return None, None  # notification or server request: skip while waiting
    error = validate_response(message, expected_id)
    return (None, error) if error else (message, None)

# --- stdio transport

class StdioSession:
    def __init__(self, argv, verbose):
        self.verbose, self.stderr_lines = verbose, []
        self._err_lock, self._lines = threading.Lock(), queue.Queue()
        try: self.proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        except OSError as exc: raise ProbeError(f"failed to start server command: {exc}") from exc
        self._threads = [threading.Thread(target=t, daemon=True) for t in (self._pump_out, self._pump_err)]
        for thread in self._threads: thread.start()

    def _pump_out(self):
        try:
            while raw := self.proc.stdout.readline(): self._lines.put(raw)
        except (OSError, ValueError): pass
        finally: self._lines.put(None)

    def _pump_err(self):
        try:
            while raw := self.proc.stderr.readline():
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                with self._err_lock: self.stderr_lines.append(line)
                if self.verbose: eprint(STDERR_PREFIX + line)
        except (OSError, ValueError): pass

    def send(self, message):
        try:
            self.proc.stdin.write((canonical_json(message) + "\n").encode("utf-8"))
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError, ValueError) as exc:
            raise ProbeError(f"failed to write to server stdin (exit status {self.proc.poll()}): {exc}") from exc

    def read_response(self, expected_id, timeout, raw_mode):
        deadline, label = time.monotonic() + timeout, repr(expected_id)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0: raise ProbeError(f"timed out after {timeout:g}s waiting for response id {label}")
            try: raw = self._lines.get(timeout=remaining)
            except queue.Empty: raise ProbeError(f"timed out after {timeout:g}s waiting for response id {label}") from None
            if raw is None: raise ProbeError(f"server closed stdout before responding to id {label} (exit status {self.proc.poll()})")
            if not raw.strip(): continue
            try:
                text = raw.decode("utf-8"); message = json.loads(text)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raw_mode and emit_raw(raw)
                raise ProbeError(f"server wrote non-JSON-RPC text to stdout: {exc}") from exc
            if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or (
                "method" in message and (not isinstance(message["method"], str) or not message["method"])
            ):
                raw_mode and emit_raw(raw)
                raise ProbeError("server stdout line is not a JSON-RPC 2.0 message")
            if "method" in message: continue
            error = validate_response(message, expected_id)
            if error is not None:
                raw_mode and emit_raw(raw)
                raise ProbeError(f"{error} (raw line: {text.strip()[:200]})")
            return message, raw

    def shutdown(self):
        try: self.proc.stdin.close()
        except (BrokenPipeError, OSError, ValueError): pass
        try: self.proc.wait(timeout=SHUTDOWN_GRACE)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            try: self.proc.wait(timeout=SHUTDOWN_GRACE)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                try: self.proc.wait(timeout=SHUTDOWN_GRACE)
                except subprocess.TimeoutExpired: pass
        for thread in self._threads: thread.join(timeout=1.0)
        for stream in (self.proc.stdout, self.proc.stderr):
            try: stream.close()
            except OSError: pass

    def dump_stderr(self):
        with self._err_lock: lines = list(self.stderr_lines)
        for line in lines: eprint(STDERR_PREFIX + line)

def run_stdio(argv, requests, *, mode, version, timeout, raw, fail_on_error, discover, verbose):
    prepared = [prepare_request(request, mode, version) for request in requests]
    session, saw_error, failed = StdioSession(argv, verbose), False, False

    def take(request):
        session.send(request)
        if not has_id(request): return None
        response, raw_line = session.read_response(request["id"], timeout, raw)
        emit_response(response, raw_line, raw)
        return response

    try:
        if mode == "legacy":
            session.send(initialize_request(version, HANDSHAKE_ID))
            init_response, init_raw = session.read_response(HANDSHAKE_ID, timeout, raw)
            if discover:
                emit_response(init_response, init_raw, raw)
                saw_error |= is_error_response(init_response)
            if is_error_response(init_response):
                if requests: raise ProbeError("legacy initialize failed; not sending further requests")
            else:
                session.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
                for request in prepared:
                    response = take(request)
                    saw_error |= response is not None and is_error_response(response)
        else:
            if discover:
                response = take(prepare_request({"jsonrpc": "2.0", "id": HANDSHAKE_ID, "method": "server/discover"}, "modern", version))
                saw_error |= response is not None and is_error_response(response)
            for request in prepared:
                response = take(request)
                saw_error |= response is not None and is_error_response(response)
    except BaseException:
        failed = True; raise
    finally:
        session.shutdown()
        if failed and not verbose: session.dump_stderr()
    return 1 if (fail_on_error and saw_error) else 0

# --- HTTP transport

class HttpReply:
    def __init__(self, status, reason, headers, raw, response=None, error=None):
        self.status, self.reason, self.headers, self.raw = status, reason, headers, raw
        self.response, self.error = response, error

def parse_target(url):
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise UsageError("--url must be http:// or https:// with a host")
    if parts.username is not None or parts.password is not None:
        raise UsageError("--url must not contain embedded credentials; use --token or --header")
    try: port = parts.port
    except ValueError as exc: raise UsageError(f"invalid --url port: {exc}") from exc
    return parts.scheme, parts.hostname, port, (parts.path or "/") + (("?" + parts.query) if parts.query else "")
def arm_timeout(connection, deadline, timeout):
    remaining = deadline - time.monotonic()
    if remaining <= 0: raise ProbeError(f"timed out after {timeout:g}s")
    if connection.sock is not None:
        try: connection.sock.settimeout(remaining)
        except OSError: pass
def read_raw_body(response, raw, connection, deadline, timeout):
    while True:
        arm_timeout(connection, deadline, timeout)
        try: chunk = response.read(65536)
        except (OSError, http.client.HTTPException) as exc: raise ProbeError(f"HTTP read failed: {exc}") from exc
        if not chunk: return
        raw.extend(chunk)
def parse_jsonrpc_body(raw, expected_id):
    try: message = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc: return None, f"response body is not valid JSON: {exc}"
    if not isinstance(message, dict): return None, "response body is not a JSON-RPC object"
    error = validate_response(message, expected_id)
    return (None, error) if error else (message, None)
def read_sse_response(response, raw, connection, deadline, timeout, expected_id):
    parser = SSEParser()
    while True:
        try:
            arm_timeout(connection, deadline, timeout)
            line = response.readline()
        except ProbeError as exc:
            return None, str(exc)
        except (OSError, http.client.HTTPException) as exc:
            return None, f"HTTP SSE read failed: {exc}"
        if not line:
            pending = parser.flush()
            if pending is not None:
                message, error = sse_event_to_response(pending, expected_id)
                if message is not None or error is not None: return message, error
            return None, f"SSE stream ended before a JSON-RPC response for id {expected_id!r}"
        raw.extend(line)
        try: text = line.decode("utf-8")
        except UnicodeDecodeError as exc: return None, f"SSE stream is not valid UTF-8: {exc}"
        event = parser.feed_line(text)
        if event is not None:
            message, error = sse_event_to_response(event, expected_id)
            if message is not None or error is not None: return message, error
def http_exchange(target, message, headers, timeout, expect_response):
    scheme, host, port, path = target
    deadline = time.monotonic() + timeout
    if scheme == "https":
        connection = http.client.HTTPSConnection(host, port, timeout=timeout, context=ssl.create_default_context())
    else:
        connection = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        try:
            connection.request("POST", path, body=canonical_json(message).encode("utf-8"), headers=headers)
            response = connection.getresponse()
        except (OSError, http.client.HTTPException) as exc: raise ProbeError(f"HTTP request failed: {exc}") from exc
        reply_headers = {name.lower(): value for name, value in response.getheaders()}
        content_type = (reply_headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        raw = bytearray()
        if not (200 <= response.status < 300) or not expect_response:
            read_raw_body(response, raw, connection, deadline, timeout)
            return HttpReply(response.status, response.reason, reply_headers, bytes(raw))
        if content_type == "text/event-stream":
            parsed, error = read_sse_response(response, raw, connection, deadline, timeout, message.get("id"))
        else:
            read_raw_body(response, raw, connection, deadline, timeout)
            if not bytes(raw).strip(): parsed, error = None, f"empty HTTP response body for request id {message.get('id')!r}"
            else: parsed, error = parse_jsonrpc_body(bytes(raw), message.get("id"))
        return HttpReply(response.status, response.reason, reply_headers, bytes(raw), response=parsed, error=error)
    finally:
        connection.close()
def emit_unchecked_body(raw, raw_mode):
    """Print a non-2xx / notification body; return True if it is a JSON-RPC error."""
    try: obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError): obj = None
    obj = obj if isinstance(obj, dict) else None
    emit_raw(raw) if raw_mode or obj is None else emit_json(obj)
    return obj is not None and is_error_response(obj)
def run_http(url, requests, *, mode, version, token, custom_headers, timeout, raw,
             fail_on_error, allow_http_error, discover):
    target = parse_target(url)
    base_headers = build_base_headers(token, custom_headers)
    prepared = [prepare_request(request, mode, version) for request in requests]
    session_id, protocol_header, saw_error = None, None, False

    def handle(reply, expect_response, print_response):
        nonlocal saw_error
        if not (200 <= reply.status < 300):
            line = f"HTTP {reply.status} {reply.reason}".rstrip()
            if not allow_http_error:
                body = reply.raw.decode("utf-8", "replace")
                raise ProbeError(f"{line}: {body}" if body else line)
            eprint(f"mcp_probe: {line} (allowed)")
            saw_error |= bool(reply.raw.strip()) and emit_unchecked_body(reply.raw, raw)
            return None
        if not expect_response:
            saw_error |= bool(reply.raw.strip()) and emit_unchecked_body(reply.raw, raw)
            return None
        if reply.error is not None:
            if raw: emit_raw(reply.raw)
            raise ProbeError(reply.error)
        if print_response: emit_response(reply.response, reply.raw, raw)
        saw_error |= is_error_response(reply.response)
        return reply.response

    def post(message, expect_response, print_response=False):
        headers = dict(base_headers)
        if mode == "modern":
            for name, value in modern_routing_headers(message, version).items():
                set_header(headers, name, value)
        else:
            if session_id: set_header(headers, "Mcp-Session-Id", session_id)
            if protocol_header: set_header(headers, "MCP-Protocol-Version", protocol_header)
        reply = http_exchange(target, message, headers, timeout, expect_response)
        return reply, handle(reply, expect_response, print_response)

    if mode == "legacy":
        init_reply, init_response = post(initialize_request(version, HANDSHAKE_ID), True, discover)
        returned_session = init_reply.headers.get("mcp-session-id")
        if returned_session is not None:
            if not re.fullmatch(r"[\x21-\x7E]+", returned_session): raise ProbeError("server returned an invalid Mcp-Session-Id header")
            session_id = returned_session
        if init_response is None or is_error_response(init_response):
            if requests: raise ProbeError("legacy initialize failed; not sending further requests")
        else:
            result = init_response.get("result")
            negotiated = result.get("protocolVersion") if isinstance(result, dict) else None
            protocol_header = negotiated if isinstance(negotiated, str) and re.fullmatch(r"[A-Za-z0-9._-]+", negotiated) else version
            note_headers = dict(base_headers)
            if session_id: set_header(note_headers, "Mcp-Session-Id", session_id)
            set_header(note_headers, "MCP-Protocol-Version", protocol_header)
            handle(http_exchange(target, {"jsonrpc": "2.0", "method": "notifications/initialized"}, note_headers, timeout, False), False, False)
            for request in prepared: post(request, has_id(request), True)
    else:
        if discover:
            post(prepare_request({"jsonrpc": "2.0", "id": HANDSHAKE_ID, "method": "server/discover"}, "modern", version), True, True)
        for request in prepared: post(request, has_id(request), True)
    return 1 if (fail_on_error and saw_error) else 0

# --- command line

def positive_float(text):
    try: value = float(text)
    except ValueError as exc: raise argparse.ArgumentTypeError(f"not a number: {text!r}") from exc
    if not value > 0 or value == float("inf"):
        raise argparse.ArgumentTypeError(f"must be a finite positive number: {text!r}")
    return value
def add_common_options(parser):
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--modern", action="store_true", help=f"modern stateless protocol {MODERN_VERSION} (the default)")
    mode.add_argument("--legacy", nargs="?", const="2025-11-25", choices=LEGACY_VERSIONS, metavar="VERSION",
                      help="legacy initialize handshake (default 2025-11-25)")
    parser.add_argument("--json", dest="json_requests", action="append", default=[], metavar="REQUEST",
                        help="JSON-RPC message object (repeatable); without id it is a notification")
    parser.add_argument("--discover", action="store_true", help="send server/discover (modern) or initialize (legacy) and print its response")
    parser.add_argument("--raw", action="store_true", help="print the raw HTTP body/stdio line instead of canonical JSON")
    parser.add_argument("--fail-on-error", action="store_true", help="exit 1 if a printed response is a JSON-RPC error or has result.isError=true")
    parser.add_argument("--timeout", type=positive_float, default=DEFAULT_TIMEOUT, metavar="SECONDS", help="per-request timeout in seconds (default 10)")
def build_parser():
    parser = argparse.ArgumentParser(
        prog="mcp_probe.py", formatter_class=argparse.RawDescriptionHelpFormatter,
        description="Standard-library MCP client probe (modern 2026-07-28 and legacy handshake versions).",
        epilog="Examples:\n  mcp_probe.py stdio --cmd 'moonflux mcp serve --stdio' --legacy --discover\n"
               "  mcp_probe.py http --url http://127.0.0.1:8765/mcp --token T --json '{\"id\":1,\"method\":\"tools/list\"}'\n"
               "  mcp_probe.py --selftest")
    parser.add_argument("--selftest", action="store_true", help="run the built-in self-test and exit")
    sub = parser.add_subparsers(dest="transport", metavar="{stdio,http}")
    stdio = sub.add_parser("stdio", help="spawn a server and speak newline-delimited JSON-RPC over stdio")
    stdio.add_argument("--cmd", required=True, metavar="COMMAND", help="server command line (split with shlex; no shell)")
    stdio.add_argument("--verbose", "--stderr", dest="verbose", action="store_true",
                       help="forward server stderr with a prefix (always drained; default on failure)")
    add_common_options(stdio)
    http = sub.add_parser("http", help="POST each message to a Streamable HTTP endpoint")
    http.add_argument("--url", required=True, metavar="URL", help="MCP endpoint, e.g. http://127.0.0.1:PORT/mcp")
    http.add_argument("--token", metavar="TOKEN", help="send Authorization: Bearer TOKEN")
    http.add_argument("--header", dest="headers", action="append", default=[], metavar="'Name: value'", help="extra HTTP header (repeatable; later wins)")
    http.add_argument("--allow-http-error", action="store_true", help="on non-2xx HTTP status print the body to stdout and continue instead of failing")
    add_common_options(http)
    return parser

# --- self-test

def run_selftest():
    """Exercise header/base64/SSE helpers and stdio framing with a fake server."""
    checks = 0
    def check(condition, message):
        nonlocal checks
        checks += 1
        if not condition: raise AssertionError(message)
    for value, encoded in (("us-west1", "us-west1"), ("Hello, 世界", "=?base64?SGVsbG8sIOS4lueVjA==?="),
                           (" padded ", "=?base64?IHBhZGRlZCA=?="), ("line1\nline2", "=?base64?bGluZTEKbGluZTI=?="),
                           ("=?base64?literal?=", "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?=")):
        check(encode_header_value(value) == encoded, f"header encoding mismatch for {value!r}")
    message = prepare_request({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                               "params": {"name": "工具/读", "_meta": {"custom": True}}}, "modern", MODERN_VERSION)
    meta, headers = message["params"]["_meta"], modern_routing_headers(message, MODERN_VERSION)
    check(meta["custom"] is True and meta[META_PROTOCOL] == MODERN_VERSION and meta[META_CAPABILITIES] == {} and meta[META_INFO]["name"] == CLIENT_NAME, "modern _meta stamping/merge wrong")
    check(headers["Mcp-Method"] == "tools/call" and headers["Mcp-Name"] == encode_header_value("工具/读"), "routing headers wrong")
    explicit = prepare_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {"_meta": {META_PROTOCOL: "2026-07-28"}}}, "modern", MODERN_VERSION)
    check(modern_routing_headers(explicit, "1999-01-01")["MCP-Protocol-Version"] == "2026-07-28", "explicit version lost")
    legacy_message = prepare_request({"id": 3, "method": "tools/list"}, "legacy", "2025-11-25")
    check("params" not in legacy_message and legacy_message["jsonrpc"] == "2.0", "legacy request was mutated")
    parser, events = SSEParser(), []
    for line in (": keepalive\r\n", "id: 1\r\n", "data:\r\n", "\r\n", "event: message\r\n",
                 'data: {"jsonrpc":"2.0","method":"notifications/progress"}\r\n', "\r\n", "event: message\r\n",
                 'data: {"jsonrpc":"2.0",\r\n', 'data: "id":7,"result":{"resultType":"complete"}}\r\n', "\r\n"):
        event = parser.feed_line(line)
        if event is not None: events.append(event)
    response, error = sse_event_to_response(events[2], 7)
    check(len(events) == 3 and events[0]["data"] == "" and json.loads(events[1]["data"])["method"] == "notifications/progress" and error is None and response["result"]["resultType"] == "complete", "SSE multi-event parsing wrong")
    fake_stdio = r'''
import json, sys
def send(obj): print(json.dumps(obj), flush=True)
print("fake stdio started", file=sys.stderr, flush=True)
for line in sys.stdin:
    msg = json.loads(line); method, rid = msg.get("method"), msg.get("id")
    if rid is None: continue
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": msg["params"]["protocolVersion"], "capabilities": {"tools": {}}, "serverInfo": {"name": "fake-stdio", "version": "0"}}})
    elif method == "server/discover":
        send({"jsonrpc": "2.0", "id": rid, "result": {"resultType": "complete", "supportedVersions": ["2026-07-28"], "capabilities": {}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": "interleaved"}})
        send({"jsonrpc": "2.0", "id": rid, "result": {"resultType": "complete", "tools": [{"name": "echo", "inputSchema": {}}], "_probeMeta": msg.get("params", {}).get("_meta", {})}})
'''
    def run_probe(arguments):
        return subprocess.run([sys.executable, os.path.abspath(__file__)] + list(arguments), capture_output=True, text=True, encoding="utf-8", timeout=20)
    command = shlex.join([sys.executable, "-c", fake_stdio])
    legacy = run_probe(["stdio", "--cmd", command, "--legacy", "--discover", "--verbose", "--json", '{"id":1,"method":"tools/list"}'])
    check(legacy.returncode == 0, f"legacy stdio probe failed: {legacy.stderr}")
    legacy_lines = [json.loads(line) for line in legacy.stdout.splitlines()]
    check([line["id"] for line in legacy_lines] == ["mcp-probe", 1] and legacy_lines[0]["result"]["protocolVersion"] == "2025-11-25" and legacy_lines[1]["result"]["tools"][0]["name"] == "echo", "legacy stdio framing wrong")
    check(STDERR_PREFIX in legacy.stderr, "verbose did not forward stderr with a prefix")
    modern = run_probe(["stdio", "--cmd", command, "--modern", "--discover", "--json", '{"id":"m1","method":"tools/list"}'])
    check(modern.returncode == 0, f"modern stdio probe failed: {modern.stderr}")
    modern_lines = [json.loads(line) for line in modern.stdout.splitlines()]
    modern_meta = modern_lines[1]["result"]["_probeMeta"]
    check([line["id"] for line in modern_lines] == ["mcp-probe", "m1"] and modern_meta.get(META_PROTOCOL) == MODERN_VERSION and modern_meta.get(META_CAPABILITIES) == {} and modern.stderr == "", "modern stdio framing/stderr wrong")
    print(f"mcp_probe selftest: ok ({checks} checks)")
    return 0

def main(argv=None):
    parser = build_parser(); args = parser.parse_args(argv)
    if args.selftest:
        try: return run_selftest()
        except Exception as exc: eprint(f"mcp_probe: selftest failed: {exc}"); return 1
    if args.transport is None: parser.print_help(); return 2
    if not args.json_requests and not args.discover: eprint("mcp_probe: give at least one --json request or --discover"); return 2
    mode, version = ("legacy", args.legacy) if args.legacy is not None else ("modern", MODERN_VERSION)
    try:
        requests = load_requests(args.json_requests)
        if args.transport == "stdio":
            try: argv_cmd = shlex.split(args.cmd)
            except ValueError as exc: raise UsageError(f"cannot split --cmd: {exc}") from exc
            if not argv_cmd: raise UsageError("--cmd is empty")
            return run_stdio(argv_cmd, requests, mode=mode, version=version, timeout=args.timeout,
                             raw=args.raw, fail_on_error=args.fail_on_error, discover=args.discover, verbose=args.verbose)
        return run_http(args.url, requests, mode=mode, version=version, token=args.token,
                        custom_headers=[parse_custom_header(text) for text in args.headers], timeout=args.timeout,
                        raw=args.raw, fail_on_error=args.fail_on_error, allow_http_error=args.allow_http_error, discover=args.discover)
    except UsageError as exc:
        eprint(f"mcp_probe: {exc}"); return 2
    except ProbeError as exc:
        eprint(f"mcp_probe: {exc}"); return 1
    except KeyboardInterrupt:
        eprint("mcp_probe: interrupted"); return 130

if __name__ == "__main__":
    sys.exit(main())
