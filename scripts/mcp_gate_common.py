#!/usr/bin/env python3
"""Shared helpers for the MCP E2E gates (p191/p192/p193).

The gates drive the built `moonflux` binary through `scripts/mcp_probe.py`
(an independent stdlib MCP client) or through raw stdlib HTTP/socket calls for
protocol-edge assertions. Everything here is test plumbing; no product logic.
"""
from __future__ import annotations

import http.client
import json
import os
import pathlib
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
EXE = pathlib.Path(
    os.environ.get("MOONFLUX_EXE")
    or (ROOT / "_build" / "native" / "debug" / "build" / "apps" / "moonflux" / "moonflux.exe")
)
PROBE = ROOT / "scripts" / "mcp_probe.py"


class Gate:
    def __init__(self, name: str):
        self.name = name
        self.legs = 0
        print(f"== {name} ==")

    def leg(self, description: str) -> None:
        self.legs += 1
        print(f"  leg {self.legs}: {description}")

    def ok(self, condition: bool, message: str) -> None:
        if not condition:
            raise AssertionError(message)

    def eq(self, actual, expected, message: str) -> None:
        if actual != expected:
            raise AssertionError(f"{message}: got {actual!r}, expected {expected!r}")

    def finish(self) -> None:
        print(f"PASS: {self.name} ({self.legs} legs)")


def run(cmd, *, timeout=60, env=None, check=True):
    p = subprocess.run(
        [str(c) for c in cmd], capture_output=True, text=True, timeout=timeout, env=env
    )
    if check and p.returncode != 0:
        raise AssertionError(
            f"command failed ({p.returncode}): {' '.join(map(str, cmd))}\n"
            f"stdout:\n{p.stdout[-4000:]}\nstderr:\n{p.stderr[-4000:]}"
        )
    return p


def stdio_cmd(exe, data_dir, flags=()):
    return shlex.join(
        [str(exe), "mcp", "serve", "--stdio", "--data-dir", str(data_dir), *flags]
    )


def probe_stdio(exe, data_dir, requests, *, flags=(), mode="modern", discover=False,
                fail_on_error=False, timeout=15):
    cmd = [sys.executable, str(PROBE), "stdio", "--cmd", stdio_cmd(exe, data_dir, flags)]
    if mode != "modern":
        cmd += ["--legacy"]
        if mode != "legacy":
            cmd += [mode]
    if discover:
        cmd.append("--discover")
    if fail_on_error:
        cmd.append("--fail-on-error")
    cmd += ["--timeout", str(timeout)]
    for request in requests:
        cmd += ["--json", json.dumps(request)]
    p = run(cmd, timeout=timeout * max(3, len(requests) + 3), check=False)
    if p.returncode != 0:
        raise AssertionError(
            f"mcp_probe stdio failed ({p.returncode})\nstdout:\n{p.stdout[-4000:]}\n"
            f"stderr:\n{p.stderr[-4000:]}"
        )
    return [json.loads(line) for line in p.stdout.splitlines() if line.strip()]


def probe_http(url, requests, *, token=None, mode="modern", discover=False,
               fail_on_error=False, timeout=15, extra_args=()):
    cmd = [sys.executable, str(PROBE), "http", "--url", url]
    if token is not None:
        cmd += ["--token", token]
    if mode != "modern":
        cmd += ["--legacy"]
        if mode != "legacy":
            cmd += [mode]
    if discover:
        cmd.append("--discover")
    if fail_on_error:
        cmd.append("--fail-on-error")
    cmd += ["--timeout", str(timeout), *extra_args]
    for request in requests:
        cmd += ["--json", json.dumps(request)]
    p = run(cmd, timeout=timeout * max(3, len(requests) + 3), check=False)
    return p


def probe_http_ok(url, requests, **kwargs):
    p = probe_http(url, requests, **kwargs)
    if p.returncode != 0:
        raise AssertionError(
            f"mcp_probe http failed ({p.returncode})\nstdout:\n{p.stdout[-4000:]}\n"
            f"stderr:\n{p.stderr[-4000:]}"
        )
    return [json.loads(line) for line in p.stdout.splitlines() if line.strip()]


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    """A managed moonflux server subprocess with a stderr log."""

    def __init__(self, args, *, log_path, ready_text="listening on"):
        self.args = [str(a) for a in args]
        self.log_path = str(log_path)
        self.ready_text = ready_text
        self.proc = None
        self._log = None

    def __enter__(self):
        self._log = open(self.log_path, "w", encoding="utf-8")
        self.proc = subprocess.Popen(
            self.args,
            stdout=subprocess.DEVNULL,
            stderr=self._log,
            text=True,
        )
        deadline = time.time() + 8
        while time.time() < deadline:
            if self.proc.poll() is not None:
                self._log.flush()
                raise AssertionError(
                    f"server exited early ({self.proc.returncode}): {' '.join(self.args)}\n"
                    f"stderr:\n{pathlib.Path(self.log_path).read_text(errors='replace')[-4000:]}"
                )
            if pathlib.Path(self.log_path).exists():
                text = pathlib.Path(self.log_path).read_text(errors="replace")
                if self.ready_text in text:
                    time.sleep(0.05)
                    return self
            time.sleep(0.03)
        raise AssertionError(
            f"server not ready within 8s: {' '.join(self.args)}\n"
            f"stderr:\n{pathlib.Path(self.log_path).read_text(errors='replace')[-4000:]}"
        )

    def __exit__(self, exc_type, exc, tb):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=2)
        if self._log is not None:
            self._log.close()
        return False

    def log(self) -> str:
        return pathlib.Path(self.log_path).read_text(errors="replace")


def http_request(port, method="POST", path="/mcp", headers=None, body=None,
                 timeout=5, host="127.0.0.1"):
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        r = conn.getresponse()
        data = r.read()
        hdrs = {}
        for k, v in r.getheaders():
            hdrs.setdefault(k.lower(), []).append(v)
        return r.status, hdrs, data
    finally:
        conn.close()


def modern_body(version="2026-07-28"):
    return {
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name": "mcp-gate", "version": "0.1"},
    }


def modern_request(req_id, method, params=None, version="2026-07-28", name=None):
    params = dict(params or {})
    params.setdefault("_meta", modern_body(version))
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}


def raw_modern_headers(version="2026-07-28", method="tools/list", name=None):
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": version,
        "Mcp-Method": method,
    }
    if name is not None:
        headers["Mcp-Name"] = name
    return headers


def mkdtemp(prefix="mcp-gate-"):
    return pathlib.Path(tempfile.mkdtemp(prefix=prefix))


def write_auth(data_dir, credentials, tenants=None):
    doc = {"credentials": credentials}
    if tenants is not None:
        doc["tenants"] = tenants
    (pathlib.Path(data_dir) / "auth.json").write_text(json.dumps(doc))


def result_payload(response):
    """Return structuredContent of a tool call response (asserts isError=false)."""
    result = response.get("result")
    if result is None:
        raise AssertionError(f"expected a result, got: {json.dumps(response)[:500]}")
    if result.get("isError"):
        raise AssertionError(f"tool call returned isError: {json.dumps(result)[:1000]}")
    return result.get("structuredContent")


def tool_call_error(response):
    """Return the stable error object of a tool isError result."""
    result = response.get("result")
    if result is None:
        raise AssertionError(f"expected a result, got: {json.dumps(response)[:500]}")
    if not result.get("isError"):
        raise AssertionError(f"expected tool error, got: {json.dumps(result)[:800]}")
    return result.get("structuredContent", {}).get("error", {})
