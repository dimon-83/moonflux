#!/bin/bash
# P193 — MCP Streamable HTTP + static bearer authentication + role/permission
# boundaries + 2026-07-28 header/status contract + legacy sessions.
#
# Proves: loopback/auth startup rules; authenticate-before-serve (401 before
# body/path handling; 403 for role/tenant denials); readonly/rw/root/node/
# tenant behaviour; header-body mismatch (-32020), unsupported version
# (-32022), missing _meta (-32602), unknown method (404 -32601), notification
# 202, GET/DELETE 405, Origin 403, Content-Type/Accept, legacy session, no
# Mcp-Session-Id for modern, slow peer not blocking the loop, HTTP/stdio same
# result, audit auth events without tokens, rate limiting.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export MOONFLUX_ROOT="$ROOT"
export MOONFLUX_EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
python3 - <<'PY'
import json, os, pathlib, socket, subprocess, sys, time
ROOT = pathlib.Path(os.environ["MOONFLUX_ROOT"])
sys.path.insert(0, str(ROOT / "scripts"))
import mcp_gate_common as g

exe = g.EXE
gate = g.Gate("e2e-p193-mcp-http.sh")
tmp = g.mkdtemp("mcp-p193-")

def call(port, body, *, headers=None, method="POST", path="/mcp", version="2026-07-28",
         mcp_method=None, mcp_name=None, include_headers=True):
    h = {}
    if include_headers:
        h.update(g.raw_modern_headers(version=version,
                                      method=mcp_method or body.get("method", "tools/list"),
                                      name=mcp_name))
    if headers:
        h.update(headers)
    return g.http_request(port, method, path, h,
                          json.dumps(body) if not isinstance(body, str) else body)

# 1. loopback without auth: full modern protocol surface
gate.leg("loopback no-auth HTTP: discover/tools/doctor match stdio; 405 GET/DELETE; 404 path; Origin 403; notification 202")
data = tmp / "data"
data.mkdir()
port = g.free_port()
with g.Server([exe, "mcp", "serve", "--listen", f"127.0.0.1:{port}", "--data-dir", data,
               "--allow-write", "--allow-read-data", "--allow-origin", "http://localhost:3000"], log_path=tmp / "s1.log") as srv:
    url = f"http://127.0.0.1:{port}/mcp"
    resp = g.probe_http_ok(url, [
        {"id": 1, "method": "server/discover"},
        {"id": 2, "method": "tools/list"},
        {"id": 3, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
    ])
    gate.eq(resp[0]["result"]["resultType"], "complete", "HTTP discover resultType")
    names = [t["name"] for t in resp[1]["result"]["tools"]]
    gate.eq(len(names), 14, "HTTP tools include read+write+data (14)")
    http_doctor = g.result_payload(resp[2])["data"]
    stdio_doctor = g.result_payload(g.probe_stdio(exe, data, [
        {"id": 9, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
    ], flags=["--allow-write", "--allow-read-data"])[0])["data"]
    gate.eq(http_doctor, stdio_doctor, "HTTP and stdio doctor results agree")
    st, hdrs, body = g.http_request(port, "GET", "/mcp")
    gate.eq(st, 405, "GET /mcp is 405")
    gate.ok("POST" in hdrs.get("allow", []), "405 carries Allow: POST")
    st, hdrs, body = g.http_request(port, "DELETE", "/mcp")
    gate.eq(st, 405, "DELETE /mcp is 405")
    st, hdrs, body = g.http_request(port, "POST", "/other", {"Content-Type": "application/json"}, "{}")
    gate.eq(st, 404, "unknown path is 404")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 4, "method": "tools/list",
                                 "params": {"_meta": g.modern_body()}},
                          headers={"Origin": "http://evil.example"})
    gate.eq(st, 403, "unapproved Origin is 403")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 5, "method": "tools/list",
                                 "params": {"_meta": g.modern_body()}},
                          headers={"Origin": "http://localhost:3000"})
    gate.eq(st, 200, "explicitly allowed Origin passes")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "method": "notifications/initialized"})
    gate.eq(st, 202, "notification POST is 202")
    gate.eq(body, b"", "notification POST has no body")

    # modern protocol errors
    gate.leg("modern HTTP validates _meta/headers/version: 400 -32602/-32020/-32022, 404 -32601, 400 parse, 406 accept, 400 content-type")
    body_list = {"jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {"_meta": g.modern_body()}}
    st, hdrs, body = call(port, body_list, include_headers=False,
                          headers={"Content-Type": "application/json"})
    gate.eq(st, 400, "missing routing headers is 400")
    gate.eq(json.loads(body)["error"]["code"], -32020, "missing headers is -32020")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 11, "method": "tools/list", "params": {}})
    gate.eq(st, 400, "missing _meta is 400")
    gate.eq(json.loads(body)["error"]["code"], -32602, "missing _meta is -32602")
    st, hdrs, body = call(port, body_list, mcp_method="tools/call")
    gate.eq(st, 400, "Mcp-Method mismatch is 400")
    gate.eq(json.loads(body)["error"]["code"], -32020, "Mcp-Method mismatch is -32020")
    st, hdrs, body = call(port, body_list, version="2025-11-25")
    gate.eq(st, 400, "protocol version header/body mismatch is 400")
    gate.eq(json.loads(body)["error"]["code"], -32020, "version mismatch is -32020")
    unsupported = {"jsonrpc": "2.0", "id": 12, "method": "tools/list",
                   "params": {"_meta": g.modern_body("1900-01-01")}}
    st, hdrs, body = call(port, unsupported, version="1900-01-01")
    gate.eq(st, 400, "unsupported version is 400")
    err = json.loads(body)["error"]
    gate.eq(err["code"], -32022, "unsupported version is -32022")
    gate.eq(err["data"]["requested"], "1900-01-01", "unsupported version echoes requested")
    gate.ok("2026-07-28" in err["data"]["supported"], "unsupported version lists supported")
    tool_mismatch = {"jsonrpc": "2.0", "id": 13, "method": "tools/call",
                     "params": {"name": "moonflux_doctor", "arguments": {},
                                "_meta": g.modern_body()}}
    st, hdrs, body = call(port, tool_mismatch, mcp_method="tools/call", mcp_name="moonflux_doctor")
    gate.eq(st, 200, "matching Mcp-Name passes")
    st, hdrs, body = call(port, tool_mismatch, mcp_method="tools/call", mcp_name="moonflux_operator_list")
    gate.eq(st, 400, "Mcp-Name mismatch is 400")
    gate.eq(json.loads(body)["error"]["code"], -32020, "Mcp-Name mismatch is -32020")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 14, "method": "nope/method",
                                 "params": {"_meta": g.modern_body()}}, mcp_method="nope/method")
    gate.eq(st, 404, "unknown method is 404")
    gate.eq(json.loads(body)["error"]["code"], -32601, "unknown method is -32601")
    st, hdrs, body = call(port, "{not json", mcp_method="tools/list")
    gate.eq(st, 400, "bad JSON is 400")
    gate.eq(json.loads(body)["error"]["code"], -32700, "bad JSON is -32700")
    st, hdrs, body = call(port, '[{"jsonrpc":"2.0","id":1,"method":"tools/list"}]',
                          mcp_method="tools/list")
    gate.eq(st, 400, "batch body is 400")
    gate.eq(json.loads(body)["error"]["code"], -32600, "batch body is -32600")
    st, hdrs, body = g.http_request(port, "POST", "/mcp",
                                    {"Content-Type": "text/plain", "Accept": "application/json"},
                                    json.dumps(body_list))
    gate.eq(st, 400, "wrong Content-Type is 400")
    st, hdrs, body = g.http_request(port, "POST", "/mcp",
                                    {"Content-Type": "application/json", "Accept": "text/plain"},
                                    json.dumps(body_list))
    gate.eq(st, 406, "unacceptable Accept is 406")

    # modern responses never mint a session id
    st, hdrs, body = call(port, body_list)
    gate.eq(st, 200, "plain modern tools/list passes")
    gate.ok("mcp-session-id" not in hdrs, "modern response carries no Mcp-Session-Id")
    gate.eq(json.loads(body)["result"]["resultType"], "complete", "modern resultType")

    # slow partial client must not block a healthy client
    gate.leg("a half-open slow client does not block a healthy request (poll loop)")
    slow = socket.create_connection(("127.0.0.1", port), timeout=3)
    slow.sendall(b"POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"jsonrpc\"")
    time.sleep(0.15)
    resp = g.probe_http_ok(url, [
        {"id": 20, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
    ], timeout=6)
    gate.ok(g.result_payload(resp[0])["ok"] is True, "healthy request completes while slow peer is parked")
    slow.close()

    # legacy HTTP session
    gate.leg("legacy HTTP initialize mints a session; missing session is 400; legacy tool call works")
    legacy = g.probe_http_ok(url, [
        {"id": 30, "method": "tools/list"},
        {"id": 31, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
    ], mode="2025-11-25", discover=True)
    init = legacy[0]["result"]
    gate.eq(init["protocolVersion"], "2025-11-25", "legacy negotiated version")
    gate.ok("resultType" not in init, "legacy init has no resultType")
    gate.ok(len(legacy[1]["result"]["tools"]) == 14, "legacy tools/list carries same 14 tools")
    gate.ok("resultType" not in legacy[2]["result"], "legacy tool call has no resultType")
    # manual legacy sequence: initialize, then request without session -> 400
    init_req = {"jsonrpc": "2.0", "id": 40, "method": "initialize",
                "params": {"protocolVersion": "2025-11-25", "capabilities": {},
                           "clientInfo": {"name": "gate", "version": "1"}}}
    st, hdrs, body = g.http_request(port, "POST", "/mcp",
                                    {"Content-Type": "application/json",
                                     "Accept": "application/json, text/event-stream"},
                                    json.dumps(init_req))
    gate.eq(st, 200, "legacy initialize is 200")
    sid = hdrs.get("mcp-session-id", [None])[0]
    gate.ok(sid is not None, "legacy initialize returns Mcp-Session-Id")
    lst = {"jsonrpc": "2.0", "id": 41, "method": "tools/list", "params": {}}
    st, hdrs, body = g.http_request(port, "POST", "/mcp",
                                    {"Content-Type": "application/json",
                                     "Accept": "application/json, text/event-stream"},
                                    json.dumps(lst))
    gate.eq(st, 400, "legacy request without session is 400")
    st, hdrs, body = g.http_request(port, "POST", "/mcp",
                                    {"Content-Type": "application/json",
                                     "Accept": "application/json, text/event-stream",
                                     "Mcp-Session-Id": sid,
                                     "MCP-Protocol-Version": "2025-11-25"},
                                    json.dumps(lst))
    gate.eq(st, 200, "legacy request with session is 200")
    gate.eq(json.loads(body)["result"]["tools"][0]["name"], "moonflux_consume_preview",
            "legacy session tools/list result")

# 2. non-loopback without auth refuses to start
gate.leg("non-loopback without auth refuses to start")
empty = tmp / "empty"
empty.mkdir()
p = g.run([exe, "mcp", "serve", "--listen", f"0.0.0.0:{g.free_port()}", "--data-dir", empty],
          check=False, timeout=10)
gate.ok(p.returncode != 0, "non-loopback no-auth process must fail")
gate.ok("refusing a non-loopback listener" in p.stderr, f"refusal names the reason: {p.stderr[:300]}")

# 3. auth-enabled server: role table + tenant isolation + flag intersection
gate.leg("static bearer auth: 401 without/bad token; readonly vs rw vs root vs node tools; auth before path/body")
auth_dir = tmp / "auth"
auth_dir.mkdir()
# seed topics before starting the server (tenant prefix isolation)
small = tmp / "small.jsonl"
small.write_text("\n".join(json.dumps({"n": i}) for i in range(5)) + "\n")
g.run([exe, "produce", "--topic", "acme-events", "--file", small, "--data-dir", auth_dir])
g.run([exe, "produce", "--topic", "beta-events", "--file", small, "--data-dir", auth_dir])
g.write_auth(auth_dir, [
    {"name": "root", "token": "root-token-123", "role": "root"},
    {"name": "rw", "token": "rw-token-12345", "role": "read-write"},
    {"name": "ro", "token": "ro-token-12345", "role": "read-only"},
    {"name": "node1", "token": "node-token-1234", "role": "node"},
    {"name": "acme", "token": "acme-token-1234", "role": "root", "tenant": "acme"},
], tenants={"acme": {"topic_prefix": "acme-"}})
port = g.free_port()
auth_flags = ["--allow-write", "--allow-read-data"]
with g.Server([exe, "mcp", "serve", "--listen", f"127.0.0.1:{port}", "--data-dir", auth_dir, *auth_flags],
              log_path=tmp / "s-auth.log") as srv:
    url = f"http://127.0.0.1:{port}/mcp"
    # no token: 401 with WWW-Authenticate; auth happens before path/method/body
    st, hdrs, body = g.http_request(port, "POST", "/mcp", {"Content-Type": "application/json"}, "{}")
    gate.eq(st, 401, "no token is 401")
    gate.ok(any("Bearer" in v for v in hdrs.get("www-authenticate", [])), "401 has Bearer challenge")
    st, hdrs, body = g.http_request(port, "POST", "/nope", {"Content-Type": "application/json"}, "{}")
    gate.eq(st, 401, "auth precedes path routing")
    st, hdrs, body = g.http_request(port, "POST", "/mcp",
                                    {"Content-Type": "application/json",
                                     "Authorization": "Bearer wrong-token"}, "{}")
    gate.eq(st, 401, "bad token is 401")
    # readonly: metadata + data preview but no write tools; write call 403
    ro = g.probe_http_ok(url, [
        {"id": 50, "method": "tools/list"},
        {"id": 51, "method": "tools/call", "params": {"name": "moonflux_operator_list", "arguments": {}}},
    ], token="ro-token-12345")
    ro_names = [t["name"] for t in ro[0]["result"]["tools"]]
    gate.ok("moonflux_pipeline_apply" not in ro_names and "moonflux_flow_apply" not in ro_names,
            "readonly tools/list hides write tools")
    gate.ok("moonflux_consume_preview" in ro_names, "readonly gets data preview when enabled")
    gate.ok(g.result_payload(ro[1])["ok"] is True, "readonly can call a metadata tool")
    apply_args = {"spec": {}, "plan_id": "x", "confirm": True}
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 52, "method": "tools/call",
                                 "params": {"name": "moonflux_pipeline_apply", "arguments": apply_args,
                                            "_meta": g.modern_body()}},
                          headers={"Authorization": "Bearer ro-token-12345"},
                          mcp_method="tools/call", mcp_name="moonflux_pipeline_apply")
    gate.eq(st, 403, "readonly write call is 403")
    err = json.loads(body)["error"]
    gate.eq(err["code"], -28000, "readonly write is app-forbidden")
    gate.eq(err["data"]["reason"], "needs_write", "readonly denial reason needs_write")
    # rw: can actually apply through the two-phase write path
    rw = g.probe_http_ok(url, [
        {"id": 53, "method": "tools/call", "params": {"name": "moonflux_skill_pipeline_builtin_rules",
            "arguments": {"name": "http-rw-pipe", "path": "examples/flows/cod-alert/samples.jsonl",
                          "filter_field": "cod", "filter_op": "gt", "filter_value": 300}}},
    ], token="rw-token-12345")
    rw_data = g.result_payload(rw[0])["data"]
    gate.ok((auth_dir / "topology.json").exists() is False, "rw plan/skill did not write yet")
    applied = g.probe_http_ok(url, [
        {"id": 54, "method": "tools/call", "params": {"name": "moonflux_pipeline_apply",
            "arguments": {"spec": rw_data["spec"], "plan_id": rw_data["plan"]["plan_id"], "confirm": True}}},
    ], token="rw-token-12345")
    gate.eq(g.result_payload(applied[0])["data"]["action"], "added", "rw token can apply")
    gate.ok((auth_dir / "topology.json").exists(), "rw apply persisted topology")
    # root: full tools
    root_resp = g.probe_http_ok(url, [
        {"id": 55, "method": "tools/list"},
        {"id": 56, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
    ], token="root-token-123")
    gate.eq(len(root_resp[0]["result"]["tools"]), 14, "root tools/list has all 14")
    gate.ok(g.result_payload(root_resp[1])["ok"] is True, "root can call doctor")
    # node: no MCP tools at all
    node_resp = g.probe_http_ok(url, [
        {"id": 57, "method": "tools/list"},
    ], token="node-token-1234")
    gate.eq(node_resp[0]["result"]["tools"], [], "node tools/list is empty")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 58, "method": "tools/call",
                                 "params": {"name": "moonflux_doctor", "arguments": {},
                                            "_meta": g.modern_body()}},
                          headers={"Authorization": "Bearer node-token-1234"},
                          mcp_method="tools/call", mcp_name="moonflux_doctor")
    gate.eq(st, 403, "node tool call is 403")
    node_err = json.loads(body)["error"]
    gate.eq(node_err["code"], -28000, "node tool call is forbidden")
    gate.eq(node_err["data"]["reason"], "forbidden", "node denial reason")
    # tenant: only scoped tools, global tools denied, topic grant/prefix enforced
    ten = g.probe_http_ok(url, [
        {"id": 59, "method": "tools/list"},
        {"id": 60, "method": "tools/call", "params": {"name": "moonflux_topic_list", "arguments": {}}},
        {"id": 61, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
            "arguments": {"topic": "acme-events", "limit": 2}}},
    ], token="acme-token-1234")
    ten_names = [t["name"] for t in ten[0]["result"]["tools"]]
    gate.eq(ten_names, ["moonflux_consume_preview", "moonflux_topic_list"], "tenant sees only tenant-scoped tools")
    topics = g.result_payload(ten[1])["data"]["topics"]
    gate.eq([t["name"] for t in topics], ["acme-events"], "tenant topic_list is prefix-filtered")
    gate.eq(g.result_payload(ten[2])["data"]["count"], 2, "tenant preview of own prefix")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 62, "method": "tools/call",
                                 "params": {"name": "moonflux_doctor", "arguments": {},
                                            "_meta": g.modern_body()}},
                          headers={"Authorization": "Bearer acme-token-1234"},
                          mcp_method="tools/call", mcp_name="moonflux_doctor")
    gate.eq(st, 403, "tenant global tool is 403")
    gate.eq(json.loads(body)["error"]["data"]["reason"], "forbidden_tenant", "tenant global tool denied")
    st, hdrs, body = call(port, {"jsonrpc": "2.0", "id": 63, "method": "tools/call",
                                 "params": {"name": "moonflux_consume_preview",
                                            "arguments": {"topic": "beta-events"},
                                            "_meta": g.modern_body()}},
                          headers={"Authorization": "Bearer acme-token-1234"},
                          mcp_method="tools/call", mcp_name="moonflux_consume_preview")
    gate.eq(st, 403, "tenant cross-prefix preview is 403")
    gate.eq(json.loads(body)["error"]["data"]["reason"], "forbidden_topic", "cross-prefix reason")
    # auth audit: allow/deny events, never the token
    audit = (auth_dir / "audit.log").read_text()
    gate.ok('"event":"auth"' in audit and '"decision":"allow"' in audit and '"decision":"deny"' in audit,
            "auth outcomes audited")
    gate.ok("root-token-123" not in audit and "ro-token-12345" not in audit
            and "acme-token-1234" not in audit, "tokens never enter audit")
    gate.ok("root-token-123" not in srv.log(), "tokens never enter server stderr log")

# 4. flag intersection: an authenticated root still cannot write/data when flags are off
gate.leg("server flags intersect with role: no --allow-write/--allow-read-data denies even root")
port2 = g.free_port()
with g.Server([exe, "mcp", "serve", "--listen", f"127.0.0.1:{port2}", "--data-dir", auth_dir],
              log_path=tmp / "s-readonly-flags.log") as srv:
    url2 = f"http://127.0.0.1:{port2}/mcp"
    resp = g.probe_http_ok(url2, [
        {"id": 70, "method": "tools/list"},
    ], token="root-token-123")
    names = [t["name"] for t in resp[0]["result"]["tools"]]
    gate.eq(len(names), 11, "flags off: root sees only 11 metadata tools")
    st, hdrs, body = call(port2, {"jsonrpc": "2.0", "id": 71, "method": "tools/call",
                                  "params": {"name": "moonflux_pipeline_apply",
                                             "arguments": {"spec": {}, "plan_id": "x", "confirm": True},
                                             "_meta": g.modern_body()}},
                          headers={"Authorization": "Bearer root-token-123"},
                          mcp_method="tools/call", mcp_name="moonflux_pipeline_apply")
    gate.eq(st, 403, "flags off write is 403")
    gate.eq(json.loads(body)["error"]["data"]["reason"], "needs_write", "flags off write reason")
    st, hdrs, body = call(port2, {"jsonrpc": "2.0", "id": 72, "method": "tools/call",
                                  "params": {"name": "moonflux_consume_preview",
                                             "arguments": {"topic": "acme-events"},
                                             "_meta": g.modern_body()}},
                          headers={"Authorization": "Bearer root-token-123"},
                          mcp_method="tools/call", mcp_name="moonflux_consume_preview")
    gate.eq(st, 403, "flags off data read is 403")
    gate.eq(json.loads(body)["error"]["data"]["reason"], "needs_data_read", "flags off data reason")

# 5. rate limiting: --max-rps 2 sheds excess requests with 429 without breaking the server
gate.leg("--max-rps rate limiting returns 429 for excess requests and recovers")
port3 = g.free_port()
with g.Server([exe, "mcp", "serve", "--listen", f"127.0.0.1:{port3}", "--data-dir", auth_dir,
               "--max-rps", "2"], log_path=tmp / "s-rate.log") as srv:
    statuses = []
    for i in range(8):
        st, hdrs, body = g.http_request(port3, "POST", "/mcp",
                                        {"Content-Type": "application/json",
                                         "Accept": "application/json, text/event-stream",
                                         "Authorization": "Bearer root-token-123",
                                         "MCP-Protocol-Version": "2026-07-28",
                                         "Mcp-Method": "tools/list"},
                                        json.dumps({"jsonrpc": "2.0", "id": 80 + i,
                                                    "method": "tools/list",
                                                    "params": {"_meta": g.modern_body()}}))
        statuses.append(st)
    gate.ok(429 in statuses, f"excess requests are rate limited: {statuses}")
    gate.ok(200 in statuses, f"some requests pass: {statuses}")
    time.sleep(1.2)
    resp = g.probe_http_ok(f"http://127.0.0.1:{port3}/mcp", [
        {"id": 90, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
    ], token="root-token-123")
    gate.ok(g.result_payload(resp[0])["ok"] is True, "server recovers after rate window")

gate.finish()
PY
