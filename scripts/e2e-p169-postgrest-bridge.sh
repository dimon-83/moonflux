#!/bin/bash
# E2E-P169-POSTGREST-BRIDGE: the database route decision (README 257) is
# REST/PostgREST-first, not a native JDBC/ODBC/CDC driver. This gate proves
# the chosen route's product slice: the existing http_api source reads a
# PostgREST-shaped GET endpoint with a profile header, a bearer header, JSON
# root-array rows and limit/offset pagination. It does not claim to be a
# database connector.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p169.XXXXXX)"
PORT="${MOONFLUX_P169_PORT:-20040}"
TOKEN="postgrest-fixture-token"
PASS=0
SERVER_PID=""

fail() { echo "E2E-P169-POSTGREST-BRIDGE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P169-POSTGREST-BRIDGE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$SERVER_PID" ] && kill -9 "$SERVER_PID" 2>/dev/null || true
  [ -n "$SERVER_PID" ] && wait "$SERVER_PID" 2>/dev/null || true
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the fixture"
if lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $PORT is already in use"
fi

cat > "$WORK/rows.json" <<'JSON'
[{"id":"a","value":1},{"id":"b","value":2},{"id":"c","value":3},{"id":"d","value":4},{"id":"e","value":5}]
JSON
python3 "$ROOT/scripts/postgrest_fixture_server.py" --port "$PORT" \
  --rows "$WORK/rows.json" --token "$TOKEN" --profile public \
  --log "$WORK/requests.jsonl" > "$WORK/server.log" 2>&1 &
SERVER_PID=$!
for _ in $(seq 1 100); do
  grep -q "postgrest fixture on" "$WORK/server.log" 2>/dev/null && break
  sleep 0.1
done
grep -q "postgrest fixture on" "$WORK/server.log" ||
  { cat "$WORK/server.log"; fail "the PostgREST-shaped fixture never listened"; }

cat > "$WORK/spec.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p169-postgrest"},
 "spec":{
  "source":{"type":"http_api",
    "url":"http://127.0.0.1:$PORT/items?select=id,value&order=id.asc&limit={size}&offset={offset}",
    "method":"GET",
    "headers":{"Accept":"application/json","Accept-Profile":"public","Authorization":"Bearer $TOKEN"},
    "interval_ms":0,
    "response":{"format":"json","key":"id"},
    "pagination":{"mode":"offset","start":0,"size":2,"max_pages":10}},
  "topic":{"name":"p169-postgrest"},
  "sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/data" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out"; fail "applying the PostgREST-bridge spec failed"; }
"$EXE" pipeline run --data-dir "$WORK/data" > "$WORK/run.out" 2> "$WORK/run.err" ||
  fail "the PostgREST-bridge read failed: $(cat "$WORK/run.err")"
[ "$(wc -l < "$WORK/run.out" | tr -d ' ')" -eq 5 ] ||
  fail "expected 5 rows from three limit/offset pages, got: $(cat "$WORK/run.out")"
for id in a b c d e; do
  grep -qF "\"id\":\"$id\"" "$WORK/run.out" ||
    fail "row '$id' was not delivered: $(cat "$WORK/run.out")"
done
pass "1. http_api read all five rows across three limit/offset pages from a PostgREST-shaped endpoint"

python3 - "$WORK/requests.jsonl" <<'PY'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8")]
assert len(rows) == 3, "expected 3 page requests, got %d" % len(rows)
assert all(r["method"] == "GET" and r["status"] == 200 and r["auth_ok"] for r in rows)
assert all(r["accept_profile"] == "public" for r in rows)
assert [(r["limit"], r["offset"]) for r in rows] == [(2, 0), (2, 2), (2, 4)], rows
assert all(r["select"] == "id,value" and r["order"] == "id.asc" for r in rows)
assert [r["returned"] for r in rows] == [2, 2, 1], rows
PY
status=$?
[ "$status" -eq 0 ] || fail "the fixture's request log was not the expected three PostgREST GET pages"
pass "2. every page carried Accept-Profile, authorization, select/order and the expected limit/offset progression"

echo "E2E-P169-POSTGREST-BRIDGE: $PASS passed"
