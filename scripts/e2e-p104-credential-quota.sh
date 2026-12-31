#!/bin/bash
# E2E-P104-CREDENTIAL-QUOTA: optional per-credential request quota (auth.json
# `max_rps`), enforced by the hub alongside the process-wide --max-rps.
#
#   1. alice has max_rps=1: one request passes, an immediate second one is
#      shed with ERR_OVERLOADED (code 11); after a refill pause it passes.
#   2. bob has no max_rps: the same burst is not shed while --max-rps is 0.
#   3. a malformed max_rps in auth.json is refused at startup by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p104.XXXXXX)"
PASS=0
PIDS=""
fail() { echo "E2E-P104-CREDENTIAL-QUOTA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P104-CREDENTIAL-QUOTA PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done; rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

mkdir -p "$WORK/d"
cat > "$WORK/d/auth.json" <<'JSON'
{"credentials":[
  {"name":"alice","token":"alice-secret-1234","role":"root","max_rps":1},
  {"name":"bob","token":"bob-secret-123456","role":"root"}
]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/d" --max-rps 0 > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do grep -q "moonflux serve listening" "$WORK/serve.log" 2>/dev/null && break; sleep 0.1; done
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "setup: serve did not start"; }
grep -q "authentication ENABLED" "$WORK/serve.log" || { cat "$WORK/serve.log" >&2; fail "setup: auth is not enabled"; }

"$EXE" topic list --remote "127.0.0.1:$PORT" --token alice-secret-1234 > "$WORK/a1.out" 2>&1 ||
  { cat "$WORK/a1.out" >&2; fail "1: alice's first request failed"; }
if "$EXE" topic list --remote "127.0.0.1:$PORT" --token alice-secret-1234 > "$WORK/a2.out" 2>&1; then
  fail "1: alice's immediate second request was not quota-limited"
fi
grep -q "code 11" "$WORK/a2.out" && grep -q "request rate limit exceeded" "$WORK/a2.out" ||
  { cat "$WORK/a2.out" >&2; fail "1: alice's refusal is not structured ERR_OVERLOADED"; }
pass "1. alice (max_rps=1) passes once and is shed with code 11 on an immediate second request"

sleep 1.3
"$EXE" topic list --remote "127.0.0.1:$PORT" --token alice-secret-1234 > "$WORK/a3.out" 2>&1 ||
  { cat "$WORK/a3.out" >&2; fail "1: alice was not admitted after the refill wait"; }
pass "1b. alice's quota refills after the wait"

for i in 1 2 3 4; do
  "$EXE" topic list --remote "127.0.0.1:$PORT" --token bob-secret-123456 > "$WORK/b$i.out" 2>&1 ||
    { cat "$WORK/b$i.out" >&2; fail "2: bob's request $i was shed although he has no max_rps and --max-rps is 0"; }
done
pass "2. bob (no max_rps) is not affected by alice's quota or the disabled global limiter"

mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"credentials":[{"name":"eve","token":"eve-secret-1234","role":"root","max_rps":-1}]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1 &
BAD_PID=$!
for _ in $(seq 1 50); do
  kill -0 "$BAD_PID" 2>/dev/null || break
  sleep 0.1
done
if kill -0 "$BAD_PID" 2>/dev/null; then
  kill -9 "$BAD_PID" 2>/dev/null; wait "$BAD_PID" 2>/dev/null || true
  fail "3: invalid max_rps was accepted"
fi
wait "$BAD_PID" 2>/dev/null || true
grep -q "max_rps must be a non-negative integer" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: startup refusal lacks its reason"; }
pass "3. a malformed max_rps in auth.json is refused by name at startup"

echo "E2E-P104-CREDENTIAL-QUOTA: $PASS passed"
