#!/bin/bash
# E2E-P106-CREDENTIAL-CONNECTIONS: optional per-credential concurrent
# connection cap (auth.json `max_connections`), enforced at AUTH.
#
#   1. alice has max_connections=1: the first authenticated connection is
#      accepted; a second AUTH for alice is refused with ERR_OVERLOADED
#      (code 11) and the credential's cap named in the server log.
#   2. bob (no cap) authenticates while alice is at her limit.
#   3. closing alice's first connection releases the slot: a new alice
#      connection authenticates successfully.
#   4. a malformed max_connections in auth.json is refused at startup.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p106.XXXXXX)"
PASS=0
PIDS=""
fail() { echo "E2E-P106-CREDENTIAL-CONNECTIONS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P106-CREDENTIAL-CONNECTIONS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done; rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

mkdir -p "$WORK/d"
cat > "$WORK/d/auth.json" <<'JSON'
{"credentials":[
  {"name":"alice","token":"alice-secret-1234","role":"read-only","max_connections":1},
  {"name":"bob","token":"bob-secret-123456","role":"read-only"}
]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/d" --max-connections 0 --max-rps 0 \
  > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do grep -q "moonflux serve listening" "$WORK/serve.log" 2>/dev/null && break; sleep 0.1; done
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "setup: serve did not start"; }

python3 - "$PORT" "$ROOT/scripts" <<'PY' || fail "1-3: per-credential connection cap behaved wrongly"
import sys, time
sys.dont_write_bytecode = True
sys.path.insert(0, sys.argv[2])
import mfs_probe as p
port = int(sys.argv[1])

def auth(token):
    s = p.connect("127.0.0.1:%d" % port, None, None, None)
    s.sendall(p.frame(1, 0, (1).to_bytes(4, "big") + (0).to_bytes(4, "big")))
    cmd, reply = p.recv_frame(s)
    assert cmd == 2, ("expected WELCOME", cmd)
    s.sendall(p.frame(35, 0, token.encode()))
    cmd, reply = p.recv_frame(s)
    return s, cmd, reply

held, cmd, reply = auth("alice-secret-1234")
assert cmd != 6, ("first alice auth refused", p.decode_error(reply))
second, cmd, reply = auth("alice-secret-1234")
assert cmd == 6, ("second alice auth was accepted", cmd)
code, msg = p.decode_error(reply)
assert code == 11, (code, msg)
assert "connection limit" in msg, msg
second.close()
bob, cmd, reply = auth("bob-secret-123456")
assert cmd != 6, ("bob auth refused while alice was at her cap", p.decode_error(reply))
held.close()
time.sleep(0.8)  # let the server reap alice's closed socket
again, cmd, reply = auth("alice-secret-1234")
assert cmd != 6, ("alice auth still refused after closing her first connection", p.decode_error(reply))
for s in (held, bob, again):
    s.close()
time.sleep(0.3)
PY
grep -q "connection refused for credential alice at max_connections 1" "$WORK/serve.log" ||
  { cat "$WORK/serve.log" >&2; fail "1: server log does not report the credential connection cap"; }
pass "1-3: alice at max_connections=1 blocked a second session; bob unaffected; closing released the slot"

mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"credentials":[{"name":"eve","token":"eve-secret-1234","role":"read-only","max_connections":-1}]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1 &
BAD_PID=$!
for _ in $(seq 1 50); do kill -0 "$BAD_PID" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$BAD_PID" 2>/dev/null; then
  kill -9 "$BAD_PID" 2>/dev/null; wait "$BAD_PID" 2>/dev/null || true
  fail "4: invalid max_connections was accepted"
fi
wait "$BAD_PID" 2>/dev/null || true
grep -q "max_connections must be a non-negative integer" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "4: startup refusal lacks its reason"; }
pass "4. a malformed max_connections in auth.json is refused by name at startup"

echo "E2E-P106-CREDENTIAL-CONNECTIONS: $PASS passed"
