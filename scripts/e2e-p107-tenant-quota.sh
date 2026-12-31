#!/bin/bash
# E2E-P107-TENANT-QUOTA: top-level tenants in auth.json group credentials
# under shared request and connection quotas.
#
#   1. alice and bob belong to tenant acme (max_rps=1): alice's request passes,
#      bob's immediate request is shed with ERR_OVERLOADED (code 11) — the
#      bucket is shared by tenant, not per credential; after a refill pause
#      bob succeeds.
#   2. tenant acme also has max_connections=1: while alice holds the tenant's
#      one authenticated connection, bob's AUTH is refused with code 11;
#      carol (no tenant) authenticates fine; closing alice releases the slot.
#   3. carol (no tenant, no max_rps) is not affected by acme's quota.
#   4. a credential referencing an unknown tenant is refused at startup.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p107.XXXXXX)"
PASS=0
PIDS=""
fail() { echo "E2E-P107-TENANT-QUOTA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P107-TENANT-QUOTA PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done; rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

mkdir -p "$WORK/d"
cat > "$WORK/d/auth.json" <<'JSON'
{"tenants":{"acme":{"max_rps":1,"max_connections":1}},
 "credentials":[
  {"name":"alice","token":"alice-secret-1234","role":"root","tenant":"acme"},
  {"name":"bob","token":"bob-secret-123456","role":"root","tenant":"acme"},
  {"name":"carol","token":"carol-secret-1234","role":"root"}
]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/d" --max-connections 0 --max-rps 0 \
  > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do grep -q "moonflux serve listening" "$WORK/serve.log" 2>/dev/null && break; sleep 0.1; done
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "setup: serve did not start"; }

# ---- 1. shared tenant rate quota ----
"$EXE" topic list --remote "127.0.0.1:$PORT" --token alice-secret-1234 > "$WORK/a1.out" 2>&1 ||
  { cat "$WORK/a1.out" >&2; fail "1: alice's first request failed"; }
if "$EXE" topic list --remote "127.0.0.1:$PORT" --token bob-secret-123456 > "$WORK/b1.out" 2>&1; then
  fail "1: bob's immediate request was not shed by tenant acme's shared max_rps=1"
fi
grep -q "code 11" "$WORK/b1.out" && grep -q "request rate limit exceeded" "$WORK/b1.out" ||
  { cat "$WORK/b1.out" >&2; fail "1: tenant-shared refusal is not structured ERR_OVERLOADED"; }
sleep 1.3
"$EXE" topic list --remote "127.0.0.1:$PORT" --token bob-secret-123456 > "$WORK/b2.out" 2>&1 ||
  { cat "$WORK/b2.out" >&2; fail "1: bob was not admitted after the tenant quota refilled"; }
pass "1. alice/bob share tenant acme's max_rps=1 bucket; bob's immediate request is shed, then refills"

python3 - "$PORT" "$ROOT/scripts" <<'PY' || fail "2-3: tenant connection quota or carol isolation failed"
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
assert cmd != 6, ("alice auth refused", p.decode_error(reply))
bob, cmd, reply = auth("bob-secret-123456")
assert cmd == 6, ("bob auth accepted while tenant acme already had its 1 connection", cmd)
code, msg = p.decode_error(reply)
assert code == 11 and "connection limit" in msg, (code, msg)
bob.close()
carol, cmd, reply = auth("carol-secret-1234")
assert cmd != 6, ("carol (no tenant) refused", p.decode_error(reply))
held.close()
time.sleep(0.8)
bob2, cmd, reply = auth("bob-secret-123456")
assert cmd != 6, ("bob still refused after alice's connection closed", p.decode_error(reply))
for s in (carol, bob2):
    s.close()
time.sleep(0.3)
PY
grep -q "connection refused for credential bob at max_connections 1" "$WORK/serve.log" ||
  { cat "$WORK/serve.log" >&2; fail "2: server log does not report the tenant connection-cap refusal"; }
pass "2. tenant acme's max_connections=1 is shared: bob refused while alice holds it; closing releases the slot"

for i in 1 2 3 4; do
  "$EXE" topic list --remote "127.0.0.1:$PORT" --token carol-secret-1234 > "$WORK/c$i.out" 2>&1 ||
    { cat "$WORK/c$i.out" >&2; fail "3: carol's request $i was affected by acme's tenant quota"; }
done
pass "3. carol (no tenant) is not constrained by tenant acme's quotas"

mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"tenants":{"ops":{"max_rps":2}},
 "credentials":[{"name":"eve","token":"eve-secret-1234","role":"root","tenant":"missing"}]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1 &
BAD_PID=$!
for _ in $(seq 1 50); do kill -0 "$BAD_PID" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$BAD_PID" 2>/dev/null; then
  kill -9 "$BAD_PID" 2>/dev/null; wait "$BAD_PID" 2>/dev/null || true
  fail "4: credential with an unknown tenant was accepted"
fi
wait "$BAD_PID" 2>/dev/null || true
grep -q "references unknown tenant missing" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "4: startup refusal lacks the unknown-tenant reason"; }
pass "4. a credential referencing an unknown tenant is refused at startup by name"

echo "E2E-P107-TENANT-QUOTA: $PASS passed"
