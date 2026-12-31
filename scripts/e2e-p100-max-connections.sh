#!/bin/bash
# E2E-P100-MAX-CONNECTIONS: hub admission cap (overload protection).
#
#   1. `serve --max-connections 2` accepts two idle connections; a third is
#      closed by the server before entering the poll set and the server logs
#      "connection refused at capacity (2 open".
#   2. closing the held connections releases capacity: a later real produce
#      connects and succeeds (no leaked slots).
#   3. an invalid --max-connections value is refused by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p100.XXXXXX)"
PASS=0
fail() { echo "E2E-P100-MAX-CONNECTIONS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P100-MAX-CONNECTIONS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { [ -n "${PID:-}" ] && { kill -9 "$PID" 2>/dev/null; wait "$PID" 2>/dev/null; }; rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/d" --max-connections 2 > "$WORK/serve.log" 2>&1 &
PID=$!
for _ in $(seq 1 80); do
  grep -q "moonflux serve listening" "$WORK/serve.log" && break
  sleep 0.1
done
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "1: serve did not start"; }

python3 - "$PORT" <<'PY' || fail "1: connection cap did not refuse the third connection"
import socket, sys, time
port = int(sys.argv[1])
held = []
for _ in range(2):
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    held.append(s)
time.sleep(0.8)  # let the server accept both idle sockets
third = socket.create_connection(("127.0.0.1", port), timeout=2)
third.settimeout(2)
try:
    data = third.recv(1)
except ConnectionResetError:
    data = b""
assert data == b"", f"third connection was not closed (recv {data!r})"
third.close()
for s in held:
    s.close()
PY
grep -q "connection refused at capacity (2 open" "$WORK/serve.log" ||
  { cat "$WORK/serve.log" >&2; fail "1: server log does not report the capacity refusal"; }
pass "1. a third connection over --max-connections 2 is closed and logged"

sleep 0.6  # let the hub reap the closed sockets
printf 'hello\n' > "$WORK/in.txt"
"$EXE" produce --topic events --file "$WORK/in.txt" --remote "127.0.0.1:$PORT" \
  > "$WORK/produce.out" 2>&1 ||
  { cat "$WORK/produce.out" >&2; fail "2: produce after closing held connections failed"; }
grep -q "produced 1 records" "$WORK/produce.out" || { cat "$WORK/produce.out" >&2; fail "2: produce did not report success"; }
pass "2. closing held connections releases capacity; a later real client connects and produces"

if "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" --max-connections nope \
  > "$WORK/bad.out" 2>&1; then
  fail "3: invalid --max-connections was accepted"
fi
grep -q -- "--max-connections expects a non-negative integer" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: refusal lacks its reason"; }
pass "3. invalid --max-connections is refused by name"

echo "E2E-P100-MAX-CONNECTIONS: $PASS passed"
