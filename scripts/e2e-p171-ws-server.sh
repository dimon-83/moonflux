#!/bin/bash
# E2E-P171-WS-SERVER: inbound WebSocket server receiver (server role).
# External WS clients authenticate, push text/binary/fragmented messages, and
# the receiver appends each message to a Moonflux topic. It is a bridge (the
# topic is the queue), not the browser MFS gateway.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p171.XXXXXX)"
PORT="${MOONFLUX_P171_PORT:-20060}"
SECRET="ws-server-secret"
PASS=0
SERVER_PID=""

fail() { echo "E2E-P171-WS-SERVER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P171-WS-SERVER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$SERVER_PID" ] && kill -9 "$SERVER_PID" 2>/dev/null || true
  [ -n "$SERVER_PID" ] && wait "$SERVER_PID" 2>/dev/null || true
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the client"
if lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $PORT is already in use"
fi

wait_for() { # file regex [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qE "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}

"$EXE" ws-server --listen "127.0.0.1:$PORT" --topic ws-in \
  --data-dir "$WORK/data" --secret "$SECRET" --ack \
  > "$WORK/server.out" 2> "$WORK/server.err" &
SERVER_PID=$!
for _ in $(seq 1 100); do
  grep -q "ws-server listening" "$WORK/server.out" 2>/dev/null && break
  kill -0 "$SERVER_PID" 2>/dev/null || break
  sleep 0.1
done
grep -q "ws-server listening" "$WORK/server.out" ||
  { cat "$WORK/server.out" >&2; cat "$WORK/server.err" >&2; fail "ws-server never listened"; }

python3 "$ROOT/scripts/ws_send_client.py" --port "$PORT" --path /ws \
  --token "$SECRET" --key conn-key \
  --send text:one --send frag:two --send binary:three --expect-acks 3 \
  > "$WORK/client.out" 2> "$WORK/client.err" ||
  { cat "$WORK/client.out" >&2; cat "$WORK/client.err" >&2; fail "the ws client failed"; }
grep -q '^handshake_ok$' "$WORK/client.out" ||
  fail "the client did not complete the handshake: $(cat "$WORK/client.out")"
[ "$(grep -c '^ack ' "$WORK/client.out")" -eq 3 ] ||
  fail "expected three accepted-message acknowledgements: $(cat "$WORK/client.out")"
grep -q '^ack {"accepted":1}$' "$WORK/client.out" ||
  fail "the ack payload is not {\"accepted\":1}: $(cat "$WORK/client.out")"
"$EXE" consume --topic ws-in --data-dir "$WORK/data" 2>/dev/null | cut -f3,4 > "$WORK/rows"
[ "$(wc -l < "$WORK/rows" | tr -d ' ')" -eq 3 ] ||
  fail "expected three records in ws-in, got: $(cat "$WORK/rows")"
[ "$(cut -f1 "$WORK/rows" | sort -u)" = "conn-key" ] ||
  fail "the X-Moonflux-Key handshake header did not become the record key: $(cat "$WORK/rows")"
[ "$(cut -f2 "$WORK/rows")" = "$(printf 'one\ntwo\nthree')" ] ||
  fail "the receiver stored: $(cat "$WORK/rows")"
pass "1. ws-server accepted an authenticated text/fragmented/binary stream, acked each append, and stored the three records with the connection key"

python3 "$ROOT/scripts/ws_send_client.py" --port "$PORT" --path /ws \
  --token "wrong-secret" --key nope --send text:bad --expect-reject \
  > "$WORK/bad.out" 2>&1 ||
  fail "the wrong-secret client did not observe a rejection: $(cat "$WORK/bad.out")"
grep -q '401' "$WORK/bad.out" ||
  fail "the wrong secret did not get 401: $(cat "$WORK/bad.out")"
kill -0 "$SERVER_PID" 2>/dev/null || fail "ws-server died after the auth refusal"
CODE=$(curl -sS --max-time 5 -o "$WORK/get.body" -w '%{http_code}' "http://127.0.0.1:$PORT/ws") ||
  fail "the plain HTTP GET probe failed"
[ "$CODE" = "400" ] ||
  fail "a non-WebSocket GET got $CODE, expected 400"
grep -q "not a websocket upgrade" "$WORK/get.body" ||
  fail "the non-WebSocket refusal does not name the upgrade: $(cat "$WORK/get.body")"
pass "2. a wrong secret is refused with 401, the server stays up, and a plain HTTP GET is refused with a named 400"

echo "E2E-P171-WS-SERVER: $PASS passed"
