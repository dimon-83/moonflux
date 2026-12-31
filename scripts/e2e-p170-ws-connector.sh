#!/bin/bash
# E2E-P170-WS-CONNECTOR: the generic WebSocket data connector (README 258).
# It is separate from `serve --ws` (which carries browser MFS frames).
#
#   1. ws source: handshake headers, an initial text subscription, ping/pong,
#      fragmented text and binary messages become records.
#   2. ws sink: default binary frames and explicit text frames; the peer logs
#      the opcode and payload of every client frame.
#   3. wss source with an explicit CA (TLS chain/hostname verification).
#   4. ws URL/ca/header/frame/send validation is fail-closed at apply.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p170.XXXXXX)"
SOURCE_PORT="${MOONFLUX_P170_SOURCE_PORT:-20050}"
SINK_PORT="${MOONFLUX_P170_SINK_PORT:-20051}"
TLS_PORT="${MOONFLUX_P170_TLS_PORT:-20052}"
TOKEN="ws-fixture-token"
PASS=0
PIDS=""
RUN_PID=""

fail() { echo "E2E-P170-WS-CONNECTOR FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P170-WS-CONNECTOR PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $RUN_PID $PIDS; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in $RUN_PID $PIDS; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the fixture"
command -v openssl > /dev/null 2>&1 || fail "openssl is required for the TLS fixture"
for port in "$SOURCE_PORT" "$SINK_PORT" "$TLS_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use"
  fi
done

wait_for() { # file regex [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qE "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_for_fixed() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
write_spec() { # path name source-json sink-json
  printf '{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"%s"},"spec":{"source":%s,"topic":{"name":"%s-events"},"sink":%s}}\n' \
    "$2" "$3" "$2" "$4" > "$1"
}
start_source() { # spec datadir name -> pid
  local spec="$1" datadir="$2" name="$3"
  "$EXE" pipeline apply -f "$spec" --data-dir "$datadir" > "$WORK/$name.apply" 2>&1 ||
    { cat "$WORK/$name.apply" >&2; fail "applying source '$name' failed"; }
  "$EXE" pipeline run --data-dir "$datadir" > "$WORK/$name.out" 2> "$WORK/$name.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  echo "$pid"
}
stop_pid() {
  local pid="$1"
  [ -n "$pid" ] || return 0
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
start_server() { # port name args...
  local port="$1" name="$2"
  shift 2
  python3 "$ROOT/scripts/ws_test_server.py" --listen "127.0.0.1:$port" "$@" \
    > "$WORK/$name.server.log" 2>&1 &
  local pid=$!
  PIDS="$PIDS $pid"
  local i=0
  while [ "$i" -lt 100 ]; do
    grep -q "ws test server listening" "$WORK/$name.server.log" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  cat "$WORK/$name.server.log" >&2
  fail "the websocket server '$name' never listened on $port"
}

# ---- certificates for the wss leg -----------------------------------------
cat > "$WORK/server.cnf" <<'CNF'
[req]
prompt = no
distinguished_name = dn
x509_extensions = v3
[dn]
CN = 127.0.0.1
[v3]
basicConstraints = critical,CA:TRUE
keyUsage = critical,digitalSignature,keyEncipherment,keyCertSign
extendedKeyUsage = serverAuth
subjectAltName = IP:127.0.0.1
CNF
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -config "$WORK/server.cnf" \
  -keyout "$WORK/server.key" -out "$WORK/server.crt" > /dev/null 2>&1 ||
  fail "could not mint the websocket TLS certificate"

# ---- 1. ws source: subscription, ping/pong, fragments, binary --------------
start_server "$SOURCE_PORT" source --facts "$WORK/source.facts" --token "$TOKEN" \
  --expect-text subscribe \
  --script '[{"type":"ping","value":"probe"},{"type":"text","value":"one"},{"type":"fragmented","value":"two"},{"type":"binary","value":"three"}]'
write_spec "$WORK/src.json" "ws-source" \
  "{\"type\":\"ws\",\"url\":\"ws://127.0.0.1:$SOURCE_PORT/feed?room=alpha\",\"headers\":{\"X-Test\":\"from-spec\",\"Authorization\":\"Bearer $TOKEN\"},\"send\":\"subscribe\"}" \
  '{"type":"stdout"}'
RUN_PID=$(start_source "$WORK/src.json" "$WORK/src-data" "source")
for _ in $(seq 1 200); do
  grep -q '^three$' "$WORK/source.out" 2>/dev/null && break
  kill -0 "$RUN_PID" 2>/dev/null || break
  sleep 0.1
done
[ "$(cat "$WORK/source.out" 2>/dev/null)" = "$(printf 'one\ntwo\nthree')" ] ||
  fail "the ws source delivered: $(cat "$WORK/source.out" 2>/dev/null) / $(cat "$WORK/source.err" 2>/dev/null)"
kill -0 "$RUN_PID" 2>/dev/null || fail "the ws source exited instead of streaming: $(cat "$WORK/source.err")"
wait_for "$WORK/source.facts" '^handshake connection=1 path=/feed\?room=alpha x_test=from-spec auth=1 ' 100 ||
  fail "the handshake did not carry the ws path/headers: $(grep '^handshake ' "$WORK/source.facts" || true)"
wait_for "$WORK/source.facts" '^expect_text connection=1 .* expected=subscribe actual=subscribe ok=1$' 100 ||
  fail "the initial ws subscription was not sent: $(grep '^expect_text ' "$WORK/source.facts" || true)"
wait_for "$WORK/source.facts" '^frame connection=1 .* opcode=10 payload=probe$' 100 ||
  fail "the ws source did not answer ping with pong: $(grep '^frame ' "$WORK/source.facts" || true)"
stop_pid "$RUN_PID"
RUN_PID=""
pass "1. ws source carried handshake headers/subscription, answered ping, and delivered fragmented text plus binary messages"

# ---- 2. ws sink: binary default, then explicit text ------------------------
start_server "$SINK_PORT" sink --facts "$WORK/sink.facts" --token "$TOKEN"
printf 'bin-one\nbin-two\n' > "$WORK/bin.txt"
write_spec "$WORK/sink-binary.json" "ws-sink-binary" \
  "{\"type\":\"file\",\"path\":\"$WORK/bin.txt\"}" \
  "{\"type\":\"ws\",\"url\":\"ws://127.0.0.1:$SINK_PORT/commands\",\"headers\":{\"X-Test\":\"sink-binary\",\"Authorization\":\"Bearer $TOKEN\"}}"
"$EXE" pipeline apply -f "$WORK/sink-binary.json" --data-dir "$WORK/sink-binary" > "$WORK/sink-binary.apply" 2>&1 ||
  { cat "$WORK/sink-binary.apply"; fail "applying the binary ws sink failed"; }
"$EXE" pipeline run --data-dir "$WORK/sink-binary" > /dev/null 2> "$WORK/sink-binary.err" ||
  fail "the binary ws sink run failed: $(cat "$WORK/sink-binary.err")"
wait_for "$WORK/sink.facts" '^frame .* opcode=2 payload=bin-one$' 100 ||
  fail "the sink peer did not receive the binary frame: $(grep '^frame ' "$WORK/sink.facts" || true)"
wait_for "$WORK/sink.facts" '^frame .* opcode=2 payload=bin-two$' 100 ||
  fail "the sink peer did not receive the second binary frame"
printf 'text-one\ntext-two\n' > "$WORK/text.txt"
write_spec "$WORK/sink-text.json" "ws-sink-text" \
  "{\"type\":\"file\",\"path\":\"$WORK/text.txt\"}" \
  "{\"type\":\"ws\",\"url\":\"ws://127.0.0.1:$SINK_PORT/commands\",\"headers\":{\"X-Test\":\"sink-text\",\"Authorization\":\"Bearer $TOKEN\"},\"frame\":\"text\"}"
"$EXE" pipeline apply -f "$WORK/sink-text.json" --data-dir "$WORK/sink-text" > "$WORK/sink-text.apply" 2>&1 ||
  { cat "$WORK/sink-text.apply"; fail "applying the text ws sink failed"; }
"$EXE" pipeline run --data-dir "$WORK/sink-text" > /dev/null 2> "$WORK/sink-text.err" ||
  fail "the text ws sink run failed: $(cat "$WORK/sink-text.err")"
wait_for "$WORK/sink.facts" '^frame .* opcode=1 payload=text-one$' 100 ||
  fail "the sink peer did not receive the text frame: $(grep '^frame ' "$WORK/sink.facts" || true)"
wait_for "$WORK/sink.facts" '^frame .* opcode=1 payload=text-two$' 100 ||
  fail "the sink peer did not receive the second text frame"
wait_for "$WORK/sink.facts" '^handshake .* x_test=sink-binary ' 10 ||
  fail "the sink handshake lost its headers: $(grep '^handshake ' "$WORK/sink.facts" || true)"
pass "2. ws sink sent two binary frames by default and two text frames when frame=text, with handshake headers"

# ---- 3. wss source with an explicit CA ------------------------------------
start_server "$TLS_PORT" tls --facts "$WORK/tls.facts" --token "$TOKEN" \
  --tls-cert "$WORK/server.crt" --tls-key "$WORK/server.key" \
  --expect-text subscribe --script '[{"type":"text","value":"secure-one"}]'
write_spec "$WORK/wss.json" "wss-source" \
  "{\"type\":\"ws\",\"url\":\"wss://127.0.0.1:$TLS_PORT/secure\",\"headers\":{\"Authorization\":\"Bearer $TOKEN\"},\"ca\":\"$WORK/server.crt\",\"send\":\"subscribe\"}" \
  '{"type":"stdout"}'
RUN_PID=$(start_source "$WORK/wss.json" "$WORK/wss-data" "wss")
for _ in $(seq 1 200); do
  grep -q '^secure-one$' "$WORK/wss.out" 2>/dev/null && break
  kill -0 "$RUN_PID" 2>/dev/null || break
  sleep 0.1
done
[ "$(cat "$WORK/wss.out" 2>/dev/null)" = "secure-one" ] ||
  fail "the wss source delivered: $(cat "$WORK/wss.out" 2>/dev/null) / $(cat "$WORK/wss.err" 2>/dev/null)"
kill -0 "$RUN_PID" 2>/dev/null || fail "the wss source exited: $(cat "$WORK/wss.err")"
wait_for "$WORK/tls.facts" '^handshake connection=1 path=/secure .* auth=1 ' 100 ||
  fail "the wss handshake did not carry the token: $(grep '^handshake ' "$WORK/tls.facts" || true)"
stop_pid "$RUN_PID"
RUN_PID=""
pass "3. wss source verified the explicit CA, authenticated its handshake, subscribed, and delivered a message"

# ---- 4. fail-closed validation -------------------------------------------
refuse_apply() { # name source-json sink-json expected-substring
  local name="$1" src="$2" sink="$3" want="$4"
  write_spec "$WORK/refuse-$name.json" "refuse-$name" "$src" "$sink"
  if "$EXE" pipeline apply -f "$WORK/refuse-$name.json" --data-dir "$WORK/refuse-$name" > "$WORK/refuse-$name.out" 2>&1; then
    fail "an invalid websocket spec was accepted: $name"
  fi
  grep -qF "$want" "$WORK/refuse-$name.out" ||
    fail "the '$name' refusal does not say '$want': $(cat "$WORK/refuse-$name.out")"
}
REFUSE_SRC='"type":"file","path":"/tmp/in"'
REFUSE_SINK='{"type":"stdout"}'
refuse_apply wss-no-ca \
  "{\"type\":\"ws\",\"url\":\"wss://127.0.0.1:$TLS_PORT/secure\"}" \
  "$REFUSE_SINK" "wss sources need ca"
refuse_apply ws-with-ca \
  "{\"type\":\"ws\",\"url\":\"ws://127.0.0.1:$SOURCE_PORT/x\",\"ca\":\"$WORK/server.crt\"}" \
  "$REFUSE_SINK" "ca is only valid for wss"
refuse_apply reserved-header \
  "{\"type\":\"ws\",\"url\":\"ws://127.0.0.1:$SOURCE_PORT/x\",\"headers\":{\"Upgrade\":\"websocket\"}}" \
  "$REFUSE_SINK" "ws handshake headers"
refuse_apply bad-url \
  "{\"type\":\"ws\",\"url\":\"http://127.0.0.1:$SOURCE_PORT/x\"}" \
  "$REFUSE_SINK" "ws urls look like"
refuse_apply bad-frame \
  "{$REFUSE_SRC}" "{\"type\":\"ws\",\"url\":\"ws://127.0.0.1:$SINK_PORT/x\",\"frame\":\"json\"}" "ws frame must be binary or text"
refuse_apply send-on-file '{"type":"file","path":"/tmp/in","send":"x"}' "$REFUSE_SINK" "only ws sources use the send field"
refuse_apply frame-on-stdout '{"type":"file","path":"/tmp/in"}' '{"type":"stdout","frame":"text"}' "only ws sinks use the frame field"
pass "4. missing CA, ca on ws, reserved handshake headers, bad URL/frame, and ws-only send/frame on other connectors are refused at apply"

echo "E2E-P170-WS-CONNECTOR: $PASS passed"
