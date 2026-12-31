#!/bin/bash
# E2E-P166-MQTT-HARDENING: MQTT 3.1.1 client hardening.
#
#   1. mqtts:// with an explicit CA: CONNECT carries a last will (topic,
#      payload, QoS 1, retain), SUBSCRIBE asks for QoS 1, inbound QoS 1
#      PUBLISH is PUBACKed, and after the broker closes the first session the
#      source reconnects and receives the second message.
#   2. The sink publishes over mqtts with QoS 1 and retain, and waits for
#      PUBACK for both records (packet ids 1 and 2).
#   3. A TLS URL without ?ca= is refused at apply; a wrong trust anchor fails
#      the TLS handshake rather than silently connecting.
#
# The peer is the independent scripts/mqtt_test_broker.py (standard library
# MQTT bytes, plus TLS); assertions are on the broker's wire facts.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p166.XXXXXX)"
PORT="${MOONFLUX_P166_PORT:-20010}"
PASS=0
BROKER_PID=""
RUN_PID=""
PIDS=""

fail() { echo "E2E-P166-MQTT-HARDENING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P166-MQTT-HARDENING PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $RUN_PID $BROKER_PID $PIDS; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in $RUN_PID $BROKER_PID $PIDS; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the fixture"
command -v openssl > /dev/null 2>&1 || fail "openssl is required to mint test certificates"
if lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $PORT is already in use"
fi

wait_for() { # file text [tenths] — a bounded readiness poll, never a fixed sleep
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_count() { # file pattern count [tenths]
  local i=0 n=0
  while [ "$i" -lt "${4:-150}" ]; do
    n=$(grep -cE "$2" "$1" 2>/dev/null || true)
    [ "${n:-0}" -ge "$3" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
write_spec() { # path name source-json sink-json
  printf '{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"%s"},"spec":{"source":%s,"topic":{"name":"%s-events"},"sink":%s}}\n' \
    "$2" "$3" "$2" "$4" > "$1"
}

# ---- certificates: one good for 127.0.0.1, one unrelated trust anchor ------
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
  fail "could not mint the server certificate"
cat > "$WORK/other.cnf" <<'CNF'
[req]
prompt = no
distinguished_name = dn
x509_extensions = v3
[dn]
CN = not-our-server
[v3]
basicConstraints = critical,CA:TRUE
keyUsage = critical,digitalSignature,keyEncipherment,keyCertSign
extendedKeyUsage = serverAuth
subjectAltName = DNS:not-our-server
CNF
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -config "$WORK/other.cnf" \
  -keyout "$WORK/other.key" -out "$WORK/other.crt" > /dev/null 2>&1 ||
  fail "could not mint the wrong trust anchor"

# ---- start the TLS broker ------------------------------------------------
python3 "$ROOT/scripts/mqtt_test_broker.py" --listen "127.0.0.1:$PORT" \
  --publish sensors:alpha --publish sensors:beta \
  --facts "$WORK/facts.txt" --received "$WORK/received.txt" \
  --push-qos 1 --drop-after-ack \
  --tls-cert "$WORK/server.crt" --tls-key "$WORK/server.key" \
  > "$WORK/broker.log" 2>&1 &
BROKER_PID=$!
for _ in $(seq 1 80); do
  grep -q "mqtt test broker listening" "$WORK/broker.log" 2>/dev/null && break
  sleep 0.1
done
grep -q "mqtt test broker listening" "$WORK/broker.log" ||
  { cat "$WORK/broker.log"; fail "the TLS broker never listened"; }

# ---- 1. TLS source: will, QoS 1, PUBACK, reconnect after the broker drops --
write_spec "$WORK/source.json" "mqtt-source" \
  "{\"type\":\"mqtt\",\"url\":\"mqtts://127.0.0.1:$PORT/sensors?ca=$WORK/server.crt&qos=1&will_topic=status/source&will_payload=gone&will_qos=1&will_retain=1\"}" \
  '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/source.json" --data-dir "$WORK/source" > "$WORK/source.apply" 2>&1 ||
  { cat "$WORK/source.apply"; fail "applying the TLS MQTT source failed"; }
"$EXE" pipeline run --data-dir "$WORK/source" > "$WORK/source.out" 2> "$WORK/source.err" &
RUN_PID=$!
for _ in $(seq 1 160); do
  grep -q '^beta$' "$WORK/source.out" 2>/dev/null && break
  kill -0 "$RUN_PID" 2>/dev/null || break
  sleep 0.1
done
grep -q '^alpha$' "$WORK/source.out" 2>/dev/null ||
  fail "the TLS source never delivered alpha: $(cat "$WORK/source.out") / $(cat "$WORK/source.err")"
grep -q '^beta$' "$WORK/source.out" 2>/dev/null ||
  fail "the TLS source did not reconnect and deliver beta: $(cat "$WORK/source.out") / $(cat "$WORK/source.err")"
[ "$(cat "$WORK/source.out")" = "$(printf 'alpha\nbeta')" ] ||
  fail "the TLS source output is not exactly alpha+beta: $(cat "$WORK/source.out")"
kill -0 "$RUN_PID" 2>/dev/null || fail "the streaming source exited: $(cat "$WORK/source.err")"
kill "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""

connects=$(grep -c '^connect client_id=moonflux-source-' "$WORK/facts.txt" 2>/dev/null || true)
[ "${connects:-0}" -ge 2 ] ||
  fail "the source did not reconnect after the broker closed it (connects=$connects)"
grep -q '^subscribe_qos topic=sensors requested=1$' "$WORK/facts.txt" ||
  fail "the subscription did not request QoS 1: $(cat "$WORK/facts.txt")"
grep -q '^connect_will .*will_topic=status/source will_payload=gone will_qos=1 will_retain=1' "$WORK/facts.txt" ||
  fail "the CONNECT last-will facts are missing: $(cat "$WORK/facts.txt")"
acks=$(grep -c '^puback packet_id=1$' "$WORK/facts.txt" 2>/dev/null || true)
[ "${acks:-0}" -ge 2 ] || fail "the source did not PUBACK both inbound QoS 1 messages (acks=$acks)"
pass "1. mqtts source sent a will, subscribed QoS 1, PUBACKed both messages, and reconnected for beta"

# ---- 2. TLS sink: QoS 1 publish + PUBACK + retain --------------------------
printf 'out-one\nout-two\n' > "$WORK/out.txt"
write_spec "$WORK/sink.json" "mqtt-sink" \
  "{\"type\":\"file\",\"path\":\"$WORK/out.txt\"}" \
  "{\"type\":\"mqtt\",\"url\":\"mqtts://127.0.0.1:$PORT/commands?ca=$WORK/server.crt&qos=1&retain=1\"}"
"$EXE" pipeline apply -f "$WORK/sink.json" --data-dir "$WORK/sink" > "$WORK/sink.apply" 2>&1 ||
  { cat "$WORK/sink.apply"; fail "applying the TLS MQTT sink failed"; }
"$EXE" pipeline run --data-dir "$WORK/sink" > /dev/null 2> "$WORK/sink.err" ||
  fail "the TLS MQTT sink run failed: $(cat "$WORK/sink.err")"
wait_count "$WORK/received.txt" '^out-(one|two)$' 2 100 ||
  fail "the broker did not receive both sink values: $(cat "$WORK/received.txt" 2>/dev/null)"
[ "$(cat "$WORK/received.txt" 2>/dev/null)" = "$(printf 'out-one\nout-two')" ] ||
  fail "the broker received: $(cat "$WORK/received.txt" 2>/dev/null)"
grep -q '^publish_detail topic=commands qos=1 retain=1 packet_id=1$' "$WORK/facts.txt" ||
  fail "the first sink publish was not QoS 1/retained with packet id 1: $(cat "$WORK/facts.txt")"
grep -q '^publish_detail topic=commands qos=1 retain=1 packet_id=2$' "$WORK/facts.txt" ||
  fail "the second sink publish did not use the next packet id: $(cat "$WORK/facts.txt")"
pass "2. mqtts sink published both records at QoS 1 with retain, waiting for each PUBACK"

# ---- 3. TLS validation is fail-closed -------------------------------------
write_spec "$WORK/noca.json" "mqtt-noca" \
  "{\"type\":\"mqtt\",\"url\":\"mqtts://127.0.0.1:$PORT/sensors\"}" \
  '{"type":"stdout"}'
if "$EXE" pipeline apply -f "$WORK/noca.json" --data-dir "$WORK/noca" > "$WORK/noca.out" 2>&1; then
  fail "mqtts without ?ca= was accepted at apply"
fi
grep -q 'mqtt urls look like' "$WORK/noca.out" ||
  fail "the missing-CA refusal does not name the URL shape: $(cat "$WORK/noca.out")"
write_spec "$WORK/badca.json" "mqtt-badca" \
  "{\"type\":\"mqtt\",\"url\":\"mqtts://127.0.0.1:$PORT/sensors?ca=$WORK/other.crt\"}" \
  '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/badca.json" --data-dir "$WORK/badca" > "$WORK/badca.apply" 2>&1 ||
  { cat "$WORK/badca.apply"; fail "applying the wrong-CA spec failed at the wrong layer"; }
if "$EXE" pipeline run --data-dir "$WORK/badca" > "$WORK/badca.out" 2> "$WORK/badca.err"; then
  fail "an MQTT TLS connection with the wrong trust anchor succeeded"
fi
grep -qi 'TLS' "$WORK/badca.err" ||
  fail "the wrong-CA failure does not name TLS: $(cat "$WORK/badca.err")"
pass "3. mqtts without a CA is refused at apply; a wrong CA fails TLS instead of connecting"

echo "E2E-P166-MQTT-HARDENING: $PASS passed"
