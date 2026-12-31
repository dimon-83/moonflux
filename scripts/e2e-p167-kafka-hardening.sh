#!/bin/bash
# E2E-P167-KAFKA-HARDENING: Kafka interop hardening (TLS/SASL, acks, headers).
#
#   1. kafkas:// with an explicit CA and SASL/PLAIN: a sink produces with
#      acks=all, a source consumes the same records over TLS+SASL.
#   2. acks=0: the broker stores the records and sends no response; the
#      client must succeed without waiting for one.
#   3. headers: a seeded broker serves records with record headers; a
#      Kafka source -> Kafka sink pipeline carries them to a second broker,
#      whose facts assert the exact keys/values.
#   4. TLS/SASL validation fails closed: missing CA, SASL over plaintext,
#      missing credentials (all at apply), wrong CA and wrong password at
#      run time.
#
# The peer is scripts/kafka_test_broker.py (independent Python wire
# implementation; supports TLS, SASL/PLAIN, acks=0, headers, seed data).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p167.XXXXXX)"
SECURE_PORT="${MOONFLUX_P167_SECURE_PORT:-20020}"
PLAIN_PORT="${MOONFLUX_P167_PLAIN_PORT:-20022}"
SEED_PORT="${MOONFLUX_P167_SEED_PORT:-20023}"
PASS=0
PIDS=""
RUN_PID=""

fail() { echo "E2E-P167-KAFKA-HARDENING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P167-KAFKA-HARDENING PASS: $*"; PASS=$((PASS + 1)); }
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
command -v openssl > /dev/null 2>&1 || fail "openssl is required to mint test certificates"
for port in "$SECURE_PORT" "$PLAIN_PORT" "$SEED_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use"
  fi
done

wait_for() { # file text [tenths]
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
start_broker() { # port name args...
  local port="$1" name="$2"
  shift 2
  python3 "$ROOT/scripts/kafka_test_broker.py" --listen "127.0.0.1:$port" \
    --topic events "$@" > "$WORK/$name.broker.log" 2>&1 &
  local pid=$!
  PIDS="$PIDS $pid"
  local i=0
  while [ "$i" -lt 100 ]; do
    grep -q "kafka test broker listening" "$WORK/$name.broker.log" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  cat "$WORK/$name.broker.log" >&2
  fail "the kafka broker '$name' never listened on $port"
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

start_broker "$SECURE_PORT" secure \
  --facts "$WORK/secure.facts" --received "$WORK/secure.received" \
  --tls-cert "$WORK/server.crt" --tls-key "$WORK/server.key" \
  --sasl-plain alice:secret

# ---- 1. TLS + SASL/PLAIN round trip, with acks=all ------------------------
printf 'one\ntwo\n' > "$WORK/in.txt"
write_spec "$WORK/sink.json" "kafka-secure-sink" \
  "{\"type\":\"file\",\"path\":\"$WORK/in.txt\"}" \
  "{\"type\":\"kafka\",\"url\":\"kafkas://alice:secret@127.0.0.1:$SECURE_PORT/events?ca=$WORK/server.crt&sasl=plain&acks=all\"}"
"$EXE" pipeline apply -f "$WORK/sink.json" --data-dir "$WORK/secure-sink" > "$WORK/sink.apply" 2>&1 ||
  { cat "$WORK/sink.apply"; fail "applying the TLS+SASL Kafka sink failed"; }
"$EXE" pipeline run --data-dir "$WORK/secure-sink" > /dev/null 2> "$WORK/sink.err" ||
  fail "the TLS+SASL Kafka sink run failed: $(cat "$WORK/sink.err")"
wait_count "$WORK/secure.received" '^[[:space:]]*(one|two)$' 2 100 ||
  fail "the secure broker did not receive both records: $(cat "$WORK/secure.received" 2>/dev/null)"
[ "$(cut -f2 "$WORK/secure.received" 2>/dev/null)" = "$(printf 'one\ntwo')" ] ||
  fail "the secure broker received: $(cat "$WORK/secure.received" 2>/dev/null)"
grep -q '^tls handshake=ok$' "$WORK/secure.facts" ||
  fail "the broker never logged a successful TLS handshake: $(cat "$WORK/secure.facts")"
grep -q '^sasl_handshake mechanism=PLAIN$' "$WORK/secure.facts" ||
  fail "the broker never saw the SASL/PLAIN handshake: $(cat "$WORK/secure.facts")"
grep -q '^sasl_auth user=alice$' "$WORK/secure.facts" ||
  fail "the broker never authenticated alice: $(cat "$WORK/secure.facts")"
grep -qE '^produce topic=events partition=0 acks=-1 records=2 base=[0-9]+' "$WORK/secure.facts" ||
  fail "the sink did not produce with acks=all (-1): $(grep produce "$WORK/secure.facts" || true)"

write_spec "$WORK/source.json" "kafka-secure-source" \
  "{\"type\":\"kafka\",\"url\":\"kafkas://alice:secret@127.0.0.1:$SECURE_PORT/events?ca=$WORK/server.crt&sasl=plain\"}" \
  '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/source.json" --data-dir "$WORK/secure-source" > "$WORK/source.apply" 2>&1 ||
  { cat "$WORK/source.apply"; fail "applying the TLS+SASL Kafka source failed"; }
"$EXE" pipeline run --data-dir "$WORK/secure-source" > "$WORK/source.out" 2> "$WORK/source.err" &
RUN_PID=$!
for _ in $(seq 1 160); do
  grep -q '^two$' "$WORK/source.out" 2>/dev/null && break
  kill -0 "$RUN_PID" 2>/dev/null || break
  sleep 0.1
done
grep -q '^one$' "$WORK/source.out" 2>/dev/null ||
  fail "the TLS+SASL source never delivered one: $(cat "$WORK/source.out") / $(cat "$WORK/source.err")"
[ "$(cat "$WORK/source.out")" = "$(printf 'one\ntwo')" ] ||
  fail "the TLS+SASL source delivered: $(cat "$WORK/source.out")"
kill -0 "$RUN_PID" 2>/dev/null || fail "the Kafka source exited instead of streaming: $(cat "$WORK/source.err")"
kill "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
sasl_count=$(grep -c '^sasl_auth user=alice$' "$WORK/secure.facts" 2>/dev/null || true)
[ "${sasl_count:-0}" -ge 2 ] ||
  fail "the source did not re-authenticate over SASL/PLAIN (authentications=$sasl_count)"
pass "1. kafkas+SASL source and sink authenticated, produced acks=all, and consumed over TLS"

# ---- 2. acks=0: fire and forget, no response frame ------------------------
start_broker "$PLAIN_PORT" plain \
  --facts "$WORK/plain.facts" --received "$WORK/plain.received"
printf 'zero-one\nzero-two\n' > "$WORK/in0.txt"
write_spec "$WORK/acks0.json" "kafka-acks0" \
  "{\"type\":\"file\",\"path\":\"$WORK/in0.txt\"}" \
  "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$PLAIN_PORT/events?acks=0\"}"
"$EXE" pipeline apply -f "$WORK/acks0.json" --data-dir "$WORK/acks0" > "$WORK/acks0.apply" 2>&1 ||
  { cat "$WORK/acks0.apply"; fail "applying the acks=0 spec failed"; }
"$EXE" pipeline run --data-dir "$WORK/acks0" > /dev/null 2> "$WORK/acks0.err" ||
  fail "the acks=0 sink run failed: $(cat "$WORK/acks0.err")"
wait_count "$WORK/plain.received" '^[[:space:]]*zero-(one|two)$' 2 100 ||
  fail "the plain broker did not receive both acks=0 records: $(cat "$WORK/plain.received" 2>/dev/null)"
grep -qE '^produce topic=events partition=0 acks=0 records=2 base=[0-9]+' "$WORK/plain.facts" ||
  fail "the broker did not see acks=0: $(grep produce "$WORK/plain.facts" || true)"
if grep -q '^error ' "$WORK/plain.facts"; then
  fail "the acks=0 broker reported an error: $(grep '^error ' "$WORK/plain.facts")"
fi
pass "2. acks=0 completed without waiting for a produce response and the broker stored both records"

# ---- 3. record headers survive Kafka -> Kafka -----------------------------
cat > "$WORK/seed.json" <<'JSON'
[{"key":"k1","value":"one","timestamp":1000,"headers":[["trace-id","abc123"],["tenant","alpha"]]},
 {"key":"k2","value":"two","timestamp":1001,"headers":[["trace-id","def456"]]}]
JSON
start_broker "$SEED_PORT" seed \
  --facts "$WORK/seed.facts" --received "$WORK/seed.received" --seed-json "$WORK/seed.json"
wait_for "$WORK/seed.facts" "seed records=2" 50 ||
  fail "the seed broker did not seed its records: $(cat "$WORK/seed.facts" 2>/dev/null)"
write_spec "$WORK/headers.json" "kafka-headers" \
  "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$SEED_PORT/events\"}" \
  "{\"type\":\"kafka\",\"url\":\"kafkas://alice:secret@127.0.0.1:$SECURE_PORT/events?ca=$WORK/server.crt&sasl=plain&acks=all\"}"
"$EXE" pipeline apply -f "$WORK/headers.json" --data-dir "$WORK/headers" > "$WORK/headers.apply" 2>&1 ||
  { cat "$WORK/headers.apply"; fail "applying the header-preserving pipeline failed"; }
"$EXE" pipeline run --data-dir "$WORK/headers" > /dev/null 2> "$WORK/headers.err" &
RUN_PID=$!
for _ in $(seq 1 200); do
  grep -qF 'headers key=k2 value=two headers=trace-id=def456' "$WORK/secure.facts" 2>/dev/null && break
  kill -0 "$RUN_PID" 2>/dev/null || break
  sleep 0.1
done
grep -qF 'headers key=k1 value=one headers=trace-id=abc123,tenant=alpha' "$WORK/secure.facts" ||
  fail "the first record's headers did not survive: $(grep '^headers ' "$WORK/secure.facts" || true) / $(cat "$WORK/headers.err")"
grep -qF 'headers key=k2 value=two headers=trace-id=def456' "$WORK/secure.facts" ||
  fail "the second record's headers did not survive: $(grep '^headers ' "$WORK/secure.facts" || true) / $(cat "$WORK/headers.err")"
kill -0 "$RUN_PID" 2>/dev/null || fail "the header-preserving Kafka source exited: $(cat "$WORK/headers.err")"
kill "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
pass "3. Kafka source -> Kafka sink preserved both record headers byte for byte"

# ---- 4. TLS/SASL fail-closed ---------------------------------------------
refuse_apply() { # name url
  local path="$WORK/refuse-$1.json"
  write_spec "$path" "kafka-refuse-$1" \
    "{\"type\":\"kafka\",\"url\":\"$2\"}" '{"type":"stdout"}'
  if "$EXE" pipeline apply -f "$path" --data-dir "$WORK/refuse-$1" > "$WORK/refuse-$1.out" 2>&1; then
    fail "invalid Kafka URL was accepted at apply: $2"
  fi
  grep -q 'kafka urls look like' "$WORK/refuse-$1.out" ||
    fail "apply refusal for '$2' does not name the URL shape: $(cat "$WORK/refuse-$1.out")"
}
refuse_apply noca "kafkas://127.0.0.1:$SECURE_PORT/events"
refuse_apply saslplain "kafka://alice:secret@127.0.0.1:$SECURE_PORT/events?sasl=plain"
refuse_apply nocreds "kafkas://127.0.0.1:$SECURE_PORT/events?ca=$WORK/server.crt&sasl=plain"

write_spec "$WORK/badca.json" "kafka-badca" \
  "{\"type\":\"kafka\",\"url\":\"kafkas://alice:secret@127.0.0.1:$SECURE_PORT/events?ca=$WORK/other.crt&sasl=plain\"}" \
  '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/badca.json" --data-dir "$WORK/badca" > "$WORK/badca.apply" 2>&1 ||
  { cat "$WORK/badca.apply"; fail "the wrong-CA spec failed at apply instead of at TLS"; }
if "$EXE" pipeline run --data-dir "$WORK/badca" > "$WORK/badca.out" 2> "$WORK/badca.err"; then
  fail "a Kafka TLS connection with the wrong trust anchor succeeded"
fi
grep -qi 'TLS' "$WORK/badca.err" ||
  fail "the wrong-CA failure does not name TLS: $(cat "$WORK/badca.err")"

write_spec "$WORK/badpass.json" "kafka-badpass" \
  "{\"type\":\"kafka\",\"url\":\"kafkas://alice:wrong@127.0.0.1:$SECURE_PORT/events?ca=$WORK/server.crt&sasl=plain\"}" \
  '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/badpass.json" --data-dir "$WORK/badpass" > "$WORK/badpass.apply" 2>&1 ||
  { cat "$WORK/badpass.apply"; fail "the wrong-password spec failed at apply"; }
if "$EXE" pipeline run --data-dir "$WORK/badpass" > "$WORK/badpass.out" 2> "$WORK/badpass.err"; then
  fail "Kafka SASL/PLAIN accepted the wrong password"
fi
grep -q 'SASL/PLAIN' "$WORK/badpass.err" ||
  fail "the wrong-password failure does not name SASL/PLAIN: $(cat "$WORK/badpass.err")"
pass "4. missing CA, SASL over plaintext, and missing credentials are refused at apply; wrong CA and wrong password fail closed"

echo "E2E-P167-KAFKA-HARDENING: $PASS passed"
