#!/bin/bash
# E2E-P197-KAFKA-IDEMPOTENT: opt-in Kafka idempotent producer.
# The broker appends the first Produce batch and closes without replying;
# the sink retries with the same producer id/epoch/base sequence and the
# broker deduplicates it, so the topic holds the batch once (not twice).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p197.XXXXXX)"
PORT="${MOONFLUX_P197_PORT:-20050}"
PASS=0
PIDS=""
fail() { echo "E2E-P197-KAFKA-IDEMPOTENT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P197-KAFKA-IDEMPOTENT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in $PIDS; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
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

cat > "$WORK/in.jsonl" <<'JSON'
{"n":1}
{"n":2}
{"n":3}
JSON

python3 "$ROOT/scripts/kafka_test_broker.py" --listen "127.0.0.1:$PORT" \
  --topic out --drop-first-produce-response \
  --facts "$WORK/facts.txt" --received "$WORK/received.txt" \
  > "$WORK/broker.log" 2>&1 &
BPID=$!
PIDS="$BPID"
for _ in $(seq 1 50); do
  lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1 && break
  sleep 0.1
done
lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1 || { cat "$WORK/broker.log" >&2; fail "broker did not start"; }

cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p197"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p197-in"},
    "sink": {"type": "kafka", "url": "kafka://127.0.0.1:$PORT/out?acks=all&idempotent=true"}
  }
}
JSON

# Give the pipeline enough time to retry after the broker drops the first reply.
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out.txt" 2> "$WORK/err.txt" &
RPID=$!
PIDS="$BPID $RPID"
OK=no
for _ in $(seq 1 300); do
  if ! kill -0 "$RPID" 2>/dev/null; then
    wait "$RPID"; rc=$?
    [ "$rc" -eq 0 ] && OK=yes
    break
  fi
  sleep 0.1
done
[ "$OK" = "yes" ] || { tail -15 "$WORK/err.txt" >&2; cat "$WORK/facts.txt" >&2; fail "1: idempotent sink run did not recover after the dropped reply"; }
pass "1. the idempotent sink recovered from the dropped Produce response"

[ "$(wc -l < "$WORK/received.txt" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/received.txt" >&2; fail "2: broker stored duplicate records (expected 3)"; }
grep -qE '^initproducer id=[0-9]+ epoch=0$' "$WORK/facts.txt" ||
  { cat "$WORK/facts.txt" >&2; fail "2: broker never saw InitProducerId"; }
grep -qE '^produce dropped-response producer=[0-9]+ seq=0 base=0$' "$WORK/facts.txt" ||
  { cat "$WORK/facts.txt" >&2; fail "2: broker never dropped a response"; }
grep -qE '^produce duplicate producer=[0-9]+ epoch=0 seq=0 base=0$' "$WORK/facts.txt" ||
  { cat "$WORK/facts.txt" >&2; fail "2: retry was not deduplicated by producer sequence"; }
pass "2. InitProducerId was used, the retry reused sequence 0, and the broker stored 3 records once"

# A retry with acks=1 must be refused at apply: idempotence needs acks=all.
cat > "$WORK/bad.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p197-bad"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p197-bad"},
    "sink": {"type": "kafka", "url": "kafka://127.0.0.1:$PORT/out?acks=1&idempotent=true"}
  }
}
JSON
if "$EXE" pipeline apply --file "$WORK/bad.json" --data-dir "$WORK/d2" > "$WORK/bad.out" 2>&1; then
  fail "3: idempotent with acks=1 was accepted at apply"
fi
grep -q "kafka urls look like" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: refusal does not name the invalid URL shape"; }
pass "3. idempotent without acks=all is refused at apply"

echo "E2E-P197-KAFKA-IDEMPOTENT: $PASS/3 passed"
