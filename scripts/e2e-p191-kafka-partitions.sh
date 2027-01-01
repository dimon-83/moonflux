#!/bin/bash
# E2E-P191-KAFKA-PARTITIONS: explicit multi-partition Kafka source.
#  1. partitions=2,0,1 reads all three partitions from a multi-partition broker
#  2. the same URLs under ?group= expand into one single-partition member per
#     partition and read all records
#  3. partition/partitions conflict and partitions=all refused
#  4. ?partitions= on a Kafka sink is refused
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p191.XXXXXX)"
PORT="${MOONFLUX_P191_PORT:-20040}"
PASS=0
PIDS=""

fail() { echo "E2E-P191-KAFKA-PARTITIONS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P191-KAFKA-PARTITIONS PASS: $*"; PASS=$((PASS + 1)); }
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

cat > "$WORK/seed.json" <<'JSON'
[
  {"key":"a1","value":"a1","partition":0,"timestamp":1},
  {"key":"a2","value":"a2","partition":0,"timestamp":2},
  {"key":"b1","value":"b1","partition":1,"timestamp":3},
  {"key":"c1","value":"c1","partition":2,"timestamp":4},
  {"key":"c2","value":"c2","partition":2,"timestamp":5}
]
JSON

python3 "$ROOT/scripts/kafka_test_broker.py" --listen "127.0.0.1:$PORT" \
  --topic events --partitions 3 --seed-json "$WORK/seed.json" \
  --facts "$WORK/facts.txt" --received "$WORK/received.txt" \
  > "$WORK/broker.log" 2>&1 &
BPID=$!
PIDS="$BPID"
for _ in $(seq 1 50); do
  lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1 && break
  sleep 0.1
done
lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1 || { cat "$WORK/broker.log" >&2; fail "broker did not start"; }

write_spec() {
  printf '{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"%s"},"spec":{"source":%s,"topic":{"name":"%s-events"},"sink":%s}}\n' \
    "$1" "$2" "$1" "$3" > "$WORK/$1.json"
}

wait_lines() { # file n [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    [ "$(wc -l < "$1" 2>/dev/null | tr -d ' ')" = "$2" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}

# ---- 1. non-group multi-partition source ----
write_spec "multi" \
  "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$PORT/events?partitions=2,0,1&from=earliest\"}" \
  '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/multi.json" --data-dir "$WORK/multi" > "$WORK/multi.apply" 2>&1 ||
  { cat "$WORK/multi.apply" >&2; fail "1: apply failed"; }
"$EXE" pipeline run --data-dir "$WORK/multi" > "$WORK/multi.out" 2> "$WORK/multi.err" &
RUN_PID=$!
PIDS="$BPID $RUN_PID"
wait_lines "$WORK/multi.out" 5 200 || { cat "$WORK/multi.out" >&2; tail -5 "$WORK/multi.err" >&2; fail "1: expected 5 records from 3 partitions"; }
got="$(sort "$WORK/multi.out" | tr '\n' ',')"
[ "$got" = "a1,a2,b1,c1,c2," ] || { cat "$WORK/multi.out" >&2; fail "1: wrong multi-partition records"; }
kill -0 "$RUN_PID" 2>/dev/null || fail "1: a kafka source must keep streaming"
kill "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
pass "1. partitions=2,0,1 read all records from all three partitions and stayed streaming"

# ---- 2. group mode: one member per partition, same group ----
GURL="kafka://127.0.0.1:$PORT/events?partitions=0,1,2&group=p191&from=earliest&session_timeout_ms=2000&rebalance_timeout_ms=3000&heartbeat_ms=500"
write_spec "grouped" "{\"type\":\"kafka\",\"url\":\"$GURL\"}" '{"type":"stdout"}'
"$EXE" pipeline apply -f "$WORK/grouped.json" --data-dir "$WORK/grouped" > "$WORK/grouped.apply" 2>&1 ||
  { cat "$WORK/grouped.apply" >&2; fail "2: apply failed"; }
"$EXE" pipeline run --data-dir "$WORK/grouped" > "$WORK/grouped.out" 2> "$WORK/grouped.err" &
RUN_PID=$!
PIDS="$BPID $RUN_PID"
wait_lines "$WORK/grouped.out" 5 300 || { cat "$WORK/grouped.out" >&2; tail -15 "$WORK/grouped.err" >&2; fail "2: group multi-partition source did not read all records"; }
got="$(sort "$WORK/grouped.out" | tr '\n' ',')"
[ "$got" = "a1,a2,b1,c1,c2," ] || { cat "$WORK/grouped.out" >&2; fail "2: wrong group multi-partition records"; }
grep -qE "joingroup group=p191 .* protocol=single-partition" "$WORK/facts.txt" ||
  fail "2: the broker never saw group joins"
kill "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
pass "2. {group} multi-partition source joined as per-partition members and read all records"

# ---- 3. URL conflict / all refused at apply ----
write_spec "conflict" \
  "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$PORT/events?partitions=0,1&partition=0\"}" \
  '{"type":"stdout"}'
if "$EXE" pipeline apply -f "$WORK/conflict.json" --data-dir "$WORK/conflict" > "$WORK/conflict.out" 2>&1; then
  fail "3: partition+partitions conflict was accepted"
fi
grep -q "kafka urls look like" "$WORK/conflict.out" ||
  fail "3: conflict refusal does not say why: $(cat "$WORK/conflict.out")"
write_spec "all" \
  "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$PORT/events?partitions=all\"}" \
  '{"type":"stdout"}'
if "$EXE" pipeline apply -f "$WORK/all.json" --data-dir "$WORK/all" > "$WORK/all.out" 2>&1; then
  fail "3: partitions=all was accepted without an explicit list"
fi
grep -q "kafka urls look like" "$WORK/all.out" ||
  fail "3: partitions=all refusal does not say how: $(cat "$WORK/all.out")"
pass "3. partition/partitions conflict and partitions=all are refused at apply"

# ---- 4. partitions on a Kafka sink is refused ----
write_spec "sinkbad" '{"type":"file","path":"'"$WORK"'/in.jsonl"}' \
  "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$PORT/out?partitions=0,1\"}"
printf 'x\n' > "$WORK/in.jsonl"
if "$EXE" pipeline apply -f "$WORK/sinkbad.json" --data-dir "$WORK/sinkbad" > "$WORK/sinkbad.apply" 2>&1; then
  fail "4: a Kafka sink with partitions= succeeded at apply"
fi
grep -q "only valid for a source" "$WORK/sinkbad.apply" ||
  fail "4: sink refusal does not say why: $(cat "$WORK/sinkbad.apply")"
pass "4. partitions= on a Kafka sink is refused"

echo "E2E-P191-KAFKA-PARTITIONS: $PASS/4 passed"
