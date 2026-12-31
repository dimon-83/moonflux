#!/bin/bash
# E2E-P85-CLUSTER-TOPIC-EXTRA-DLQ:
#   1. cluster-data mode: cluster topic primary + cluster topic extra join.
#      Both sides read from cluster leaders (no local topic copy); join state
#      and the extra cursor live in the cluster state topic. A --resume re-run
#      reads only the new rows.
#   2. cluster-data mode dead-letter: a bad record on a cluster topic is
#      written to a cluster DLQ topic by the unified BatchDelivery path while
#      good records reach the sink.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p85.XXXXXX)"
SC_PORT="${MOONFLUX_P85_SC_PORT:-20584}"
METRICS_PORT="${MOONFLUX_P85_METRICS_PORT:-20585}"
NODE_PORT="${MOONFLUX_P85_NODE_PORT:-20586}"
PASS=0
RUN_PID=""

fail() { echo "E2E-P85-CLUSTER-TOPIC-EXTRA-DLQ FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P85-CLUSTER-TOPIC-EXTRA-DLQ PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$WORK" ] && { GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh"; sleep 0.2; rm -rf "$WORK"; }
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_listen() {
  local port="$1" i=0
  while [ "$i" -lt 80 ]; do
    lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
SC="127.0.0.1:$SC_PORT"
stop_run() {
  kill -TERM "$1" 2>/dev/null
  local i=0
  while [ "$i" -lt 120 ] && kill -0 "$1" 2>/dev/null; do sleep 0.1; i=$((i + 1)); done
  kill -0 "$1" 2>/dev/null && { kill -9 "$1" 2>/dev/null; return 1; }
  return 0
}
wait_out() {
  local i=0
  while [ "$i" -lt 160 ]; do
    grep -q "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
leader_of() { "$EXE" cluster leader --topic "$1" --remote "$SC" 2>/dev/null; }
read_topic() { "$EXE" consume --topic "$1" --from 0 --max 100 --remote "$2" 2>&1; }

"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" --metrics-listen "127.0.0.1:$METRICS_PORT" \
  > "$WORK/sc.log" 2>&1 &
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "control plane did not start"; }
"$EXE" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$WORK/n1" --sc "$SC" \
  > "$WORK/n1.log" 2>&1 &
wait_listen "$NODE_PORT" || { cat "$WORK/n1.log"; fail "data node did not start"; }
sleep 2
for t in p85-left p85-right p85-state p85-bad p85-bad-state p85-dlq; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 --remote "$SC" \
    > /dev/null 2>&1 || { cat "$WORK/sc.log" >&2; fail "could not declare $t"; }
done
sleep 1
LEFT_LEADER="$(leader_of p85-left)"; RIGHT_LEADER="$(leader_of p85-right)"
STATE_LEADER="$(leader_of p85-state)"; BAD_LEADER="$(leader_of p85-bad)"
DLQ_LEADER="$(leader_of p85-dlq)"
[ -n "$LEFT_LEADER" ] && [ -n "$RIGHT_LEADER" ] && [ -n "$STATE_LEADER" ] ||
  fail "leg 1 topics have no host"
[ -n "$BAD_LEADER" ] && [ -n "$DLQ_LEADER" ] || fail "leg 2 topics have no host"

printf '{"id":"a","ts":0}\n' > "$WORK/left1.jsonl"
printf '{"id":"a","ts":500}\n' > "$WORK/right1.jsonl"
"$EXE" produce --topic p85-left --file "$WORK/left1.jsonl" --remote "$LEFT_LEADER" > /dev/null 2>&1 ||
  fail "produce left1 failed"
"$EXE" produce --topic p85-right --file "$WORK/right1.jsonl" --remote "$RIGHT_LEADER" > /dev/null 2>&1 ||
  fail "produce right1 failed"

cat > "$WORK/spec-join.json" <<'JSON'
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p85-topic"},
  "spec": {
    "source": {"type": "topic", "name": "p85-left", "from": "beginning"},
    "sources": {"rights": {"type": "topic", "name": "p85-right", "from": "beginning"}},
    "topic": {"name": "p85-left"},
    "state": {"topic": "p85-state"},
    "transforms": [
      {"type": "join", "right": "rights", "how": "inner",
       "on": "left.payload.id == right.payload.id", "window_ms": 1000,
       "left_key": "payload.id", "right_key": "payload.id",
       "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
      {"type": "mbel-record", "project": {"l": "payload.left.ts", "r": "payload.right.ts"}}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON

# ---- 1. cluster topic primary + cluster topic extra ----
"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-join.json" --resume \
  > "$WORK/out1.txt" 2> "$WORK/err1.txt" &
RUN_PID=$!
wait_out "$WORK/out1.txt" '{"l":0,"r":500}' ||
  { tail -15 "$WORK/err1.txt" >&2; fail "1: cluster topic extra join did not match"; }
sleep 1.2
stop_run "$RUN_PID" || { cat "$WORK/err1.txt" >&2; fail "1: run did not stop"; }
RUN_PID=""
STATE="$(read_topic p85-state "$STATE_LEADER")"
echo "$STATE" | grep -q "__moonflux_host__/join/p85-topic/0/wm" ||
  { echo "$STATE" >&2; fail "1: join watermark absent from cluster state topic"; }
echo "$STATE" | grep -q "__moonflux_host__/source/p85-topic/rights" ||
  { echo "$STATE" >&2; fail "1: extra topic cursor absent from cluster state topic"; }
pass "1. cluster topic extra join matched {l:0,r:500} and persisted join state + extra cursor in cluster state"

# restart: new left/right rows; --resume uses state progress and saved cursor
printf '{"id":"a","ts":3000}\n' > "$WORK/left2.jsonl"
printf '{"id":"a","ts":3200}\n' > "$WORK/right2.jsonl"
"$EXE" produce --topic p85-left --file "$WORK/left2.jsonl" --remote "$LEFT_LEADER" > /dev/null 2>&1 ||
  fail "produce left2 failed"
"$EXE" produce --topic p85-right --file "$WORK/right2.jsonl" --remote "$RIGHT_LEADER" > /dev/null 2>&1 ||
  fail "produce right2 failed"
"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-join.json" --resume \
  > "$WORK/out2.txt" 2> "$WORK/err2.txt" &
RUN_PID=$!
wait_out "$WORK/out2.txt" '{"l":3000,"r":3200}' ||
  { tail -15 "$WORK/err2.txt" >&2; fail "1b: resume did not match the new cluster rows"; }
sleep 1.2
stop_run "$RUN_PID" || { cat "$WORK/err2.txt" >&2; fail "1b: run did not stop"; }
RUN_PID=""
python3 - "$WORK/out2.txt" <<'PY' || fail "1b: resume replayed old rows or missed the new match"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"l": 3000, "r": 3200}], rows
PY
pass "1b. --resume continued from the cluster state progress/cursor and emitted only {l:3000,r:3200}"

# ---- 2. cluster DLQ writing ----
cat > "$WORK/bad.jsonl" <<'EOF'
{"id":"a","v":1}
not json
{"id":"b","v":2}
EOF
"$EXE" produce --topic p85-bad --file "$WORK/bad.jsonl" --remote "$BAD_LEADER" > /dev/null 2>&1 ||
  fail "produce bad records failed"
cat > "$WORK/spec-dlq.json" <<'JSON'
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p85-bad"},
  "spec": {
    "source": {"type": "topic", "name": "p85-bad", "from": "beginning"},
    "topic": {"name": "p85-bad"},
    "state": {"topic": "p85-bad-state"},
    "dead_letter": {"topic": "p85-dlq"},
    "transforms": [
      {"type": "mbel-record", "filter": "payload.v > 0", "on_error": "dead_letter",
       "project": {"id": "payload.id"}}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON
"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-dlq.json" \
  > "$WORK/dlq-out.txt" 2> "$WORK/dlq-err.txt" &
RUN_PID=$!
wait_out "$WORK/dlq-out.txt" '{"id":"b"}' ||
  { tail -15 "$WORK/dlq-err.txt" >&2; fail "2: cluster DLQ run did not deliver good records"; }
sleep 1.0
stop_run "$RUN_PID" || { cat "$WORK/dlq-err.txt" >&2; fail "2: DLQ run did not stop"; }
RUN_PID=""
python3 - "$WORK/dlq-out.txt" <<'PY' || fail "2: good-record output is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"id": "a"}, {"id": "b"}], rows
PY
DLQ="$(read_topic p85-dlq "$DLQ_LEADER")"
python3 - "$DLQ" <<'PY' || fail "2: cluster DLQ envelope is wrong"
import base64, json, sys
rows = [l.split("\t") for l in sys.argv[1].splitlines() if l.strip()]
entries = [row for row in rows if len(row) >= 4 and row[3].startswith("{")]
assert len(entries) == 1, f"expected one DLQ envelope, got {rows}"
e = json.loads(entries[0][3])
assert e["pipeline"] == "p85-bad", e
assert "not JSON" in e["error"], e
assert base64.b64decode(e["record"]["value_b64"]) == b"not json", e
PY
pass "2. cluster-data DLQ: bad record went to the cluster DLQ topic, good records reached the sink"

echo "E2E-P85-CLUSTER-TOPIC-EXTRA-DLQ: $PASS passed"
