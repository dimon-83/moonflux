#!/bin/bash
# E2E-P84-CLUSTER-PRIMARY-JOIN: cluster topic / group primary sources with a
# join, in cluster-data mode (--control, no --data-dir). Join state lives in a
# cluster state topic (read from its leader, written through produce), and a
# local file is the right (extra) input.
#
#   1. cluster topic primary + file extra: join emits {l:0,r:500}; the state
#      topic on the cluster holds the join watermark/buffer keys.
#   2. group primary + file extra: join emits {l:3000,r:3200}; the state topic
#      holds the join keys, and the group committed its offset.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p84.XXXXXX)"
SC_PORT="${MOONFLUX_P84_SC_PORT:-20284}"
METRICS_PORT="${MOONFLUX_P84_METRICS_PORT:-20285}"
NODE_PORT="${MOONFLUX_P84_NODE_PORT:-20286}"
PASS=0
RUN_PID=""

fail() { echo "E2E-P84-CLUSTER-PRIMARY-JOIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P84-CLUSTER-PRIMARY-JOIN PASS: $*"; PASS=$((PASS + 1)); }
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
  while [ "$i" -lt 120 ]; do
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
for t in p84-left p84-groupin p84-state-topic p84-state-group; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 --remote "$SC" \
    > /dev/null 2>&1 || { cat "$WORK/sc.log" >&2; fail "could not declare $t"; }
done
sleep 1
LEFT_LEADER="$(leader_of p84-left)"; GROUP_LEADER="$(leader_of p84-groupin)"
STATE_TOPIC_LEADER="$(leader_of p84-state-topic)"; STATE_GROUP_LEADER="$(leader_of p84-state-group)"
[ -n "$LEFT_LEADER" ] && [ -n "$GROUP_LEADER" ] ||
  fail "primary topics have no host"
[ -n "$STATE_TOPIC_LEADER" ] && [ -n "$STATE_GROUP_LEADER" ] ||
  fail "state topics have no host"

printf '{"id":"a","ts":0}\n' > "$WORK/left1.jsonl"
printf '{"id":"a","ts":500}\n' > "$WORK/right1.jsonl"
printf '{"id":"a","ts":3000}\n' > "$WORK/left2.jsonl"
printf '{"id":"a","ts":3200}\n' > "$WORK/right2.jsonl"
"$EXE" produce --topic p84-left --file "$WORK/left1.jsonl" --remote "$LEFT_LEADER" > /dev/null 2>&1 ||
  fail "produce left1 failed"
"$EXE" produce --topic p84-groupin --file "$WORK/left2.jsonl" --remote "$GROUP_LEADER" > /dev/null 2>&1 ||
  fail "produce group left failed"

cat > "$WORK/spec-topic.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p84-topic"},
  "spec": {
    "source": {"type": "topic", "name": "p84-left", "from": "beginning"},
    "sources": {"rights": {"type": "file", "path": "$WORK/right1.jsonl"}},
    "topic": {"name": "p84-left"},
    "state": {"topic": "p84-state-topic"},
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
cat > "$WORK/spec-group.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p84-group"},
  "spec": {
    "source": {"type": "group", "name": "p84-groupin", "group": "p84-primary"},
    "sources": {"rights": {"type": "file", "path": "$WORK/right2.jsonl"}},
    "topic": {"name": "p84-groupin"},
    "state": {"topic": "p84-state-group"},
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

# ---- 1. cluster topic primary + file extra ----
"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-topic.json" \
  > "$WORK/out1.txt" 2> "$WORK/err1.txt" &
RUN_PID=$!
wait_out "$WORK/out1.txt" '{"l":0,"r":500}' ||
  { tail -15 "$WORK/err1.txt" >&2; fail "1: cluster topic primary join did not match"; }
sleep 1.2
stop_run "$RUN_PID" || { cat "$WORK/err1.txt" >&2; fail "1: run did not stop"; }
RUN_PID=""
STATE_TOPIC="$(read_topic p84-state-topic "$STATE_TOPIC_LEADER")"
echo "$STATE_TOPIC" | grep -q "__moonflux_host__/join/p84-topic/0/wm" ||
  { echo "$STATE_TOPIC" >&2; fail "1: join watermark absent from cluster state topic"; }
echo "$STATE_TOPIC" | grep -q "__moonflux_host__/join/p84-topic/0/buf/" ||
  { echo "$STATE_TOPIC" >&2; fail "1: join buffer absent from cluster state topic"; }
pass "1. cluster topic primary join matched {l:0,r:500} and persisted join state in the cluster state topic"

# ---- 2. group primary + file extra ----
"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-group.json" \
  > "$WORK/out2.txt" 2> "$WORK/err2.txt" &
RUN_PID=$!
wait_out "$WORK/out2.txt" '{"l":3000,"r":3200}' ||
  { tail -15 "$WORK/err2.txt" >&2; fail "2: group primary join did not match"; }
sleep 1.2
stop_run "$RUN_PID" || { cat "$WORK/err2.txt" >&2; fail "2: run did not stop"; }
RUN_PID=""
STATE_GROUP="$(read_topic p84-state-group "$STATE_GROUP_LEADER")"
echo "$STATE_GROUP" | grep -q "__moonflux_host__/join/p84-group/0/wm" ||
  { echo "$STATE_GROUP" >&2; fail "2: join watermark absent from cluster state topic"; }
DESC="$("$EXE" group describe --name p84-primary --remote "$SC" 2>/dev/null || true)"
echo "$DESC" | grep -q 'committed=1' ||
  { echo "$DESC" >&2; fail "2: group committed offset is not 1"; }
if echo "$DESC" | grep -q '^  member'; then
  echo "$DESC" >&2; fail "2: group still has a member after a clean stop"
fi
pass "2. group primary join matched {l:3000,r:3200}, persisted join state, and committed offset 1"

echo "E2E-P84-CLUSTER-PRIMARY-JOIN: $PASS passed"
