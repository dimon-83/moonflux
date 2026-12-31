#!/bin/bash
# E2E-P86-CLUSTER-TOPIC-EXTRA-FAILOVER: ClusterTopicFeed re-resolves the leader.
# Two data nodes; the extra topic's leader is paused (SIGSTOP) and the control
# plane promotes the survivor. The primary topic and state topic are led by the
# survivor, so only the extra feed must move. After producing a new right row to
# the new leader (and a new left row), the join still emits {l:3000,r:3200}.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p86.XXXXXX)"
SC_PORT="${MOONFLUX_P86_SC_PORT:-20684}"
METRICS_PORT="${MOONFLUX_P86_METRICS_PORT:-20685}"
A_PORT="${MOONFLUX_P86_A_PORT:-20686}"
B_PORT="${MOONFLUX_P86_B_PORT:-20687}"
PASS=0
SC_PID=""; A_PID=""; B_PID=""; RUN_PID=""

fail() { echo "E2E-P86-CLUSTER-TOPIC-EXTRA-FAILOVER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P86-CLUSTER-TOPIC-EXTRA-FAILOVER PASS: $*"; PASS=$((PASS + 1)); }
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
  while [ "$i" -lt 200 ]; do
    grep -q "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
leader_of() { "$EXE" cluster leader --topic "$1" --remote "$SC" 2>/dev/null; }

"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" --metrics-listen "127.0.0.1:$METRICS_PORT" \
  > "$WORK/sc.log" 2>&1 &
SC_PID=$!
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "control plane did not start"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/spu-a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 &
A_PID=$!
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/spu-b" --sc "$SC" \
  > "$WORK/b.log" 2>&1 &
B_PID=$!
wait_listen "$A_PORT" || { cat "$WORK/a.log"; fail "spu-a did not start"; }
wait_listen "$B_PORT" || { cat "$WORK/b.log"; fail "spu-b did not start"; }
sleep 2

# Find candidate topics whose leaders are spread across the two nodes. We need
# primary + state on the survivor and the extra topic on the node we pause.
TOPICS=""
for i in 0 1 2 3 4 5; do
  for kind in l r s; do
    t="p86-$kind$i"
    "$EXE" topic create --name "$t" --partitions 1 --replication-factor 2 --remote "$SC" \
      > /dev/null 2>&1 || fail "could not declare $t"
  done
done
sleep 2
LEFT_TOPIC=""; RIGHT_TOPIC=""; STATE_TOPIC=""; OLD_LEADER=""; SURVIVOR=""
RIGHT_TOPIC="p86-r0"; STATE_TOPIC="p86-s0"
OLD_LEADER="$(leader_of "$RIGHT_TOPIC")"
[ -n "$OLD_LEADER" ] || fail "extra topic has no leader"
for i in 0 1 2 3 4 5; do
  ll="$(leader_of "p86-l$i")"
  if [ -n "$ll" ] && [ "$ll" != "$OLD_LEADER" ]; then
    LEFT_TOPIC="p86-l$i"; SURVIVOR="$ll"
    break
  fi
done
[ -n "$LEFT_TOPIC" ] || fail "could not find a primary topic led by the other node"
if [ "$OLD_LEADER" = "127.0.0.1:$A_PORT" ]; then OLD_PID="$A_PID"; else OLD_PID="$B_PID"; fi
pass "topics chosen: left=$LEFT_TOPIC, extra=$RIGHT_TOPIC (old leader $OLD_LEADER), state=$STATE_TOPIC"

printf '{"id":"a","ts":0}\n' > "$WORK/left1.jsonl"
printf '{"id":"a","ts":500}\n' > "$WORK/right1.jsonl"
"$EXE" produce --topic "$LEFT_TOPIC" --file "$WORK/left1.jsonl" --remote "$SURVIVOR" > /dev/null 2>&1 ||
  fail "produce left1 failed"
"$EXE" produce --topic "$RIGHT_TOPIC" --file "$WORK/right1.jsonl" --remote "$OLD_LEADER" > /dev/null 2>&1 ||
  fail "produce right1 failed"
# wait for the survivor replica to hold the right row before pausing its leader
for i in $(seq 1 80); do
  OFF="$("$EXE" cluster offsets --topic "$RIGHT_TOPIC" --remote "$OLD_LEADER" 2>/dev/null || true)"
  read -r HW LEO <<< "$OFF"
  [ "$HW" = "1" ] && break
  sleep 0.25
done
[ "${HW:-}" = "1" ] || fail "right topic did not replicate before failover (offsets=$OFF)"

cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p86-join"},
  "spec": {
    "source": {"type": "topic", "name": "$LEFT_TOPIC", "from": "beginning"},
    "sources": {"rights": {"type": "topic", "name": "$RIGHT_TOPIC", "from": "beginning"}},
    "topic": {"name": "$LEFT_TOPIC"},
    "state": {"topic": "$STATE_TOPIC"},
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

"$EXE" pipeline run --control "$SC" --spec "$WORK/spec.json" \
  > "$WORK/out1.txt" 2> "$WORK/err1.txt" &
RUN_PID=$!
wait_out "$WORK/out1.txt" '{"l":0,"r":500}' ||
  { tail -15 "$WORK/err1.txt" >&2; fail "initial join did not match"; }

# pause the extra topic's leader; the survivor takes over
kill -STOP "$OLD_PID" 2>/dev/null || fail "could not pause the extra topic leader"
NEW_LEADER=""
for i in $(seq 1 160); do
  NEW_LEADER="$(leader_of "$RIGHT_TOPIC")"
  STATE_NEW="$(leader_of "$STATE_TOPIC")"
  if [ "$NEW_LEADER" = "$SURVIVOR" ] && [ "$STATE_NEW" = "$SURVIVOR" ]; then
    break
  fi
  sleep 0.25
done
[ "$NEW_LEADER" = "$SURVIVOR" ] ||
  { cat "$WORK/sc.log" >&2; fail "extra topic leader did not move to the survivor after failover"; }
[ "${STATE_NEW:-}" = "$SURVIVOR" ] || fail "state topic leader did not move to the survivor"

printf '{"id":"a","ts":3000}\n' > "$WORK/left2.jsonl"
printf '{"id":"a","ts":3200}\n' > "$WORK/right2.jsonl"
# The coordinator may name the new leader before the node has promoted itself;
# retry the produce until the survivor log says it promoted and accepts writes.
PL_OK=0
for i in $(seq 1 120); do
  if "$EXE" produce --topic "$LEFT_TOPIC" --file "$WORK/left2.jsonl" --remote "$SURVIVOR" > "$WORK/pl2.log" 2>&1; then
    PL_OK=1; break
  fi
  sleep 0.25
done
[ "$PL_OK" = "1" ] || fail "produce left2 failed: $(cat "$WORK/pl2.log")"
PR_OK=0
for i in $(seq 1 120); do
  if "$EXE" produce --topic "$RIGHT_TOPIC" --file "$WORK/right2.jsonl" --remote "$NEW_LEADER" > "$WORK/pr2.log" 2>&1; then
    PR_OK=1; break
  fi
  sleep 0.25
done
[ "$PR_OK" = "1" ] || fail "produce right2 to new leader failed: $(cat "$WORK/pr2.log")"
wait_out "$WORK/out1.txt" '{"l":3000,"r":3200}' ||
  { tail -20 "$WORK/err1.txt" >&2; fail "ClusterTopicFeed did not reconnect to the new leader and join new rows"; }
sleep 0.5
stop_run "$RUN_PID" || { cat "$WORK/err1.txt" >&2; fail "run did not stop"; }
RUN_PID=""
python3 - "$WORK/out1.txt" <<'PY' || fail "unexpected join output after failover"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"l": 0, "r": 500}, {"l": 3000, "r": 3200}], rows
PY
pass "ClusterTopicFeed re-resolved the leader after failover and joined {l:3000,r:3200} from the new leader"

echo "E2E-P86-CLUSTER-TOPIC-EXTRA-FAILOVER: $PASS passed"
