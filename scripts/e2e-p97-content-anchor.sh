#!/bin/bash
# E2E-P97-CONTENT-ANCHOR: a follower's numeric LEO only counts toward the
# committed high watermark when the frame identity at that LEO matches the
# leader's frame (base offset, record count, frame CRC).
#
# Scenario (same shape as the equal-LEO probe, with a leader that moved on):
#   1. RF=2 topic: 2 records replicated, HW reaches 2.
#   2. Follower stops; leader writes 3 more records (LEO 5, HW stays 2).
#   3. While stopped, the follower's log is replaced with 5 DIFFERENT records
#      (same LEO=5, one frame).
#   4. Follower restarts and acks leo=5 with its frame identity. The leader
#      logs a content anchor mismatch and keeps HW at 2 — the old numeric
#      behaviour would have committed the never-replicated tail [2,5).
#   5. The existing content probe truncates the divergent follower, it
#      re-pulls from the leader, both byte streams converge, and HW reaches 5.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p97.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P97_SC_PORT:-19811}"
A_PORT="${MOONFLUX_P97_A_PORT:-19812}"
B_PORT="${MOONFLUX_P97_B_PORT:-19813}"
TOPIC=events

fail() { echo "E2E-P97-CONTENT-ANCHOR FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P97-CONTENT-ANCHOR PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() {
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}
wait_hw_leo() { # remote expected
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster offsets --topic $TOPIC --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$2" ] && return 0
    sleep 0.25
  done
  return 1
}
parts() { # data dir
  cat "$1"/topics/"$TOPIC"/partition-0/*.log 2>/dev/null
}

"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" || { cat "$WORK/sc.log" >&2; fail "setup: sc did not start"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/spu-a" \
  --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-a.log" 2>&1 &
A_PID=$!
PIDS="$PIDS $A_PID"
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/spu-b" \
  --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-b.log" 2>&1 &
B_PID=$!
PIDS="$PIDS $B_PID"
for _ in $(seq 1 80); do
  "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q spu-a &&
    "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q spu-b && break
  sleep 0.25
done
"$EXE" topic create --name $TOPIC --partitions 1 --replication-factor 2 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out" >&2; fail "setup: topic create failed"; }
LEADER=""
for _ in $(seq 1 80); do
  LEADER="$("$EXE" cluster leader --topic $TOPIC --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log" >&2; fail "setup: no leader"; }
if [ "$LEADER" = "127.0.0.1:$A_PORT" ]; then
  LEADER_DIR="$WORK/spu-a"; LEADER_LOG="$WORK/spu-a.log"; LEADER_PID="$A_PID"
  FOLLOWER_DIR="$WORK/spu-b"; FOLLOWER_LOG="$WORK/spu-b.log"; FOLLOWER_PORT="$B_PORT"; FOLLOWER_PID="$B_PID"
else
  LEADER_DIR="$WORK/spu-b"; LEADER_LOG="$WORK/spu-b.log"; LEADER_PID="$B_PID"
  FOLLOWER_DIR="$WORK/spu-a"; FOLLOWER_LOG="$WORK/spu-a.log"; FOLLOWER_PORT="$A_PORT"; FOLLOWER_PID="$A_PID"
fi

printf 'L0\nL1\n' > "$WORK/first.txt"
"$EXE" produce --topic $TOPIC --file "$WORK/first.txt" --remote "$LEADER" \
  > "$WORK/produce1.out" 2>&1 || { cat "$WORK/produce1.out" >&2; fail "1: initial produce failed"; }
wait_hw_leo "$LEADER" "2 2" || fail "1: HW/LEO did not reach 2 2"
cmp -s <(parts "$LEADER_DIR") <(parts "$FOLLOWER_DIR") ||
  fail "1: follower did not replicate the first two records"
pass "1. two records replicated; HW/LEO reached 2 2"

# ---- 2. stop the follower; the leader moves to LEO 5 un-replicated ----
kill -9 "$FOLLOWER_PID" 2>/dev/null; wait "$FOLLOWER_PID" 2>/dev/null || true
printf 'L2\nL3\nL4\n' > "$WORK/more.txt"
"$EXE" produce --topic $TOPIC --file "$WORK/more.txt" --remote "$LEADER" \
  > "$WORK/produce2.out" 2>&1 || { cat "$WORK/produce2.out" >&2; fail "2: produce with follower down failed"; }
wait_hw_leo "$LEADER" "2 5" || fail "2: leader did not reach HW=2 LEO=5 while follower was down"
pass "2. leader wrote to LEO 5 while the follower was down; HW stayed at 2"

# ---- 3. replace the stopped follower's log with 5 different records ----
printf 'X0\nX1\nX2\nX3\nX4\n' > "$WORK/other.txt"
"$EXE" produce --topic $TOPIC --file "$WORK/other.txt" --data-dir "$WORK/scratch" \
  > "$WORK/stage.out" 2>&1 || { cat "$WORK/stage.out" >&2; fail "3: staging produce failed"; }
for f in "$FOLLOWER_DIR"/topics/"$TOPIC"/partition-0/*.log; do
  cp "$WORK/scratch/topics/$TOPIC/partition-0/$(basename "$f")" "$f" ||
    fail "3: could not stage the follower log"
done
rm -f "$FOLLOWER_DIR"/topics/"$TOPIC"/partition-0/*.idx
pass "3. stopped follower staged with a different 5-record frame (LEO still 5)"

# ---- 4. restart follower: its leo=5 ack is not counted (anchor mismatch) ----
if [ "$FOLLOWER_DIR" = "$WORK/spu-a" ]; then
  "$EXE" spu --id spu-a --listen "127.0.0.1:$FOLLOWER_PORT" --data-dir "$FOLLOWER_DIR" \
    --sc "127.0.0.1:$SC_PORT" > "$FOLLOWER_LOG" 2>&1 &
  NEW_PID=$!
else
  "$EXE" spu --id spu-b --listen "127.0.0.1:$FOLLOWER_PORT" --data-dir "$FOLLOWER_DIR" \
    --sc "127.0.0.1:$SC_PORT" > "$FOLLOWER_LOG" 2>&1 &
  NEW_PID=$!
fi
PIDS="$PIDS $NEW_PID"
wait_for "$LEADER_LOG" "content anchor mismatch" 120 || {
  tail -10 "$LEADER_LOG" >&2
  fail "4: leader did not reject the follower's divergent tail anchor"
}
OFFSETS="$("$EXE" cluster offsets --topic $TOPIC --remote "$LEADER" 2>&1)" ||
  fail "4: could not read offsets"
[ "$OFFSETS" = "2 5" ] || {
  echo "offsets after mismatched anchor: $OFFSETS" >&2
  fail "4: divergent follower LEO advanced HW (expected 2 5)"
}
pass "4. mismatched frame anchor was rejected; HW stayed at 2 (LEO 5) instead of jumping to 5"

# ---- 5. G5: committed divergence fails closed, then operator rebuilds ----
wait_for "$FOLLOWER_LOG" "committed divergence:" 120 || {
  tail -10 "$FOLLOWER_LOG" >&2
  fail "5: follower did not report the committed divergence"
}
wait_for "$LEADER_LOG" "committed divergence reported by" 120 || {
  tail -10 "$LEADER_LOG" >&2
  fail "5: leader did not record the reported committed divergence"
}
OFFSETS="$("$EXE" cluster offsets --topic $TOPIC --remote "$LEADER" 2>&1)"
[ "$OFFSETS" = "2 5" ] || { echo "offsets: $OFFSETS" >&2; fail "5: HW moved while committed divergence was open"; }
if "$EXE" consume --topic $TOPIC --remote "$LEADER" --committed > "$WORK/read.out" 2> "$WORK/read.err"; then
  fail "5: committed read succeeded on a partition with unresolved committed divergence"
fi
grep -q "committed divergence" "$WORK/read.err" ||
  { cat "$WORK/read.err" >&2; fail "5: committed read refusal does not name committed divergence"; }
grep -q $'\tX0' "$WORK/read.out" && fail "5: committed read returned the diverged follower content"
pass "5. committed divergence detected: automatic rollback refused, leader HW/LEO unchanged, committed read fails closed"

# ---- 6. operator recovery: rebuild the diverged replica from the leader ----
kill -9 "$NEW_PID" 2>/dev/null; wait "$NEW_PID" 2>/dev/null || true
rm -rf "$FOLLOWER_DIR/topics/$TOPIC"
if [ "$FOLLOWER_DIR" = "$WORK/spu-a" ]; then
  "$EXE" spu --id spu-a --listen "127.0.0.1:$FOLLOWER_PORT" --data-dir "$FOLLOWER_DIR" \
    --sc "127.0.0.1:$SC_PORT" > "$FOLLOWER_LOG" 2>&1 &
  NEW_PID=$!
else
  "$EXE" spu --id spu-b --listen "127.0.0.1:$FOLLOWER_PORT" --data-dir "$FOLLOWER_DIR" \
    --sc "127.0.0.1:$SC_PORT" > "$FOLLOWER_LOG" 2>&1 &
  NEW_PID=$!
fi
PIDS="$PIDS $NEW_PID"
CONVERGED=0
for _ in $(seq 1 100); do
  if cmp -s <(parts "$LEADER_DIR") <(parts "$FOLLOWER_DIR"); then CONVERGED=1; break; fi
  sleep 0.25
done
[ "$CONVERGED" = "1" ] || fail "6: rebuilt replica did not converge byte-for-byte"
wait_hw_leo "$LEADER" "5 5" || fail "6: HW did not reach 5 5 after the rebuilt replica verified"
"$EXE" consume --topic $TOPIC --remote "$LEADER" --committed > "$WORK/read.out" 2> "$WORK/read.err" ||
  { cat "$WORK/read.err" >&2; fail "6: committed read still refused after operator recovery"; }
grep -q $'\tL4' "$WORK/read.out" && ! grep -q $'\tX0' "$WORK/read.out" ||
  { cat "$WORK/read.out" >&2; fail "6: committed read does not return the leader's records"; }
pass "6. operator removed the diverged replica log; restarted replica caught up, divergence cleared, HW/LEO 5 5, committed read works"

echo "E2E-P97-CONTENT-ANCHOR: $PASS passed"
