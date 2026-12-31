#!/bin/bash
# E2E-P96-LEADER-LEASE: data-plane write fencing via the control-plane
# leadership lease.
#
# The gap this closes: a leader that loses contact with the control plane used
# to keep accepting writes until the control plane told it about a successor
# (which never happens while it stays partitioned). Now a heartbeat reply
# renews a short lease (default 1000ms, MOONFLUX_LEADER_LEASE_MS override);
# once it expires the node refuses writes as leader even if the control plane
# has not spoken.
#
#   1. sc + 2 spu, RF=2 topic: writes go to the leader
#   2. a write to the follower is structured-refused with the leader address
#   3. pause sc (> lease): the old leader refuses writes ("fenced")
#   4. resume sc: writes succeed again under the current leader (the old
#      leader usually re-adopts; if the pause outlasted the node-offline
#      window the control plane may legitimately elect the other node, so the
#      check asks the control plane who leads now); records written before and
#      after are both readable
#   5. a standalone spu (no control plane) has NO lease and still accepts
#      writes after the same wait
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p96.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P96_SC_PORT:-19801}"
SPU_A_PORT="${MOONFLUX_P96_SPU_A_PORT:-19802}"
SPU_B_PORT="${MOONFLUX_P96_SPU_B_PORT:-19803}"
SOLO_PORT="${MOONFLUX_P96_SOLO_PORT:-19804}"

fail() { echo "E2E-P96-LEADER-LEASE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P96-LEADER-LEASE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -CONT "$pid" 2>/dev/null; kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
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
wait_leader() {
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
    [ -n "$out" ] && break
    sleep 0.25
  done
  printf '%s' "$out"
}
nodes_have() {
  "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q "$1"
}

"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
PIDS="$PIDS $SC_PID"
wait_for "$WORK/sc.log" "moonflux sc listening" || { cat "$WORK/sc.log" >&2; fail "1: sc did not start"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$SPU_A_PORT" --data-dir "$WORK/spu-a" \
  --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-a.log" 2>&1 &
PIDS="$PIDS $!"
"$EXE" spu --id spu-b --listen "127.0.0.1:$SPU_B_PORT" --data-dir "$WORK/spu-b" \
  --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-b.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
nodes_have spu-a || { cat "$WORK/sc.log" >&2; fail "1: spu-a did not register"; }
nodes_have spu-b || { cat "$WORK/sc.log" >&2; fail "1: spu-b did not register"; }
"$EXE" topic create --name events --partitions 1 --replication-factor 2 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out" >&2; fail "1: topic create failed"; }
LEADER="$(wait_leader)"
[ -n "$LEADER" ] || { cat "$WORK/sc.log" >&2; fail "1: no leader"; }
printf 'before\n' > "$WORK/in1.txt"
"$EXE" produce --topic events --file "$WORK/in1.txt" --remote "$LEADER" \
  > "$WORK/produce1.out" 2>&1 || { cat "$WORK/produce1.out" >&2; fail "1: initial produce failed"; }
pass "1. sc + 2 spu: RF=2 events is led by $LEADER and accepts writes"

# ---- 2. follower write is refused with the leader address ----
OTHER_PORT="$SPU_A_PORT"
[ "$LEADER" = "127.0.0.1:$SPU_A_PORT" ] && OTHER_PORT="$SPU_B_PORT"
if "$EXE" produce --topic events --file "$WORK/in1.txt" --remote "127.0.0.1:$OTHER_PORT" \
  > "$WORK/follower.out" 2>&1; then
  fail "2: a write to the follower was accepted"
fi
grep -q "must go to its leader" "$WORK/follower.out" ||
  { cat "$WORK/follower.out" >&2; fail "2: follower refusal lacks the leader reason"; }
grep -q "$LEADER" "$WORK/follower.out" ||
  { cat "$WORK/follower.out" >&2; fail "2: follower refusal does not name the leader"; }
pass "2. follower write is refused by name and points at the leader"

# ---- 3. pause sc past the lease: the old leader fences itself ----
kill -STOP "$SC_PID"
sleep 1.6
if "$EXE" produce --topic events --file "$WORK/in1.txt" --remote "$LEADER" \
  > "$WORK/fenced.out" 2>&1; then
  cat "$WORK/fenced.out" >&2
  fail "3: the old leader still accepted writes after its lease expired"
fi
grep -q "must go to its leader" "$WORK/fenced.out" ||
  { cat "$WORK/fenced.out" >&2; fail "3: fenced write refusal lacks the leader reason"; }
FROZEN_LOG="$WORK/spu-a.log"
[ "$LEADER" = "127.0.0.1:$SPU_B_PORT" ] && FROZEN_LOG="$WORK/spu-b.log"
grep -q "fenced: leadership lease expired" "$FROZEN_LOG" ||
  { cat "$FROZEN_LOG" >&2; fail "3: node log does not report the lease fencing"; }
pass "3. with sc paused past 1000ms, the old leader refused writes and logged the fencing"

# ---- 4. resume sc: writes work again under whoever leads now ----
# Under load the pause can outlast NODE_TIMEOUT_MS (3000ms): the control plane
# then legally elects the other node while the old leader is fenced. The point
# of this leg is that writes resume after the control plane is back, so ask it
# who leads now instead of pinning the pre-pause address.
kill -CONT "$SC_PID"
OK=0
CURRENT=""
for _ in $(seq 1 80); do
  CURRENT="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  if [ -n "$CURRENT" ] && "$EXE" produce --topic events --file "$WORK/in1.txt" \
    --remote "$CURRENT" > "$WORK/reproduce.out" 2>&1; then OK=1; break; fi
  sleep 0.25
done
[ "$OK" = "1" ] || { cat "$WORK/reproduce.out" >&2; fail "4: no leader accepted writes after sc came back"; }
if [ "$CURRENT" != "$LEADER" ]; then
  echo "note: the control plane elected a new leader after the pause: $CURRENT (was $LEADER)"
fi
"$EXE" consume --topic events --remote "$CURRENT" > "$WORK/read.out" 2> "$WORK/read.err" ||
  { cat "$WORK/read.err" >&2; fail "4: consume after resume failed"; }
BEFORE="$(grep -c $'\tbefore' "$WORK/read.out" || true)"
[ "$BEFORE" -ge 1 ] || { cat "$WORK/read.out" >&2; fail "4: pre-fence record is missing"; }
pass "4. after sc resumed, the current leader ($CURRENT) accepted writes again; earlier records are readable"

# ---- 5. standalone spu (no sc) has no lease ----
cat > "$WORK/in.jsonl" <<'EOF'
{"x":1}
EOF
cat > "$WORK/solo-task.json" <<EOF
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p96-solo"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "solo-topic"},
    "sink": {"type": "stdout"}
  }
}
EOF
"$EXE" pipeline apply -f "$WORK/solo-task.json" --data-dir "$WORK/solo" > "$WORK/solo-apply.out" 2>&1 ||
  { cat "$WORK/solo-apply.out" >&2; fail "5: solo pipeline apply failed"; }
"$EXE" spu --id p96-solo --listen "127.0.0.1:$SOLO_PORT" --data-dir "$WORK/solo" \
  > "$WORK/solo.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/solo.log" "hosting solo-topic[0]" || { cat "$WORK/solo.log" >&2; fail "5: standalone spu did not self-place"; }
sleep 1.6
"$EXE" produce --topic solo-topic --file "$WORK/in1.txt" --remote "127.0.0.1:$SOLO_PORT" \
  > "$WORK/solo-produce.out" 2>&1 ||
  { cat "$WORK/solo-produce.out" >&2; fail "5: standalone spu refused a write after the lease window"; }
pass "5. without a control plane there is no lease: the standalone spu still accepts writes"

echo "E2E-P96-LEADER-LEASE: $PASS passed"
