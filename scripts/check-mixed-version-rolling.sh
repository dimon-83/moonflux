#!/bin/bash
# Probe (needs an older build, so not in gates.sh): a full mixed-version
# rolling upgrade on one shared SC-HA data directory.
#
#   1. OLD SC active + OLD SC standby, two OLD data nodes, an RF=2 topic
#      with three records.
#   2. The standby is stopped and replaced by a NEW SC; the OLD active keeps
#      serving through the NEW endpoint list.
#   3. The OLD active is stopped; the NEW standby takes over. The OLD data
#      nodes keep their partitions and the NEW control plane accepts writes.
#   4. The follower is stopped and replaced by a NEW data node; the OLD
#      leader replicates to it (old leader + new follower).
#   5. The NEW control plane drains the OLD leader: the NEW follower takes
#      leadership, the OLD process stays alive as a follower, writes continue,
#      and both replicas stay byte-identical.
#   6. The OLD leader is stopped and replaced by a NEW data node, so both data
#      nodes are NEW.
#   7. A NEW standby is restored on the first endpoint; an active/standby
#      failover ends with both SCs NEW and the cluster still writable.
#
# Usage: scripts/check-mixed-version-rolling.sh <old-cli> [new-cli]
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
OLD="${1:?usage: scripts/check-mixed-version-rolling.sh <old-cli> [new-cli]}"
NEW="${2:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$OLD" ] || { echo "old cli not executable: $OLD" >&2; exit 2; }
[ -x "$NEW" ] || { echo "new cli not executable: $NEW" >&2; exit 2; }

W="$(mktemp -d /tmp/mf-mixedroll.XXXXXX)"
SC1_PORT=19891; SC2_PORT=19892; A_PORT=19893; B_PORT=19894
SC1_ADDR="127.0.0.1:$SC1_PORT"
SC2_ADDR="127.0.0.1:$SC2_PORT"
A_ADDR="127.0.0.1:$A_PORT"
B_ADDR="127.0.0.1:$B_PORT"
LIST="$SC1_ADDR,$SC2_ADDR"
SC1_PID=""; SC2_PID=""; A_PID=""; B_PID=""
PASS=0
fail() { echo "MIXED-ROLLING FAIL: $*" >&2; exit 1; }
pass() { echo "MIXED-ROLLING PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for p in $A_PID $B_PID $SC1_PID $SC2_PID; do
    [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true
    [ -n "$p" ] && wait "$p" 2>/dev/null || true
  done
  [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ] || rm -rf "$W"
}
trap cleanup EXIT
if [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ]; then echo "MIXED-ROLLING work: $W"; fi
wait_log() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
nodes_have() { "$NEW" cluster nodes --remote "$LIST" 2>/dev/null | grep -q "$1"; }
wait_nodes() {
  local i=0
  while [ "$i" -lt 180 ]; do
    nodes_have spu-a && nodes_have spu-b && return 0
    sleep 0.25; i=$((i + 1))
  done
  return 1
}
leader() {
  local out=""
  for _ in $(seq 1 120); do
    out="$("$NEW" cluster leader --topic events --remote "$LIST" 2>/dev/null || true)"
    [ -n "$out" ] && break
    out=""
    sleep 0.25
  done
  printf '%s' "$out"
}
wait_hw_leo() {
  local out=""
  for _ in $(seq 1 160); do
    out="$("$NEW" cluster offsets --topic events --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$2" ] && return 0
    sleep 0.25
  done
  return 1
}
parts() { cat "$1"/topics/events/partition-0/*.log 2>/dev/null; }
start_a() { "$1" spu --id spu-a --listen "$A_ADDR" --data-dir "$W/a" --sc "$LIST" > "$2" 2>&1 & A_PID=$!; }
start_b() { "$1" spu --id spu-b --listen "$B_ADDR" --data-dir "$W/b" --sc "$LIST" > "$2" 2>&1 & B_PID=$!; }
start_sc1() { "$1" sc --ha --listen "$SC1_ADDR" --data-dir "$W/ha" > "$2" 2>&1 & SC1_PID=$!; }
start_sc2() { "$1" sc --ha --listen "$SC2_ADDR" --data-dir "$W/ha" > "$2" 2>&1 & SC2_PID=$!; }
read_has() { # value
  grep -q $"\t$1" "$W/read.out"
}
produce_retry() { # file remote — SC-HA takeover fences the old leader for
  # up to the lease window; wait for the new control plane's view to make
  # the surviving leader writable again instead of failing on that transient.
  local i=0
  while [ "$i" -lt 80 ]; do
    if "$NEW" produce --topic events --file "$1" --remote "$2" > "$W/produce-retry.out" 2>&1; then
      return 0
    fi
    sleep 0.25; i=$((i + 1))
  done
  cat "$W/produce-retry.out" >&2
  return 1
}

# ---- 1. OLD SC-HA + two OLD data nodes --------------------------------
mkdir -p "$W/ha" "$W/a" "$W/b"
start_sc1 "$OLD" "$W/sc1-old.log"
wait_log "$W/sc1-old.log" "is ACTIVE" 150 || { cat "$W/sc1-old.log" >&2; fail "1: old sc1 did not become ACTIVE"; }
start_sc2 "$OLD" "$W/sc2-old.log"
wait_log "$W/sc2-old.log" "is STANDBY" 150 || { cat "$W/sc2-old.log" >&2; fail "1: old sc2 did not become STANDBY"; }
start_a "$OLD" "$W/a-old.log"
start_b "$OLD" "$W/b-old.log"
wait_nodes || { cat "$W/a-old.log" "$W/b-old.log" >&2; fail "1: old data nodes did not register"; }
"$NEW" topic create --name events --partitions 1 --replication-factor 2 \
  --remote "$LIST" > "$W/topic.out" 2>&1 || { cat "$W/topic.out" >&2; fail "1: topic create failed"; }
L="$(leader)"; [ -n "$L" ] || { cat "$W/sc1-old.log" >&2; fail "1: no leader"; }
printf 'r0\nr1\nr2\n' > "$W/in0.txt"
produce_retry "$W/in0.txt" "$L" || fail "1: produce failed"
wait_hw_leo "$L" "3 3" || fail "1: HW/LEO did not reach 3 3"
cmp -s <(parts "$W/a") <(parts "$W/b") || fail "1: old replicas differ"
pass "1. OLD SC-HA active/standby and two OLD data nodes hold an RF=2 topic (3 records)"

# ---- 2. replace the standby with NEW; OLD active keeps serving --------
kill -9 "$SC2_PID" 2>/dev/null || true; wait "$SC2_PID" 2>/dev/null || true; SC2_PID=""
start_sc2 "$NEW" "$W/sc2-new.log"
wait_log "$W/sc2-new.log" "is STANDBY" 200 || { cat "$W/sc2-new.log" >&2; fail "2: NEW sc did not become STANDBY"; }
"$NEW" topic list --remote "$LIST" > "$W/list2.out" 2>&1 ||
  { cat "$W/list2.out" >&2; fail "2: endpoint list stopped working with NEW standby + OLD active"; }
grep -q "^events	" "$W/list2.out" || { cat "$W/list2.out" >&2; fail "2: topic list did not show events"; }
pass "2. NEW SC joined as STANDBY while the OLD active kept serving through the endpoint list"

# ---- 3. kill the OLD active; NEW standby takes over --------------------
kill -9 "$SC1_PID" 2>/dev/null || true; wait "$SC1_PID" 2>/dev/null || true; SC1_PID=""
wait_log "$W/sc2-new.log" "is ACTIVE" 250 || { cat "$W/sc2-new.log" >&2; fail "3: NEW standby did not take over"; }
wait_nodes || { cat "$W/a-old.log" "$W/b-old.log" >&2; fail "3: OLD data nodes did not re-register with NEW active"; }
L="$(leader)"; [ -n "$L" ] || { cat "$W/sc2-new.log" >&2; fail "3: no leader after SC failover"; }
printf 'r3\n' > "$W/in1.txt"
produce_retry "$W/in1.txt" "$L" || fail "3: OLD data leader rejected a write under NEW SC"
wait_hw_leo "$L" "4 4" || fail "3: HW/LEO did not reach 4 4 under NEW SC"
cmp -s <(parts "$W/a") <(parts "$W/b") || fail "3: replicas differ after SC upgrade"
pass "3. OLD active stopped; NEW SC took over and the two OLD data nodes kept serving"

# ---- 4. replace the follower with NEW; OLD leader replicates to it -----
if [ "$L" = "$A_ADDR" ]; then F="$B_ADDR"; else F="$A_ADDR"; fi
if [ "$F" = "$A_ADDR" ]; then
  kill -9 "$A_PID" 2>/dev/null || true; wait "$A_PID" 2>/dev/null || true; A_PID=""
  start_a "$NEW" "$W/a-new.log"
  wait_log "$W/a-new.log" "registered with control plane" 150 || { cat "$W/a-new.log" >&2; fail "4: NEW spu-a did not register"; }
else
  kill -9 "$B_PID" 2>/dev/null || true; wait "$B_PID" 2>/dev/null || true; B_PID=""
  start_b "$NEW" "$W/b-new.log"
  wait_log "$W/b-new.log" "registered with control plane" 150 || { cat "$W/b-new.log" >&2; fail "4: NEW spu-b did not register"; }
fi
wait_nodes || { cat "$W/a-new.log" "$W/b-new.log" 2>/dev/null >&2; fail "4: nodes not visible after follower upgrade"; }
printf 'r4\nr5\n' > "$W/in2.txt"
produce_retry "$W/in2.txt" "$L" || fail "4: OLD leader could not write after follower upgrade"
wait_hw_leo "$L" "6 6" || fail "4: OLD leader did not replicate to the NEW follower (wanted 6 6)"
cmp -s <(parts "$W/a") <(parts "$W/b") || fail "4: OLD leader and NEW follower differ"
pass "4. OLD follower replaced by a NEW data node; the OLD leader replicated two more records to it"

# ---- 5. NEW SC drains the OLD leader to the NEW data node --------------
DRAIN_OUT="$("$NEW" cluster drain --node "$L" --wait --remote "$LIST" 2>&1)" ||
  { printf '%s\n' "$DRAIN_OUT" >&2; fail "5: NEW SC refused to drain the OLD leader"; }
printf '%s\n' "$DRAIN_OUT" | grep -q "active=true led=0 pending=0" ||
  { printf '%s\n' "$DRAIN_OUT" >&2; fail "5: drain did not finish"; }
if [ "$L" = "$A_ADDR" ]; then kill -0 "$A_PID" 2>/dev/null || fail "5: draining stopped the old leader"; else kill -0 "$B_PID" 2>/dev/null || fail "5: draining stopped the old leader"; fi
L2=""
for _ in $(seq 1 120); do
  L2="$("$NEW" cluster leader --topic events --remote "$LIST" 2>/dev/null || true)"
  [ -n "$L2" ] && [ "$L2" != "$L" ] && break
  L2=""
  sleep 0.25
done
[ "$L2" = "$F" ] || { cat "$W/sc2-new.log" >&2; fail "5: the NEW follower was not elected after draining the OLD leader"; }
printf 'r6\nr7\n' > "$W/in3.txt"
produce_retry "$W/in3.txt" "$L2" || fail "5: the NEW leader could not write"
wait_hw_leo "$L2" "8 8" || fail "5: HW/LEO did not reach 8 8 after the drain"
cmp -s <(parts "$W/a") <(parts "$W/b") || fail "5: replicas differ after draining the OLD leader"
"$NEW" consume --topic events --remote "$L2" > "$W/read.out" 2> "$W/read.err" ||
  { cat "$W/read.err" >&2; fail "5: consume from the NEW leader failed"; }
for want in r0 r1 r2 r3 r4 r5 r6 r7; do read_has "$want" || { cat "$W/read.out" >&2; fail "5: record $want missing after the drain"; }; done
pass "5. NEW SC drained the OLD leader; the NEW data node took over, the OLD process followed and logs stayed identical"

# ---- 6. replace the OLD leader with NEW --------------------------------
if [ "$L" = "$A_ADDR" ]; then
  kill -9 "$A_PID" 2>/dev/null || true; wait "$A_PID" 2>/dev/null || true; A_PID=""
  start_a "$NEW" "$W/a-final.log"
  wait_log "$W/a-final.log" "registered with control plane" 150 || { cat "$W/a-final.log" >&2; fail "6: final spu-a did not register"; }
else
  kill -9 "$B_PID" 2>/dev/null || true; wait "$B_PID" 2>/dev/null || true; B_PID=""
  start_b "$NEW" "$W/b-final.log"
  wait_log "$W/b-final.log" "registered with control plane" 150 || { cat "$W/b-final.log" >&2; fail "6: final spu-b did not register"; }
fi
wait_nodes || { cat "$W/a-final.log" "$W/b-final.log" 2>/dev/null >&2; fail "6: nodes not visible after leader upgrade"; }
wait_hw_leo "$L2" "8 8" || fail "6: the old leader did not catch up after restart"
cmp -s <(parts "$W/a") <(parts "$W/b") || fail "6: replicas differ after both data nodes became NEW"
pass "6. OLD leader replaced; both data nodes and the active control plane are NEW"

# ---- 7. restore HA with NEW standby; fail over; both SCs NEW -----------
start_sc1 "$NEW" "$W/sc1-new.log"
wait_log "$W/sc1-new.log" "is STANDBY" 200 || { cat "$W/sc1-new.log" >&2; fail "7: NEW standby on the first endpoint did not start"; }
kill -9 "$SC2_PID" 2>/dev/null || true; wait "$SC2_PID" 2>/dev/null || true; SC2_PID=""
wait_log "$W/sc1-new.log" "is ACTIVE" 250 || { cat "$W/sc1-new.log" >&2; fail "7: NEW standby did not take over"; }
wait_nodes || fail "7: data nodes did not follow the NEW SC failover"
L2="$(leader)"; [ -n "$L2" ] || { cat "$W/sc1-new.log" >&2; fail "7: no leader after the final SC failover"; }
printf 'r8\n' > "$W/in4.txt"
produce_retry "$W/in4.txt" "$L2" || fail "7: the data leader rejected a write after the final SC failover"
wait_hw_leo "$L2" "9 9" || fail "7: HW/LEO did not reach 9 9 after the final SC failover"
cmp -s <(parts "$W/a") <(parts "$W/b") || fail "7: replicas differ after the final SC failover"
start_sc2 "$NEW" "$W/sc2-final.log"
wait_log "$W/sc2-final.log" "is STANDBY" 200 || { cat "$W/sc2-final.log" >&2; fail "7: NEW standby was not restored on the second endpoint"; }
pass "7. NEW standby restored; failover left both SCs NEW with the topic still writable and replicas identical"

echo "MIXED-ROLLING DONE $PASS scenario(s)"
