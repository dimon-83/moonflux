#!/bin/bash
# E2E-P95-SC-DR-DRILL: control-plane metadata backup/restore drill with a
# live data plane.
#
#   1. sc + 2 spu run; a topic (RF=2) is declared, placed, produced to, and
#      read back from the leader.
#   2. A metadata snapshot is taken; the control plane is killed and its
#      data directory is deleted (the "disk is gone" drill), then restored
#      from the snapshot into a fresh directory.
#   3. A new sc starts on the restored directory; both data nodes
#      re-register from heartbeats; the topic declaration is back; placement
#      is rebuilt; produce/consume still work and prior records survived on
#      the replicas.
#
# Boundary (deliberate): the snapshot covers control-plane metadata only
# (topic declarations, function sets, ...). It does NOT carry the SC's
# in-memory node table/group membership or consumer-group offsets; those
# rebuild from heartbeats / live in the data directory. Data-plane logs are
# never part of this drill's restore (each spu keeps its own data dir).
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p95.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P95_SC_PORT:-19795}"
SPU_A_PORT="${MOONFLUX_P95_SPU_A_PORT:-19796}"
SPU_B_PORT="${MOONFLUX_P95_SPU_B_PORT:-19797}"

fail() { echo "E2E-P95-SC-DR-DRILL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P95-SC-DR-DRILL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() { # file pattern tenths
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}
wait_leader() { # returns leader address on stdout
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
    [ -n "$out" ] && break
    sleep 0.25
  done
  printf '%s' "$out"
}
nodes_have() { # id
  "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q "$1"
}

D1="$WORK/sc-original"
D2="$WORK/sc-restored"
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$D1" > "$WORK/sc-1.log" 2>&1 &
SC_PID=$!
PIDS="$PIDS $SC_PID"
wait_for "$WORK/sc-1.log" "moonflux sc listening" || { cat "$WORK/sc-1.log" >&2; fail "1: sc did not start"; }

"$EXE" spu --id spu-a --listen "127.0.0.1:$SPU_A_PORT" --data-dir "$WORK/spu-a" \
  --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-a.log" 2>&1 &
PIDS="$PIDS $!"
"$EXE" spu --id spu-b --listen "127.0.0.1:$SPU_B_PORT" --data-dir "$WORK/spu-b" \
  --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-b.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
nodes_have spu-a || { cat "$WORK/sc-1.log" >&2; fail "1: spu-a did not register"; }
nodes_have spu-b || { cat "$WORK/sc-1.log" >&2; fail "1: spu-b did not register"; }

printf '%s' '{"name":"p95","functions":[{"name":"shout","params":["s"],"body":"upper(s)"}]}' \
  > "$WORK/fns.json"
"$EXE" function-set create --data-dir "$D1" --file "$WORK/fns.json" \
  > "$WORK/fn.out" 2>&1 || { cat "$WORK/fn.out" >&2; fail "1: could not seed a function set"; }
"$EXE" topic create --name events --partitions 1 --replication-factor 2 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out" >&2; fail "1: topic create failed"; }
LEADER="$(wait_leader)"
[ -n "$LEADER" ] || { cat "$WORK/sc-1.log" >&2; fail "1: no leader assigned to events[0]"; }
printf 'hello\n' > "$WORK/in1.txt"
"$EXE" produce --topic events --file "$WORK/in1.txt" --remote "$LEADER" \
  > "$WORK/produce1.out" 2>&1 || { cat "$WORK/produce1.out" >&2; fail "1: produce failed"; }
"$EXE" consume --topic events --remote "$LEADER" > "$WORK/read1.out" 2> "$WORK/read1.err" ||
  { cat "$WORK/read1.err" >&2; fail "1: consume failed"; }
grep -q $'\thello' "$WORK/read1.out" || { cat "$WORK/read1.out" >&2; fail "1: record did not read back"; }
pass "1. sc+2 spu placed RF=2 events, accepted a write on the leader, and read it back"

# ---- 2. snapshot, then lose the control-plane directory ----
"$EXE" cluster metadata backup --data-dir "$D1" --out "$WORK/snapshot.json" > "$WORK/backup.out" 2>&1 ||
  { cat "$WORK/backup.out" >&2; fail "2: metadata backup failed"; }
grep -q '"kind": "moonflux.metadata-snapshot"' "$WORK/snapshot.json" ||
  fail "2: snapshot does not declare its kind"
kill -9 "$SC_PID" 2>/dev/null; wait "$SC_PID" 2>/dev/null || true
rm -rf "$D1"   # the drill: the SC's disk is gone
[ ! -d "$D1" ] || fail "2: could not remove the original control-plane dir"
"$EXE" cluster metadata restore --data-dir "$D2" --in "$WORK/snapshot.json" > "$WORK/restore.out" 2>&1 ||
  { cat "$WORK/restore.out" >&2; fail "2: restore into the fresh dir failed"; }
"$EXE" cluster metadata show --data-dir "$D2" > "$WORK/show.out" 2>&1 || fail "2: metadata show failed"
grep -q "events	partitions=1	rf=2" "$WORK/show.out" ||
  { cat "$WORK/show.out" >&2; fail "2: topic declaration did not survive restore"; }
grep -q "p95	revision=1" "$WORK/show.out" ||
  { cat "$WORK/show.out" >&2; fail "2: function set did not survive restore"; }
pass "2. snapshot restored into a fresh dir after the SC data dir was deleted; declarations survive"

# ---- 3. new sc, nodes re-register, placement rebuilds, data still served ----
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$D2" > "$WORK/sc-2.log" 2>&1 &
SC_PID=$!
PIDS="$PIDS $SC_PID"
wait_for "$WORK/sc-2.log" "moonflux sc listening" || { cat "$WORK/sc-2.log" >&2; fail "3: restored sc did not start"; }
for _ in $(seq 1 80); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
nodes_have spu-a || { cat "$WORK/sc-2.log" >&2; fail "3: spu-a did not re-register"; }
nodes_have spu-b || { cat "$WORK/sc-2.log" >&2; fail "3: spu-b did not re-register"; }
LEADER2="$(wait_leader)"
[ -n "$LEADER2" ] || { cat "$WORK/sc-2.log" >&2; fail "3: placement was not rebuilt after restore"; }
printf 'world\n' > "$WORK/in2.txt"
"$EXE" produce --topic events --file "$WORK/in2.txt" --remote "$LEADER2" \
  > "$WORK/produce2.out" 2>&1 || { cat "$WORK/produce2.out" >&2; fail "3: produce after restore failed"; }
"$EXE" consume --topic events --remote "$LEADER2" > "$WORK/read2.out" 2> "$WORK/read2.err" ||
  { cat "$WORK/read2.err" >&2; fail "3: consume after restore failed"; }
grep -q $'\thello' "$WORK/read2.out" && grep -q $'\tworld' "$WORK/read2.out" ||
  { cat "$WORK/read2.out" >&2; fail "3: records written before the SC loss did not survive on the replicas"; }
pass "3. new sc on restored metadata: nodes re-registered, placement rebuilt, old + new records readable"

echo "E2E-P95-SC-DR-DRILL: $PASS passed"
