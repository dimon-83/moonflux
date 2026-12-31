#!/bin/bash
# E2E-P137-CONTROLLED-REPLICA-MIGRATION: replace one follower of a partition
# with a new node only after that node has caught up, without ever moving the
# leader and without the high watermark going backwards.
#
#   1. SC + three spus (a/b/c), rf=2 topic m1: five records at 5 5. The
#      control plane's view names the leader and two replicas; the third node
#      is the learner candidate.
#   2. move-replica refuses to move the leader (drain it first), a --from
#      that is not a replica, a --to that is already a replica, and equal
#      --from/--to.
#   3. move-replica --wait from the follower to the idle node completes: the
#      leader is unchanged, the replica set contains the learner and not the
#      old follower, offsets stay 5 5 and all five records are readable.
#   4. writes after the switch continue (8 8) under the same replica set.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p137.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P137_SC_PORT:-19961}"
A_PORT="${MOONFLUX_P137_A_PORT:-19962}"
B_PORT="${MOONFLUX_P137_B_PORT:-19963}"
C_PORT="${MOONFLUX_P137_C_PORT:-19964}"

fail() { echo "E2E-P137-CONTROLLED-REPLICA-MIGRATION FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P137-CONTROLLED-REPLICA-MIGRATION PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_offsets() { # expected hw leo
  local want="$1" out=""
  for _ in $(seq 1 160); do
    out="$("$EXE" cluster offsets --topic m1 --partition 0 --remote "$LEADER" 2>/dev/null || true)"
    [ "$out" = "$want" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
view_lines() { "$EXE" cluster status --remote "$SC" 2>/dev/null | grep '^    \[0\] '; }
expect_reject() { # label message args...
  local label="$1" message="$2"
  shift 2
  if "$@" > "$WORK/reject.out" 2>&1; then
    cat "$WORK/reject.out" >&2
    fail "2: $label was accepted"
  fi
  grep -q "$message" "$WORK/reject.out" ||
    { cat "$WORK/reject.out" >&2; fail "2: $label was refused without the named reason"; }
}
contains_addr() { # comma-list address
  case ",$1," in *",$2,"*) return 0 ;; esac
  return 1
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done

mkdir -p "$WORK/sc"
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
SC="127.0.0.1:$SC_PORT"
"$EXE" topic create --name m1 --partitions 1 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 || { cat "$WORK/create.out"; fail "setup: topic create failed"; }
printf 'in\n' > "$WORK/in.txt"
cat > "$WORK/spec.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"m1"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"transforms":[],
  "topic":{"name":"m1"},"sink":{"type":"stdout"}}}
EOF
for node in a b c; do
  "$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/$node" > "$WORK/apply-$node.out" 2>&1 ||
    { cat "$WORK/apply-$node.out"; fail "setup: pipeline apply for $node failed"; }
done
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & PIDS="$PIDS $!"
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & PIDS="$PIDS $!"
"$EXE" spu --id spu-c --listen "127.0.0.1:$C_PORT" --data-dir "$WORK/c" \
  --sc "$SC" > "$WORK/c.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "setup: spu-a did not start"; }
wait_for "$WORK/b.log" "listening on" 150 || { cat "$WORK/b.log"; fail "setup: spu-b did not start"; }
wait_for "$WORK/c.log" "listening on" 150 || { cat "$WORK/c.log"; fail "setup: spu-c did not start"; }
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in
    *spu-a*spu-b*spu-c*|*spu-c*spu-b*spu-a*) break ;;
  esac
  sleep 0.25
done
sleep 1
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic m1 --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "setup: no leader for m1"; }
printf 'r1\nr2\nr3\nr4\nr5\n' > "$WORK/rec.txt"
"$EXE" produce --topic m1 --file "$WORK/rec.txt" --remote "$LEADER" > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "1: produce failed"; }
OUT="$(wait_offsets "5 5")"
[ "$OUT" = "5 5" ] || { cat "$WORK/sc.log"; fail "1: m1 did not reach 5 5 (got $OUT)"; }
VIEW="$(view_lines)"
printf '%s\n' "$VIEW" | grep -q "leader=$LEADER " ||
  { cat "$WORK/sc.log"; printf '%s\n' "$VIEW" >&2; fail "1: cluster status does not show $LEADER as leader"; }
REPLICAS="$(printf '%s\n' "$VIEW" | sed -E 's/.*replicas=([^ ]+) .*/\1/')"
[ -n "$REPLICAS" ] || { printf '%s\n' "$VIEW" >&2; fail "1: could not read the replica set"; }
F=""
T=""
for node in "127.0.0.1:$A_PORT" "127.0.0.1:$B_PORT" "127.0.0.1:$C_PORT"; do
  if contains_addr "$REPLICAS" "$node"; then
    if [ "$node" != "$LEADER" ]; then F="$node"; fi
  else
    T="$node"
  fi
done
[ -n "$F" ] && [ -n "$T" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "1: could not pick a follower ($F) and a learner candidate ($T)"; }
pass "1. rf=2 partition m1 at 5 5: leader $LEADER, follower $F, learner candidate $T"

# ---- 2. unsafe or invalid migrations are refused ----------------------------
expect_reject "moving the leader" "is the leader" \
  "$EXE" cluster move-replica --topic m1 --partition 0 --from "$LEADER" --to "$T" --remote "$SC"
expect_reject "a --from that is not a replica" "is not a replica" \
  "$EXE" cluster move-replica --topic m1 --partition 0 --from "$T" --to "$F" --remote "$SC"
expect_reject "a --to that is already a replica" "already a replica" \
  "$EXE" cluster move-replica --topic m1 --partition 0 --from "$F" --to "$LEADER" --remote "$SC"
expect_reject "equal --from and --to" "must differ" \
  "$EXE" cluster move-replica --topic m1 --partition 0 --from "$F" --to "$F" --remote "$SC"
expect_reject "an unknown topic" "no such partition" \
  "$EXE" cluster move-replica --topic nope --partition 0 --from "$F" --to "$T" --remote "$SC"
pass "2. moving the leader, a non-replica source, an existing replica target, equal ends and an unknown partition are refused"

# ---- 3. follower -> learner completes without moving the leader ---------
"$EXE" cluster move-replica --topic m1 --partition 0 --from "$F" --to "$T" \
  --wait --remote "$SC" > "$WORK/move.out" 2>&1 ||
  { cat "$WORK/move.out" >&2; tail -8 "$WORK/sc.log" >&2; fail "3: the controlled migration did not complete"; }
grep -q "replica migration complete" "$WORK/move.out" ||
  { cat "$WORK/move.out"; fail "3: move-replica --wait did not report completion"; }
VIEW="$(view_lines)"
printf '%s\n' "$VIEW" | grep -q "leader=$LEADER " ||
  { printf '%s\n' "$VIEW" >&2; fail "3: the leader changed during the migration"; }
REPLICAS2="$(printf '%s\n' "$VIEW" | sed -E 's/.*replicas=([^ ]+) .*/\1/')"
contains_addr "$REPLICAS2" "$T" && ! contains_addr "$REPLICAS2" "$F" ||
  { printf '%s\n' "$VIEW" >&2; fail "3: the replica set was not swapped from $F to $T"; }
OUT="$(wait_offsets "5 5")"
[ "$OUT" = "5 5" ] || { cat "$WORK/sc.log"; fail "3: offsets moved to $OUT after the migration"; }
"$EXE" consume --topic m1 --from 0 --remote "$LEADER" > "$WORK/read.out" 2> "$WORK/read.err" ||
  { cat "$WORK/read.err"; fail "3: consume after the migration failed"; }
[ "$(grep -c $'\tr' "$WORK/read.out" || true)" -eq 5 ] ||
  { cat "$WORK/read.out" >&2; fail "3: the five pre-migration records are not all readable"; }
grep -q "replica migration complete: m1\[0\] replaced follower" "$WORK/sc.log" ||
  { tail -10 "$WORK/sc.log" >&2; fail "3: the control-plane log does not record the completed migration"; }
pass "3. follower $F was replaced by learner $T with the leader unchanged, offsets 5 5 and all records readable"

# ---- 4. writes continue under the new replica set ---------------------------
printf 'r6\nr7\nr8\n' > "$WORK/rec.txt"
"$EXE" produce --topic m1 --file "$WORK/rec.txt" --remote "$LEADER" > "$WORK/prod2.out" 2>&1 ||
  { cat "$WORK/prod2.out"; fail "4: produce after the migration failed"; }
OUT="$(wait_offsets "8 8")"
[ "$OUT" = "8 8" ] || { cat "$WORK/sc.log"; fail "4: offsets did not reach 8 8 after the migration (got $OUT)"; }
VIEW="$(view_lines)"
REPLICAS3="$(printf '%s\n' "$VIEW" | sed -E 's/.*replicas=([^ ]+) .*/\1/')"
contains_addr "$REPLICAS3" "$T" && ! contains_addr "$REPLICAS3" "$F" ||
  { printf '%s\n' "$VIEW" >&2; fail "4: the new replica set did not persist across writes"; }
pass "4. the new replica set ($T replacing $F) keeps writing: offsets 8 8"

echo "E2E-P137-CONTROLLED-REPLICA-MIGRATION: $PASS passed"
