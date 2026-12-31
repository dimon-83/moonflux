#!/bin/bash
# E2E-P144-MOVE-LEADER: controlled per-partition leader moves. The old leader
# is withdrawn from the view until two heartbeats prove it stepped down, then
# the named caught-up replica is nominated; the replica set never changes.
#
#   1. SC + spu-a/spu-b, rf=2 topic ev with two partitions (three records
#      each): move ev[0] from its leader to the follower with --wait. The new
#      leader is the target, the replica set is still a/b, offsets stay 3 3,
#      all records read, and one more record writes to 4 4.
#   2. pause the new leader, start a move back (active, no heartbeat proof),
#      then --cancel it: the old leader is visible again, the move is gone,
#      replica set and offsets 4 4 are unchanged. Resume the node.
#   3. move ev[0] back with --wait; data and writes stay intact (to 5 5).
#      --to the current leader, an unregistered address and a registered spu
#      that is not a replica are refused; --status reports no active move.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p144.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P144_SC_PORT:-19955}"
A_PORT="${MOONFLUX_P144_A_PORT:-19956}"
B_PORT="${MOONFLUX_P144_B_PORT:-19957}"
C_PORT="${MOONFLUX_P144_C_PORT:-19958}"

fail() { echo "E2E-P144-MOVE-LEADER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P144-MOVE-LEADER PASS: $*"; PASS=$((PASS + 1)); }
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
views() { "$EXE" cluster status --remote "$SC" 2>/dev/null | grep '^    \[' || true; }
replicas_of() { printf '%s\n' "$1" | sed -E 's/.*replicas=([^ ]+) .*/\1/'; }
leader_of() { "$EXE" cluster leader --topic ev --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic ev --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
wait_offsets() { # partition expected
  local out=""
  for _ in $(seq 1 80); do
    out="$(offsets_of "$1")"
    [ "$out" = "$2" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
wait_nodes() {
  for _ in $(seq 1 140); do
    NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
    local ok=1
    for want in "$@"; do
      case "$NODES" in *"$want"*) ;; *) ok=0 ;; esac
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
read_records() { # partition label-count expected leader
  "$EXE" consume --topic ev --partition "$1" --from 0 --remote "$4" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^ev-$1-" "$WORK/read-$1.out" || true)"
  [ "$n" = "$3" ] || { cat "$WORK/read-$1.err" "$WORK/read-$1.out" >&2; return 1; }
  return 0
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
A="127.0.0.1:$A_PORT"
B="127.0.0.1:$B_PORT"
C="127.0.0.1:$C_PORT"

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name ev --partitions 2 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "setup: topic create failed"; }
"$EXE" spu --id spu-a --listen "$A" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
"$EXE" spu --id spu-b --listen "$B" --data-dir "$WORK/b" --sc "$SC" \
  > "$WORK/b.log" 2>&1 & B_PID=$!; PIDS="$PIDS $B_PID"
for node in a b; do
  wait_for "$WORK/$node.log" "listening on" 150 ||
    { cat "$WORK/$node.log"; fail "setup: spu-$node did not start"; }
done
wait_nodes spu-a spu-b || { cat "$WORK/sc.log"; fail "setup: spu-a/spu-b did not register"; }
for _ in $(seq 1 120); do
  VIEW="$(views)"
  [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: ev did not get two placed partitions"; }
for p in 0 1; do
  printf 'ev-%s-a\nev-%s-b\nev-%s-c\n' "$p" "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic ev --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to ev[$p] failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "setup: ev[$p] did not reach 3 3 (got $OUT)"; }
done
L0="$(leader_of 0)"
VIEW0="$(printf '%s\n' "$(views)" | grep '^    \[0\] ')"
F0=""
for addr in "$A" "$B"; do
  if [ "$addr" != "$L0" ] && replicas_of "$VIEW0" | tr ',' '\n' | grep -qx "$addr"; then
    F0="$addr"
  fi
done
[ -n "$F0" ] || { printf '%s\n' "$VIEW0" >&2; fail "setup: could not identify the follower of ev[0] (leader $L0)"; }
L1="$(leader_of 1)"

# ---- 1. move leadership of ev[0] to its follower ---------------------------
"$EXE" cluster move-leader --topic ev --partition 0 --to "$F0" --wait \
  --remote "$SC" > "$WORK/move1.out" 2>&1 ||
  { cat "$WORK/move1.out"; tail -12 "$WORK/sc.log" >&2; fail "1: move-leader --wait did not complete"; }
grep -q "active=false leader=$F0" "$WORK/move1.out" ||
  { cat "$WORK/move1.out" >&2; fail "1: the completed move did not leave the target leading"; }
grep -q "moving leadership of ev\[0\] from $L0 to $F0" "$WORK/sc.log" &&
  grep -q "offering ev\[0\] to $F0 (planned leader move from $L0)" "$WORK/sc.log" &&
  grep -q "elected $F0 leader of ev\[0\]" "$WORK/sc.log" ||
  { tail -14 "$WORK/sc.log" >&2; fail "1: the control-plane log does not show the planned leader move"; }
[ "$(leader_of 0)" = "$F0" ] || { fail "1: ev[0] is not led by $F0 after the move"; }
[ "$(leader_of 1)" = "$L1" ] || { fail "1: ev[1] leader changed while moving ev[0]"; }
REPLICAS="$(replicas_of "$VIEW0")"
case ",$REPLICAS," in
  *",$A,$B,"*|*",$B,$A,"*) ;;
  *) fail "1: ev[0] replica set changed during the leader move ($REPLICAS)" ;;
esac
OUT="$(wait_offsets 0 "3 3")"
[ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "1: ev[0] offsets changed to $OUT after the leader move"; }
read_records 0 x 3 "$F0" || fail "1: ev[0] records are not readable from the new leader"
printf 'ev-0-d\n' > "$WORK/in-0-more.txt"
"$EXE" produce --topic ev --partition 0 --file "$WORK/in-0-more.txt" \
  --remote "$(leader_of 0)" > "$WORK/prod-0-more.out" 2>&1 ||
  { cat "$WORK/prod-0-more.out"; fail "1: produce to ev[0] after the leader move failed"; }
OUT="$(wait_offsets 0 "4 4")"
[ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "1: ev[0] did not reach 4 4 after the leader move (got $OUT)"; }
pass "1. ev[0] leadership moved from $L0 to $F0 with the replica set unchanged, offsets 3 3 and data readable"

# ---- 2. pause the new leader, start a move back and cancel it --------------
STOP_PID=""
if [ "$F0" = "$A" ]; then STOP_PID="$A_PID"; else STOP_PID="$B_PID"; fi
kill -STOP "$STOP_PID"
"$EXE" cluster move-leader --topic ev --partition 0 --to "$L0" \
  --remote "$SC" > "$WORK/move2.out" 2>&1 ||
  { cat "$WORK/move2.out"; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: starting a move from a paused leader failed"; }
grep -q "active=true leader=$F0 target=$L0" "$WORK/move2.out" ||
  { cat "$WORK/move2.out" >&2; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: the paused leader's move is not reported active"; }
"$EXE" cluster move-leader --topic ev --partition 0 --cancel \
  --remote "$SC" > "$WORK/cancel.out" 2>&1 ||
  { cat "$WORK/cancel.out"; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: move-leader --cancel failed"; }
grep -q "active=false leader=$F0" "$WORK/cancel.out" &&
  grep -q "leader move cancelled for ev\[0\]" "$WORK/sc.log" ||
  { cat "$WORK/cancel.out" >&2; tail -12 "$WORK/sc.log" >&2; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: cancel did not withdraw the leader move"; }
kill -CONT "$STOP_PID"
wait_nodes spu-a spu-b || { cat "$WORK/sc.log"; fail "2: the paused leader did not come back"; }
sleep 0.5
[ "$(leader_of 0)" = "$F0" ] || { fail "2: cancelling changed ev[0]'s leader from $F0"; }
REPLICAS="$(replicas_of "$(views | grep '^    \[0\] ')")"
case ",$REPLICAS," in
  *",$A,$B,"*|*",$B,$A,"*) ;;
  *) fail "2: ev[0] replica set changed during the cancelled move ($REPLICAS)" ;;
esac
OUT="$(wait_offsets 0 "4 4")"
[ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "2: ev[0] offsets changed to $OUT after cancelling the move"; }
read_records 0 x 4 "$F0" || fail "2: ev[0] records are not readable after cancelling the move"
pass "2. with the leader paused the move stays active (no heartbeat proof), --cancel restores the leader and leaves replica set and offsets 4 4 intact"

# ---- 3. move back; refusals and status -------------------------------------
"$EXE" cluster move-leader --topic ev --partition 0 --to "$L0" --wait \
  --remote "$SC" > "$WORK/move3.out" 2>&1 ||
  { cat "$WORK/move3.out"; tail -12 "$WORK/sc.log" >&2; fail "3: moving leadership back did not complete"; }
grep -q "active=false leader=$L0" "$WORK/move3.out" ||
  { cat "$WORK/move3.out" >&2; fail "3: the leader move back did not end with $L0 leading"; }
OUT="$(wait_offsets 0 "4 4")"
[ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "3: ev[0] offsets changed to $OUT after moving leadership back"; }
printf 'ev-0-e\n' > "$WORK/in-0-final.txt"
"$EXE" produce --topic ev --partition 0 --file "$WORK/in-0-final.txt" \
  --remote "$(leader_of 0)" > "$WORK/prod-0-final.out" 2>&1 ||
  { cat "$WORK/prod-0-final.out"; fail "3: produce to ev[0] after moving leadership back failed"; }
OUT="$(wait_offsets 0 "5 5")"
[ "$OUT" = "5 5" ] || { cat "$WORK/sc.log"; fail "3: ev[0] did not reach 5 5 (got $OUT)"; }
read_records 0 x 5 "$L0" || fail "3: ev[0] records are not readable after moving leadership back"
"$EXE" cluster move-leader --topic ev --partition 0 --status \
  --remote "$SC" > "$WORK/status.out" 2>&1 ||
  { cat "$WORK/status.out"; fail "3: move-leader --status failed"; }
grep -q "active=false leader=$L0" "$WORK/status.out" ||
  { cat "$WORK/status.out" >&2; fail "3: status does not report the leader and no active move"; }
if "$EXE" cluster move-leader --topic ev --partition 0 --to "$L0" \
    --remote "$SC" > "$WORK/bad-current.out" 2>&1; then
  cat "$WORK/bad-current.out" >&2
  fail "3: moving leadership to the current leader was accepted"
fi
grep -q "is already the leader" "$WORK/bad-current.out" ||
  { cat "$WORK/bad-current.out" >&2; fail "3: the current-leader refusal was not by name"; }
if "$EXE" cluster move-leader --topic ev --partition 0 --to "127.0.0.1:1" \
    --remote "$SC" > "$WORK/bad-unknown.out" 2>&1; then
  cat "$WORK/bad-unknown.out" >&2
  fail "3: an unregistered leader target was accepted"
fi
grep -q "is not a registered node" "$WORK/bad-unknown.out" ||
  { cat "$WORK/bad-unknown.out" >&2; fail "3: the unregistered-target refusal was not by name"; }
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & C_PID=$!; PIDS="$PIDS $C_PID"
wait_for "$WORK/c.log" "listening on" 150 ||
  { cat "$WORK/c.log"; fail "3: spu-c did not start"; }
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "3: spu-c did not register"; }
if "$EXE" cluster move-leader --topic ev --partition 0 --to "$C" \
    --remote "$SC" > "$WORK/bad-nonreplica.out" 2>&1; then
  cat "$WORK/bad-nonreplica.out" >&2
  fail "3: a registered spu outside the replica set was accepted as leader target"
fi
grep -q "is not a replica" "$WORK/bad-nonreplica.out" ||
  { cat "$WORK/bad-nonreplica.out" >&2; fail "3: the non-replica refusal was not by name"; }
pass "3. leadership moved back with data and writes intact (5 5); current-leader, unregistered and non-replica targets are refused by name"

echo "E2E-P144-MOVE-LEADER: $PASS passed"
