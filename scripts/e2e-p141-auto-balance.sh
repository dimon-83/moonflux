#!/bin/bash
# E2E-P141-AUTO-BALANCE: automatic, multi-target follower rebalancing
# (cluster rebalance --auto). The plan moves follower slots from the most
# loaded nodes to the least loaded online spu, never the leader.
#
#   1. SC + spu-a/spu-b first; an rf=2 topic ev with four partitions (three
#      records each) lives only on a and b. Start spu-c and spu-d afterwards:
#      the existing partitions keep their replicas. --auto --dry-run prints four
#      moves to c and d, starts nothing, and leaves the replica sets unchanged.
#   2. stop the first planned target, --auto --max-moves 1 starts one learner
#      migration; --auto --status shows one pending; --auto --cancel withdraws
#      it and leaves the voting sets and offsets unchanged. Resume the target.
#   3. --auto --wait starts and completes the balance: a/b/c/d each hold two
#      replicas, every partition keeps its leader and its three records, and
#      offsets stay 3 3.
#   4. --max-moves 0 and --dry-run --wait are refused; one more record per
#      partition writes to 4 4 under the new replica sets.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p141.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P141_SC_PORT:-19986}"
A_PORT="${MOONFLUX_P141_A_PORT:-19987}"
B_PORT="${MOONFLUX_P141_B_PORT:-19988}"
C_PORT="${MOONFLUX_P141_C_PORT:-19989}"
D_PORT="${MOONFLUX_P141_D_PORT:-19990}"

fail() { echo "E2E-P141-AUTO-BALANCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P141-AUTO-BALANCE PASS: $*"; PASS=$((PASS + 1)); }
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
contains_addr() {
  case ",$1," in *",$2,"*) return 0 ;; esac
  return 1
}
count_node() { # views address -> how many replica slots
  printf '%s\n' "$1" | while IFS= read -r line; do
    [ -n "$line" ] || continue
    replicas_of "$line" | tr ',' '\n'
  done | grep -cx "$2" || true
}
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

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT" "$D_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
A="127.0.0.1:$A_PORT"
B="127.0.0.1:$B_PORT"
C="127.0.0.1:$C_PORT"
D="127.0.0.1:$D_PORT"

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name ev --partitions 4 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "setup: topic create failed"; }

"$EXE" spu --id spu-a --listen "$A" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & PIDS="$PIDS $!"
"$EXE" spu --id spu-b --listen "$B" --data-dir "$WORK/b" --sc "$SC" \
  > "$WORK/b.log" 2>&1 & PIDS="$PIDS $!"
for node in a b; do
  wait_for "$WORK/$node.log" "listening on" 150 ||
    { cat "$WORK/$node.log"; fail "setup: spu-$node did not start"; }
done
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in *spu-a*spu-b*) break ;; esac
  sleep 0.25
done
for _ in $(seq 1 120); do
  VIEW="$(views)"
  [ "$(printf '%s\n' "$VIEW" | grep -c '^    \[[0-3]\] ')" -eq 4 ] &&
    [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 4 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 4 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: ev did not get four placed partitions"; }
: > "$WORK/baseline.txt"
for p in 0 1 2 3; do
  L="$(leader_of "$p")"
  [ -n "$L" ] || { cat "$WORK/sc.log"; fail "setup: ev[$p] has no leader"; }
  printf '%s %s\n' "$p" "$L" >> "$WORK/baseline.txt"
  printf 'ev-%s-a\nev-%s-b\nev-%s-c\n' "$p" "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic ev --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$L" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to ev[$p] failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "setup: ev[$p] did not reach 3 3 (got $OUT)"; }
done

# ---- 1. two new spus; a dry-run plan names both new targets ----------------
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & C_PID=$!; PIDS="$PIDS $C_PID"
"$EXE" spu --id spu-d --listen "$D" --data-dir "$WORK/d" --sc "$SC" \
  > "$WORK/d.log" 2>&1 & D_PID=$!; PIDS="$PIDS $D_PID"
for node in c d; do
  wait_for "$WORK/$node.log" "listening on" 150 ||
    { cat "$WORK/$node.log"; fail "1: spu-$node did not start"; }
done
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in
    *spu-a*spu-b*spu-c*spu-d*|*spu-d*spu-c*spu-b*spu-a*) break ;;
  esac
  sleep 0.25
done
sleep 1
VIEW="$(views)"
[ "$(count_node "$VIEW" "$A")" = "4" ] && [ "$(count_node "$VIEW" "$B")" = "4" ] &&
  [ "$(count_node "$VIEW" "$C")" = "0" ] && [ "$(count_node "$VIEW" "$D")" = "0" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "1: starting c/d changed the existing ev replica sets"; }
"$EXE" cluster rebalance --auto --topic ev --dry-run --remote "$SC" \
  > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out"; fail "1: --auto --dry-run failed"; }
grep -q "plan: 4 move(s), dry run" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: the dry run did not plan four moves"; }
grep -q -- "-> $C$" "$WORK/plan.out" && grep -q -- "-> $D$" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: the plan did not distribute moves across c and d"; }
grep -q "balance plan (dry run): 4 move(s)" "$WORK/sc.log" ||
  { tail -8 "$WORK/sc.log" >&2; fail "1: the control plane did not record the plan"; }
"$EXE" cluster rebalance --auto --status --remote "$SC" > "$WORK/status0.out" 2>&1 ||
  { cat "$WORK/status0.out"; fail "1: --auto --status failed"; }
grep -q "pending=0 automatic" "$WORK/status0.out" ||
  { cat "$WORK/status0.out" >&2; fail "1: a dry run left automatic migrations pending"; }
VIEW="$(views)"
[ "$(count_node "$VIEW" "$C")" = "0" ] && [ "$(count_node "$VIEW" "$D")" = "0" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "1: a dry run changed the replica sets"; }
FIRST_TARGET="$(grep -m1 '^ev\[' "$WORK/plan.out" | sed -E 's/.* -> //')"
case "$FIRST_TARGET" in
  "$C") STOP_PID="$C_PID" ;;
  "$D") STOP_PID="$D_PID" ;;
  *) fail "1: the first planned target ($FIRST_TARGET) is not one of the new spus" ;;
esac
pass "1. dry run plans four follower moves to both new spus without starting anything (baseline: a/b four replicas each)"

# ---- 2. start one move, block it by stopping the learner, cancel it --------
kill -STOP "$STOP_PID"
"$EXE" cluster rebalance --auto --topic ev --max-moves 1 --remote "$SC" \
  > "$WORK/start1.out" 2>&1 ||
  { cat "$WORK/start1.out"; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: --auto --max-moves 1 failed"; }
grep -q "started 1 learner migration(s)" "$WORK/start1.out" ||
  { cat "$WORK/start1.out" >&2; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: --max-moves 1 did not start exactly one migration"; }
"$EXE" cluster rebalance --auto --status --remote "$SC" > "$WORK/status1.out" 2>&1
grep -q "pending=1 automatic" "$WORK/status1.out" ||
  { cat "$WORK/status1.out" >&2; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: the blocked learner migration was not pending"; }
"$EXE" cluster rebalance --auto --cancel --remote "$SC" > "$WORK/cancel.out" 2>&1 ||
  { cat "$WORK/cancel.out"; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: --auto --cancel failed"; }
grep -q "withdrew 1 automatic learner migration(s), pending=0" "$WORK/cancel.out" ||
  { cat "$WORK/cancel.out" >&2; kill -CONT "$STOP_PID" 2>/dev/null || true; fail "2: cancel did not withdraw the automatic migration"; }
kill -CONT "$STOP_PID"
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in *spu-c*spu-d*) break ;; esac
  sleep 0.25
done
sleep 0.5
VIEW="$(views)"
[ "$(count_node "$VIEW" "$A")" = "4" ] && [ "$(count_node "$VIEW" "$B")" = "4" ] &&
  [ "$(count_node "$VIEW" "$C")" = "0" ] && [ "$(count_node "$VIEW" "$D")" = "0" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "2: cancel did not leave the voting replica sets untouched"; }
for p in 0 1 2 3; do
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "2: ev[$p] offsets changed after cancel (got $OUT)"; }
done
pass "2. a blocked automatic migration shows pending, --auto --cancel withdraws it and leaves replica sets and offsets unchanged"

# ---- 3. the full automatic balance completes on every partition ------------
"$EXE" cluster rebalance --auto --topic ev --wait --remote "$SC" \
  > "$WORK/wait.out" 2>&1 ||
  { cat "$WORK/wait.out"; tail -12 "$WORK/sc.log" >&2; fail "3: --auto --wait did not complete"; }
grep -q "no pending automatic learner migrations remain (started 4 move(s))" "$WORK/wait.out" ||
  { cat "$WORK/wait.out" >&2; fail "3: --wait did not report a completed four-move balance"; }
grep -q "balance: started 4 learner migration(s)" "$WORK/sc.log" ||
  { tail -12 "$WORK/sc.log" >&2; fail "3: the control plane did not start four automatic migrations"; }
VIEW="$(views)"
for addr in "$A" "$B" "$C" "$D"; do
  [ "$(count_node "$VIEW" "$addr")" = "2" ] ||
    { printf '%s\n' "$VIEW" >&2; fail "3: $addr does not hold two ev replicas after the balance"; }
done
while read -r p L; do
  [ "$(leader_of "$p")" = "$L" ] ||
    { fail "3: ev[$p] changed leader from $L to $(leader_of "$p")"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "3: ev[$p] offsets changed to $OUT after the balance"; }
  "$EXE" consume --topic ev --partition "$p" --from 0 --remote "$L" \
    | cut -f4 > "$WORK/read-$p.out" 2> "$WORK/read-$p.err" ||
    { cat "$WORK/read-$p.err"; fail "3: consume from ev[$p] failed after the balance"; }
  [ "$(grep -c "^ev-$p-" "$WORK/read-$p.out" || true)" -eq 3 ] ||
    { cat "$WORK/read-$p.out" >&2; fail "3: the three records of ev[$p] are not readable after the balance"; }
done < "$WORK/baseline.txt"
pass "3. --auto --wait balanced a/b/c/d to two replicas each; leaders, offsets 3 3 and all records preserved"

# ---- 4. bad flags are refused; the balanced sets keep writing --------------
if "$EXE" cluster rebalance --auto --topic ev --max-moves 0 --remote "$SC" \
    > "$WORK/bad0.out" 2>&1; then
  cat "$WORK/bad0.out" >&2
  fail "4: --max-moves 0 was accepted"
fi
grep -q "max-moves must be positive" "$WORK/bad0.out" ||
  { cat "$WORK/bad0.out" >&2; fail "4: --max-moves 0 was not refused by name"; }
if "$EXE" cluster rebalance --auto --topic ev --dry-run --wait --remote "$SC" \
    > "$WORK/badcombo.out" 2>&1; then
  cat "$WORK/badcombo.out" >&2
  fail "4: --dry-run --wait was accepted"
fi
grep -q "cannot be combined" "$WORK/badcombo.out" ||
  { cat "$WORK/badcombo.out" >&2; fail "4: --dry-run --wait was not refused by name"; }
if "$EXE" cluster rebalance --auto --to "$A" --topic ev --remote "$SC" \
    > "$WORK/badboth.out" 2>&1; then
  cat "$WORK/badboth.out" >&2
  fail "4: --auto --to was accepted"
fi
grep -q "auto and --to are mutually exclusive" "$WORK/badboth.out" ||
  { cat "$WORK/badboth.out" >&2; fail "4: --auto --to was not refused by name"; }
if "$EXE" cluster rebalance --to "$A" --dry-run --topic ev --remote "$SC" \
    > "$WORK/badonly.out" 2>&1; then
  cat "$WORK/badonly.out" >&2
  fail "4: --dry-run without --auto was accepted"
fi
grep -q "only valid with --auto" "$WORK/badonly.out" ||
  { cat "$WORK/badonly.out" >&2; fail "4: --dry-run without --auto was not refused by name"; }
while read -r p L; do
  printf 'ev-%s-d\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic ev --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$L" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "4: produce to balanced ev[$p] failed"; }
  OUT="$(wait_offsets "$p" "4 4")"
  [ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "4: ev[$p] did not reach 4 4 after the balance (got $OUT)"; }
done < "$WORK/baseline.txt"
pass "4. --max-moves 0 and --dry-run --wait are refused by name; all four partitions write to 4 4 on the balanced replica sets"

echo "E2E-P141-AUTO-BALANCE: $PASS passed"
