#!/bin/bash
# E2E-P147-REPAIR-OFFLINE-REPLICA: cluster rebalance --repair replaces a
# replica on an offline data node with a learner on a healthy online spu.
# Only the offline replica slot moves; the leader and the data stay.
#
#   1. SC + spu-a/spu-b, rf=2 topic rep with two partitions (two records
#      each); all leaders first moved to b. Start spu-c, wait for it, then
#      kill spu-a and wait until the control plane sees it offline.
#      --repair --dry-run plans two moves a -> c, starts nothing.
#   2. pause c, start with --max-moves 1: one repair migration is pending;
#      --repair --cancel withdraws it and the replicas stay a/b with offsets
#      2 2. Resume c.
#   3. --repair --wait completes both moves: every partition is on b/c (no
#      a), leaders stay b, offsets stay 2 2, both records read, and one more
#      record per partition writes to 3 3.
#   4. a second dry run plans nothing; --repair with --auto/--leaders/--to,
#      --max-moves 0 and --dry-run --wait are refused by name; status is
#      pending=0.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p147.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P147_SC_PORT:-19925}"
A_PORT="${MOONFLUX_P147_A_PORT:-19926}"
B_PORT="${MOONFLUX_P147_B_PORT:-19927}"
C_PORT="${MOONFLUX_P147_C_PORT:-19928}"

fail() { echo "E2E-P147-REPAIR-OFFLINE-REPLICA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P147-REPAIR-OFFLINE-REPLICA PASS: $*"; PASS=$((PASS + 1)); }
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
leader_of() { "$EXE" cluster leader --topic rep --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic rep --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
wait_offsets() {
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
wait_node_absent() {
  for _ in $(seq 1 160); do
    NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
    case "$NODES" in *"$1"*) ;; *) return 0 ;; esac
    sleep 0.25
  done
  return 1
}
read_records() { # partition expected
  "$EXE" consume --topic rep --partition "$1" --from 0 --remote "$(leader_of "$1")" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^rep-$1-" "$WORK/read-$1.out" || true)"
  [ "$n" = "$2" ] || { cat "$WORK/read-$1.err" "$WORK/read-$1.out" >&2; return 1; }
  return 0
}
replicas_pair() { # views expected second addr (leader is b, other must be x)
  printf '%s\n' "$1" | while IFS= read -r line; do
    [ -n "$line" ] || continue
    r="$(replicas_of "$line")"
    case ",$r," in
      *",$B,$2,"*|*",$2,$B,"*) ;;
      *) exit 1 ;;
    esac
  done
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
"$EXE" topic create --name rep --partitions 2 --replication-factor 2 \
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
  [ "$(printf '%s\n' "$VIEW" | grep -c '^    \[[01]\] ')" -eq 2 ] &&
    [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: rep did not get two placed partitions"; }
for p in 0 1; do
  printf 'rep-%s-a\nrep-%s-b\n' "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic rep --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to rep[$p] failed"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "setup: rep[$p] did not reach 2 2 (got $OUT)"; }
done
# make b the leader of both partitions, so killing a cannot change leadership
for p in 0 1; do
  if [ "$(leader_of "$p")" != "$B" ]; then
    "$EXE" cluster move-leader --topic rep --partition "$p" --to "$B" --wait \
      --remote "$SC" > "$WORK/move-$p.out" 2>&1 ||
      { cat "$WORK/move-$p.out"; tail -10 "$WORK/sc.log" >&2; fail "setup: could not move rep[$p] leadership to b"; }
  fi
  [ "$(leader_of "$p")" = "$B" ] ||
    { fail "setup: rep[$p] is not led by b"; }
done
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & C_PID=$!; PIDS="$PIDS $C_PID"
wait_for "$WORK/c.log" "listening on" 150 ||
  { cat "$WORK/c.log"; fail "setup: spu-c did not start"; }
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "setup: spu-c did not register"; }
sleep 1
# kill a (not retire): its replica slots become offline and need repair
kill -9 "$A_PID"
wait_node_absent spu-a || { cat "$WORK/sc.log"; fail "setup: spu-a never went offline"; }

# ---- 1. dry-run plans the offline replica slots onto c ---------------------
"$EXE" cluster rebalance --repair --topic rep --dry-run --remote "$SC" \
  > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out"; fail "1: --repair --dry-run failed"; }
grep -q "plan: 2 move(s), dry run" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: the dry run did not plan two repair moves"; }
grep -q -- "^rep\[0\] $A -> $C\$" "$WORK/plan.out" &&
  grep -q -- "^rep\[1\] $A -> $C\$" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: the plan did not replace both offline replicas of a with c"; }
grep -q "repair plan (dry run): 2 move(s)" "$WORK/sc.log" ||
  { tail -10 "$WORK/sc.log" >&2; fail "1: the control plane did not record the dry-run repair plan"; }
"$EXE" cluster rebalance --repair --status --remote "$SC" > "$WORK/status0.out" 2>&1 ||
  { cat "$WORK/status0.out"; fail "1: --repair --status failed"; }
grep -q "pending=0 repair migration" "$WORK/status0.out" ||
  { cat "$WORK/status0.out" >&2; fail "1: a dry run left repair migrations pending"; }
VIEW="$(views)"
replicas_pair "$VIEW" "$A" || { printf '%s\n' "$VIEW" >&2; fail "1: a dry run changed the replica sets"; }
pass "1. after spu-a failed, --repair --dry-run plans two moves of its replica slots to c and starts nothing"

# ---- 2. pause c, start one repair migration and cancel it ------------------
kill -STOP "$C_PID"
"$EXE" cluster rebalance --repair --topic rep --max-moves 1 --remote "$SC" \
  > "$WORK/start1.out" 2>&1 ||
  { cat "$WORK/start1.out"; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: --repair --max-moves 1 failed"; }
grep -q "started 1 repair migration(s), pending=1" "$WORK/start1.out" ||
  { cat "$WORK/start1.out" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: --max-moves 1 did not start exactly one repair migration"; }
"$EXE" cluster rebalance --repair --status --remote "$SC" > "$WORK/status1.out" 2>&1
grep -q "pending=1 repair migration" "$WORK/status1.out" ||
  { cat "$WORK/status1.out" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: the blocked repair was not pending"; }
"$EXE" cluster rebalance --repair --cancel --remote "$SC" > "$WORK/cancel.out" 2>&1 ||
  { cat "$WORK/cancel.out"; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: --repair --cancel failed"; }
grep -q "withdrew 1 repair migration(s), pending=0" "$WORK/cancel.out" &&
  grep -q "repair cancelled: withdrew 1 repair migration" "$WORK/sc.log" ||
  { cat "$WORK/cancel.out" >&2; tail -10 "$WORK/sc.log" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: cancel did not withdraw the repair migration"; }
kill -CONT "$C_PID"
wait_nodes spu-b spu-c || { cat "$WORK/sc.log"; fail "2: spu-c did not come back"; }
sleep 0.5
VIEW="$(views)"
replicas_pair "$VIEW" "$A" || { printf '%s\n' "$VIEW" >&2; fail "2: replica sets changed after cancelling repair"; }
for p in 0 1; do
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "2: rep[$p] offsets changed to $OUT after repair cancel"; }
done
pass "2. with c paused one repair migration stays pending; --repair --cancel withdraws it and leaves the offline replicas and offsets 2 2"

# ---- 3. the repair completes ------------------------------------------------
"$EXE" cluster rebalance --repair --topic rep --wait --remote "$SC" \
  > "$WORK/wait.out" 2>&1 ||
  { cat "$WORK/wait.out"; tail -16 "$WORK/sc.log" >&2; fail "3: --repair --wait did not complete"; }
grep -q "no pending repair migrations remain (started 2 move(s))" "$WORK/wait.out" ||
  { cat "$WORK/wait.out" >&2; fail "3: --repair --wait did not report a completed two-move repair"; }
grep -q "repair: started 2 offline-replica migration(s)" "$WORK/sc.log" ||
  { tail -12 "$WORK/sc.log" >&2; fail "3: the control plane did not record two repair migrations"; }
VIEW="$(views)"
replicas_pair "$VIEW" "$C" || { printf '%s\n' "$VIEW" >&2; fail "3: every repair partition is not on b/c"; }
for p in 0 1; do
  [ "$(leader_of "$p")" = "$B" ] ||
    { fail "3: rep[$p] changed leader during repair"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "3: rep[$p] offsets changed to $OUT after repair"; }
  read_records "$p" 2 || fail "3: rep[$p] records are not readable after repair"
  printf 'rep-%s-c\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic rep --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "3: produce to repaired rep[$p] failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "3: rep[$p] did not reach 3 3 after repair (got $OUT)"; }
done
pass "3. --repair --wait replaced a's replica slots with c on both partitions, keeping the leader, offsets 2 2 and data; writes reach 3 3"

# ---- 4. nothing left to repair; invalid combinations refused ---------------
"$EXE" cluster rebalance --repair --topic rep --dry-run --remote "$SC" \
  > "$WORK/plan2.out" 2>&1 ||
  { cat "$WORK/plan2.out"; fail "4: a second --repair --dry-run failed"; }
grep -q "no moves needed" "$WORK/plan2.out" ||
  { cat "$WORK/plan2.out" >&2; fail "4: a clustered with no offline replicas still planned repair moves"; }
for combo in "--auto" "--leaders" "--to $B"; do
  # shellcheck disable=SC2086
  if "$EXE" cluster rebalance --repair $combo --topic rep --remote "$SC" \
      > "$WORK/badcombo.out" 2>&1; then
    cat "$WORK/badcombo.out" >&2
    fail "4: --repair $combo was accepted"
  fi
  grep -q "mutually exclusive" "$WORK/badcombo.out" ||
    { cat "$WORK/badcombo.out" >&2; fail "4: --repair $combo was not refused by name"; }
done
if "$EXE" cluster rebalance --repair --max-moves 0 --topic rep --remote "$SC" \
    > "$WORK/bad0.out" 2>&1; then
  cat "$WORK/bad0.out" >&2
  fail "4: --repair --max-moves 0 was accepted"
fi
grep -q "max-moves must be positive" "$WORK/bad0.out" ||
  { cat "$WORK/bad0.out" >&2; fail "4: --repair --max-moves 0 was not refused by name"; }
if "$EXE" cluster rebalance --repair --dry-run --wait --topic rep --remote "$SC" \
    > "$WORK/badcombo.out" 2>&1; then
  cat "$WORK/badcombo.out" >&2
  fail "4: --repair --dry-run --wait was accepted"
fi
grep -q "cannot be combined" "$WORK/badcombo.out" ||
  { cat "$WORK/badcombo.out" >&2; fail "4: --repair --dry-run --wait was not refused by name"; }
"$EXE" cluster rebalance --repair --status --remote "$SC" > "$WORK/status-final.out" 2>&1
grep -q "pending=0 repair migration" "$WORK/status-final.out" ||
  { cat "$WORK/status-final.out" >&2; fail "4: repair left migrations pending"; }
pass "4. after repair a dry run plans nothing; --repair with --auto/--leaders/--to, --max-moves 0 and --dry-run --wait are refused by name; status is pending=0"

echo "E2E-P147-REPAIR-OFFLINE-REPLICA: $PASS passed"
