#!/bin/bash
# E2E-P145-LEADER-BALANCE: automatic leader distribution (cluster rebalance
# --leaders) moves leadership between replicas by leader count; the replica
# set and data never move.
#
#   1. SC + spu-a/spu-b, rf=2 topic lv with four partitions (three records
#      each). First make all four leaders a with move-leader. A dry-run
#      --leaders plans two moves a -> b, starts nothing, and changes no leader.
#   2. pause a, start with --max-moves 1: one automatic move is active and
#      pending; --leaders --cancel withdraws it and leaves the leaders
#      unchanged. Resume a; replica sets and offsets 3 3 are intact.
#   3. --leaders --wait completes the balance: a and b each lead two
#      partitions, replica sets stay a/b, offsets stay 3 3, all records read,
#      and one more record per partition writes to 4 4.
#   4. --leaders with --to or --auto, and --max-moves 0 / --dry-run --wait,
#      are refused by name; status reports no pending automatic leader moves.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p145.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P145_SC_PORT:-19945}"
A_PORT="${MOONFLUX_P145_A_PORT:-19946}"
B_PORT="${MOONFLUX_P145_B_PORT:-19947}"

fail() { echo "E2E-P145-LEADER-BALANCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P145-LEADER-BALANCE PASS: $*"; PASS=$((PASS + 1)); }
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
leader_of() { "$EXE" cluster leader --topic lv --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic lv --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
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
read_records() { # partition expected leader
  "$EXE" consume --topic lv --partition "$1" --from 0 --remote "$3" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^lv-$1-" "$WORK/read-$1.out" || true)"
  [ "$n" = "$2" ] || { cat "$WORK/read-$1.err" "$WORK/read-$1.out" >&2; return 1; }
  return 0
}
leaders_count() { # address
  local n=0
  for p in 0 1 2 3; do
    [ "$(leader_of "$p")" = "$1" ] && n=$((n + 1))
  done
  printf '%s' "$n"
}
replicas_intact() { # views
  printf '%s\n' "$1" | while IFS= read -r line; do
    [ -n "$line" ] || continue
    r="$(replicas_of "$line")"
    case ",$r," in
      *",$A,$B,"*|*",$B,$A,"*) ;;
      *) exit 1 ;;
    esac
  done
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
A="127.0.0.1:$A_PORT"
B="127.0.0.1:$B_PORT"

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name lv --partitions 4 --replication-factor 2 \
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
  [ "$(printf '%s\n' "$VIEW" | grep -c '^    \[[0-3]\] ')" -eq 4 ] &&
    [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 4 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 4 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: lv did not get four placed partitions"; }
for p in 0 1 2 3; do
  printf 'lv-%s-a\nlv-%s-b\nlv-%s-c\n' "$p" "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic lv --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to lv[$p] failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "setup: lv[$p] did not reach 3 3 (got $OUT)"; }
done
# make all four leaders a, using the controlled move-leader primitive
for p in 0 1 2 3; do
  if [ "$(leader_of "$p")" != "$A" ]; then
    "$EXE" cluster move-leader --topic lv --partition "$p" --to "$A" --wait \
      --remote "$SC" > "$WORK/move-$p.out" 2>&1 ||
      { cat "$WORK/move-$p.out"; tail -10 "$WORK/sc.log" >&2; fail "setup: could not move lv[$p] leadership to a"; }
  fi
  [ "$(leader_of "$p")" = "$A" ] ||
    { fail "setup: lv[$p] is not led by a after arranging the starting imbalance"; }
done
# ---- 1. dry-run plan -------------------------------------------------------
"$EXE" cluster rebalance --leaders --topic lv --dry-run --remote "$SC" \
  > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out"; fail "1: --leaders --dry-run failed"; }
grep -q "plan: 2 move(s), dry run" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: the dry run did not plan two leader moves"; }
[ "$(grep -c '^lv\[' "$WORK/plan.out" || true)" -eq 2 ] ||
  { cat "$WORK/plan.out" >&2; fail "1: the dry-run plan did not print two move lines"; }
grep -q -- "-> $B$" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: the leader balance plan did not target b"; }
grep -q "leader balance plan (dry run): 2 move(s)" "$WORK/sc.log" ||
  { tail -10 "$WORK/sc.log" >&2; fail "1: the control plane did not record the dry-run plan"; }
"$EXE" cluster rebalance --leaders --status --remote "$SC" > "$WORK/status0.out" 2>&1 ||
  { cat "$WORK/status0.out"; fail "1: --leaders --status failed"; }
grep -q "pending=0 automatic leader move" "$WORK/status0.out" ||
  { cat "$WORK/status0.out" >&2; fail "1: a dry run left automatic leader moves pending"; }
[ "$(leaders_count "$A")" = "4" ] && [ "$(leaders_count "$B")" = "0" ] ||
  { fail "1: a dry run changed the leader distribution"; }
pass "1. all four lv leaders are a; --leaders --dry-run plans two moves a -> b and changes nothing"

# ---- 2. pause a, start one automatic move and cancel it --------------------
kill -STOP "$A_PID"
"$EXE" cluster rebalance --leaders --topic lv --max-moves 1 --remote "$SC" \
  > "$WORK/start1.out" 2>&1 ||
  { cat "$WORK/start1.out"; kill -CONT "$A_PID" 2>/dev/null || true; fail "2: --leaders --max-moves 1 failed"; }
grep -q "started 1 leader move(s), pending=1" "$WORK/start1.out" ||
  { cat "$WORK/start1.out" >&2; kill -CONT "$A_PID" 2>/dev/null || true; fail "2: --max-moves 1 did not start exactly one leader move"; }
"$EXE" cluster rebalance --leaders --status --remote "$SC" > "$WORK/status1.out" 2>&1
grep -q "pending=1 automatic leader move" "$WORK/status1.out" ||
  { cat "$WORK/status1.out" >&2; kill -CONT "$A_PID" 2>/dev/null || true; fail "2: the paused leader's automatic move was not pending"; }
"$EXE" cluster rebalance --leaders --cancel --remote "$SC" > "$WORK/cancel.out" 2>&1 ||
  { cat "$WORK/cancel.out"; kill -CONT "$A_PID" 2>/dev/null || true; fail "2: --leaders --cancel failed"; }
grep -q "withdrew 1 automatic leader move(s), pending=0" "$WORK/cancel.out" &&
  grep -q "leader balance cancelled: withdrew 1 automatic leader move" "$WORK/sc.log" ||
  { cat "$WORK/cancel.out" >&2; tail -10 "$WORK/sc.log" >&2; kill -CONT "$A_PID" 2>/dev/null || true; fail "2: cancel did not withdraw the automatic leader move"; }
kill -CONT "$A_PID"
wait_nodes spu-a spu-b || { cat "$WORK/sc.log"; fail "2: spu-a did not come back"; }
sleep 0.5
[ "$(leaders_count "$A")" = "4" ] && [ "$(leaders_count "$B")" = "0" ] ||
  { fail "2: cancelling an automatic leader move changed the leaders"; }
VIEW="$(views)"
replicas_intact "$VIEW" || { printf '%s\n' "$VIEW" >&2; fail "2: replica sets changed during the cancelled leader balance"; }
for p in 0 1 2 3; do
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "2: lv[$p] offsets changed to $OUT after cancel"; }
done
pass "2. with a paused, one automatic leader move stays pending; --leaders --cancel withdraws it and leaves leaders, replica sets and offsets 3 3 intact"

# ---- 3. the full leadership balance completes ------------------------------
"$EXE" cluster rebalance --leaders --topic lv --wait --remote "$SC" \
  > "$WORK/wait.out" 2>&1 ||
  { cat "$WORK/wait.out"; tail -16 "$WORK/sc.log" >&2; fail "3: --leaders --wait did not complete"; }
grep -q "no pending automatic leader moves remain (started 2 move(s))" "$WORK/wait.out" ||
  { cat "$WORK/wait.out" >&2; fail "3: --leaders --wait did not report a completed two-move balance"; }
grep -q "leader balance: started 2 leader move(s)" "$WORK/sc.log" ||
  { tail -12 "$WORK/sc.log" >&2; fail "3: the control plane did not record two automatic leader moves"; }
[ "$(leaders_count "$A")" = "2" ] && [ "$(leaders_count "$B")" = "2" ] ||
  { for p in 0 1 2 3; do leader_of "$p" >&2; done; fail "3: leaders are not balanced 2/2 after --leaders --wait"; }
VIEW="$(views)"
replicas_intact "$VIEW" || { printf '%s\n' "$VIEW" >&2; fail "3: replica sets changed during the leader balance"; }
for p in 0 1 2 3; do
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "3: lv[$p] offsets changed to $OUT after the leader balance"; }
  read_records "$p" 3 "$(leader_of "$p")" ||
    { fail "3: lv[$p] three records are not readable from its balanced leader"; }
  printf 'lv-%s-d\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic lv --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "3: produce to lv[$p] after leader balance failed"; }
  OUT="$(wait_offsets "$p" "4 4")"
  [ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "3: lv[$p] did not reach 4 4 after the leader balance (got $OUT)"; }
done
pass "3. --leaders --wait balanced leader counts to a=2/b=2 with replica sets, offsets and records preserved; writes reach 4 4"

# ---- 4. invalid combinations ------------------------------------------------
if "$EXE" cluster rebalance --leaders --to "$B" --topic lv --remote "$SC" \
    > "$WORK/bad-to.out" 2>&1; then
  cat "$WORK/bad-to.out" >&2
  fail "4: --leaders --to was accepted"
fi
grep -q "leaders and --to are mutually exclusive" "$WORK/bad-to.out" ||
  { cat "$WORK/bad-to.out" >&2; fail "4: --leaders --to was not refused by name"; }
if "$EXE" cluster rebalance --leaders --auto --topic lv --remote "$SC" \
    > "$WORK/bad-auto.out" 2>&1; then
  cat "$WORK/bad-auto.out" >&2
  fail "4: --leaders --auto was accepted"
fi
grep -q "leaders and --auto are mutually exclusive" "$WORK/bad-auto.out" ||
  { cat "$WORK/bad-auto.out" >&2; fail "4: --leaders --auto was not refused by name"; }
if "$EXE" cluster rebalance --leaders --max-moves 0 --topic lv --remote "$SC" \
    > "$WORK/bad0.out" 2>&1; then
  cat "$WORK/bad0.out" >&2
  fail "4: --leaders --max-moves 0 was accepted"
fi
grep -q "max-moves must be positive" "$WORK/bad0.out" ||
  { cat "$WORK/bad0.out" >&2; fail "4: --leaders --max-moves 0 was not refused by name"; }
if "$EXE" cluster rebalance --leaders --dry-run --wait --topic lv --remote "$SC" \
    > "$WORK/badcombo.out" 2>&1; then
  cat "$WORK/badcombo.out" >&2
  fail "4: --leaders --dry-run --wait was accepted"
fi
grep -q "cannot be combined" "$WORK/badcombo.out" ||
  { cat "$WORK/badcombo.out" >&2; fail "4: --leaders --dry-run --wait was not refused by name"; }
"$EXE" cluster rebalance --leaders --status --remote "$SC" > "$WORK/status-final.out" 2>&1
grep -q "pending=0 automatic leader move" "$WORK/status-final.out" ||
  { cat "$WORK/status-final.out" >&2; fail "4: leader balance left automatic moves pending"; }
pass "4. --leaders with --to/--auto, --max-moves 0 and --dry-run --wait are refused by name; status reports no pending automatic leader moves"

echo "E2E-P145-LEADER-BALANCE: $PASS passed"
