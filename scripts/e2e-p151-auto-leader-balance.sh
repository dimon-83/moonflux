#!/bin/bash
# E2E-P151-AUTO-LEADER-BALANCE: SC --auto-leader-balance-ms N runs the leader
# balance planner periodically while SC is active. Leaders move only between
# existing replicas; replica sets and data never move.
#
#   1. SC with interval 300ms / max 1 + spu-a/spu-b, rf=2 topic lvb with four
#      partitions (two records each, leaders alternating). Drain a --wait so
#      all leaders sit on b, then cancel the drain; without a manual --leaders
#      the SC moves leaders back to a over two intervals (a=2, b=2). Replica
#      sets stay a/b, offsets stay 2 2, records read, and one more record per
#      partition writes to 3 3. The SC log shows two auto-leader-balance starts.
#   2. a manual --leaders --dry-run then finds nothing; sc refuses a zero
#      interval and an over-limit batch flag by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p151.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P151_SC_PORT:-19875}"
A_PORT="${MOONFLUX_P151_A_PORT:-19876}"
B_PORT="${MOONFLUX_P151_B_PORT:-19877}"

fail() { echo "E2E-P151-AUTO-LEADER-BALANCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P151-AUTO-LEADER-BALANCE PASS: $*"; PASS=$((PASS + 1)); }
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
leader_of() { "$EXE" cluster leader --topic lvb --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic lvb --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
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
leaders_count() {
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
read_records() {
  "$EXE" consume --topic lvb --partition "$1" --from 0 --remote "$(leader_of "$1")" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^lvb-$1-" "$WORK/read-$1.out" || true)"
  [ "$n" = "$2" ] || { cat "$WORK/read-$1.err" "$WORK/read-$1.out" >&2; return 1; }
  return 0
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
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" \
  --auto-leader-balance-ms 300 --auto-leader-balance-max-moves 1 \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name lvb --partitions 4 --replication-factor 2 \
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
wait_nodes spu-a spu-b || { cat "$WORK/sc.log"; fail "setup: spu-a/spu-b did not register"; }
for _ in $(seq 1 120); do
  VIEW="$(views)"
  [ "$(printf '%s\n' "$VIEW" | grep -c '^    \[[0-3]\] ')" -eq 4 ] &&
    [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 4 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 4 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: lvb did not get four placed partitions"; }
for p in 0 1 2 3; do
  printf 'lvb-%s-a\nlvb-%s-b\n' "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic lvb --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to lvb[$p] failed"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "setup: lvb[$p] did not reach 2 2 (got $OUT)"; }
done
# move every leader to b via a drain, then cancel the drain: this is the
# imbalance the automatic leader balancer must repair.
"$EXE" cluster drain --node "$A" --wait --remote "$SC" > "$WORK/drain.out" 2>&1 ||
  { cat "$WORK/drain.out"; tail -12 "$WORK/sc.log" >&2; fail "setup: draining a failed"; }
"$EXE" cluster drain --node "$A" --cancel --remote "$SC" > "$WORK/drain-cancel.out" 2>&1 ||
  { cat "$WORK/drain-cancel.out"; fail "setup: cancelling the drain of a failed"; }
for _ in $(seq 1 80); do
  [ "$(leaders_count "$B")" = "4" ] && break
  sleep 0.1
done
# At this point the auto leader balancer may already be moving leaders back;
# wait for the balanced end state rather than for a transient snapshot.
BALANCED=0
for _ in $(seq 1 160); do
  if [ "$(leaders_count "$A")" = "2" ] && [ "$(leaders_count "$B")" = "2" ]; then
    BALANCED=1
    break
  fi
  sleep 0.25
done
[ "$BALANCED" = "1" ] ||
  { for p in 0 1 2 3; do leader_of "$p" >&2; done; tail -20 "$WORK/sc.log" >&2; fail "1: automatic leader balance did not reach a=2 b=2"; }
[ "$(grep -c 'auto-leader-balance: started 1 leader move' "$WORK/sc.log" || true)" -ge 2 ] ||
  { tail -20 "$WORK/sc.log" >&2; fail "1: the SC log does not show two automatic leader-balance starts"; }
VIEW="$(views)"
replicas_intact "$VIEW" || { printf '%s\n' "$VIEW" >&2; fail "1: replica sets changed during automatic leader balance"; }
for p in 0 1 2 3; do
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "1: lvb[$p] offsets changed to $OUT after automatic leader balance"; }
  read_records "$p" 2 || fail "1: lvb[$p] records are not readable after automatic leader balance"
  printf 'lvb-%s-c\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic lvb --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "1: produce to lvb[$p] after automatic leader balance failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "1: lvb[$p] did not reach 3 3 after automatic leader balance (got $OUT)"; }
done
pass "1. with --auto-leader-balance-ms 300 --auto-leader-balance-max-moves 1 the active SC moved two leaders back to a over two intervals (a=2,b=2), replica sets and offsets 2 2 intact, records read, writes reached 3 3"

# ---- 2. no manual moves left; invalid auto flags refused -------------------
"$EXE" cluster rebalance --leaders --topic lvb --dry-run --remote "$SC" \
  > "$WORK/plan.out" 2>&1 || { cat "$WORK/plan.out"; fail "2: manual --leaders --dry-run failed"; }
grep -q "no moves needed" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "2: automatic leader balance left moves for the manual planner"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad-sc" \
    --auto-leader-balance-ms 0 > "$WORK/bad-ms.out" 2>&1; then
  cat "$WORK/bad-ms.out" >&2
  fail "2: --auto-leader-balance-ms 0 was accepted"
fi
grep -q "auto-leader-balance-ms must be positive" "$WORK/bad-ms.out" ||
  { cat "$WORK/bad-ms.out" >&2; fail "2: --auto-leader-balance-ms 0 was not refused by name"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad-sc2" \
    --auto-leader-balance-ms 100 --auto-leader-balance-max-moves 1025 \
    > "$WORK/bad-moves.out" 2>&1; then
  cat "$WORK/bad-moves.out" >&2
  fail "2: --auto-leader-balance-max-moves 1025 was accepted"
fi
grep -q "auto-leader-balance-max-moves must be at most 1024" "$WORK/bad-moves.out" ||
  { cat "$WORK/bad-moves.out" >&2; fail "2: --auto-leader-balance-max-moves 1025 was not refused by name"; }
pass "2. after automatic leader balance a manual dry run finds nothing; zero interval and over-limit batch flags are refused by name"

echo "E2E-P151-AUTO-LEADER-BALANCE: $PASS passed"
