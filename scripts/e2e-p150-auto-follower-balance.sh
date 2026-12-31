#!/bin/bash
# E2E-P150-AUTO-FOLLOWER-BALANCE: SC --auto-follower-balance-ms N runs the
# follower balance planner periodically while SC is active. Default off, no
# leader moves, one interval can start at most --auto-follower-balance-max-moves
# migrations.
#
#   1. SC with interval 300ms / max 1 + spu-a/spu-b, rf=2 topic bal with four
#      partitions (two records each, all replicas a/b): start spu-c. Without a
#      manual rebalance the scheduler moves two follower slots to c over two
#      intervals: a/b/c hold 3/3/2 replicas, leaders are unchanged, offsets
#      stay 2 2 and records read; one more record per partition writes to 3 3.
#      The SC log shows two auto-follower-balance starts.
#   2. an automatic --auto --dry-run then finds nothing; sc refuses a zero
#      interval and an over-limit batch flag by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p150.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P150_SC_PORT:-19885}"
A_PORT="${MOONFLUX_P150_A_PORT:-19886}"
B_PORT="${MOONFLUX_P150_B_PORT:-19887}"
C_PORT="${MOONFLUX_P150_C_PORT:-19888}"

fail() { echo "E2E-P150-AUTO-FOLLOWER-BALANCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P150-AUTO-FOLLOWER-BALANCE PASS: $*"; PASS=$((PASS + 1)); }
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
count_node() { # views address
  printf '%s\n' "$1" | while IFS= read -r line; do
    [ -n "$line" ] || continue
    replicas_of "$line" | tr ',' '\n'
  done | grep -cx "$2" || true
}
leader_of() { "$EXE" cluster leader --topic bal --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic bal --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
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
read_records() {
  "$EXE" consume --topic bal --partition "$1" --from 0 --remote "$(leader_of "$1")" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^bal-$1-" "$WORK/read-$1.out" || true)"
  [ "$n" = "$2" ] || { cat "$WORK/read-$1.err" "$WORK/read-$1.out" >&2; return 1; }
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
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" \
  --auto-follower-balance-ms 300 --auto-follower-balance-max-moves 1 \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name bal --partitions 4 --replication-factor 2 \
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
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: bal did not get four placed partitions"; }
: > "$WORK/leaders.txt"
for p in 0 1 2 3; do
  L="$(leader_of "$p")"
  [ -n "$L" ] || { cat "$WORK/sc.log"; fail "setup: bal[$p] has no leader"; }
  printf '%s %s\n' "$p" "$L" >> "$WORK/leaders.txt"
  printf 'bal-%s-a\nbal-%s-b\n' "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic bal --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$L" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to bal[$p] failed"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "setup: bal[$p] did not reach 2 2 (got $OUT)"; }
done
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/c.log" "listening on" 150 ||
  { cat "$WORK/c.log"; fail "setup: spu-c did not start"; }
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "setup: spu-c did not register"; }

# ---- 1. the active SC balances followers on its interval -------------------
BALANCED=0
for _ in $(seq 1 160); do
  VIEW="$(views)"
  [ "$(count_node "$VIEW" "$C")" = "2" ] && { BALANCED=1; break; }
  sleep 0.25
done
[ "$BALANCED" = "1" ] ||
  { printf '%s\n' "$VIEW" >&2; tail -20 "$WORK/sc.log" >&2; fail "1: periodic follower balance did not move two replica slots to c"; }
[ "$(count_node "$VIEW" "$A")" = "3" ] && [ "$(count_node "$VIEW" "$B")" = "3" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "1: replica counts are not a=3 b=3 c=2"; }
[ "$(grep -c 'auto-follower-balance: started 1 learner migration' "$WORK/sc.log" || true)" -ge 2 ] ||
  { tail -20 "$WORK/sc.log" >&2; fail "1: the SC log does not show two automatic follower-balance rounds"; }
while read -r p L; do
  [ "$(leader_of "$p")" = "$L" ] || { fail "1: bal[$p] leader changed during automatic follower balance"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "1: bal[$p] offsets changed to $OUT after automatic balance"; }
  read_records "$p" 2 || fail "1: bal[$p] records are not readable after automatic balance"
  printf 'bal-%s-c\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic bal --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "1: produce to bal[$p] after automatic balance failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "1: bal[$p] did not reach 3 3 after automatic balance (got $OUT)"; }
done < "$WORK/leaders.txt"
pass "1. with --auto-follower-balance-ms 300 --auto-follower-balance-max-moves 1 the active SC moved two follower slots to c over two intervals; leaders stayed, offsets 2 2 and records read, writes reached 3 3"

# ---- 2. no manual moves left; invalid flags refused ------------------------
"$EXE" cluster rebalance --auto --topic bal --dry-run --remote "$SC" \
  > "$WORK/plan.out" 2>&1 || { cat "$WORK/plan.out"; fail "2: manual --auto --dry-run failed"; }
grep -q "no moves needed" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "2: automatic follower balance left moves for the manual planner"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad-sc" \
    --auto-follower-balance-ms 0 > "$WORK/bad-ms.out" 2>&1; then
  cat "$WORK/bad-ms.out" >&2
  fail "2: --auto-follower-balance-ms 0 was accepted"
fi
grep -q "auto-follower-balance-ms must be positive" "$WORK/bad-ms.out" ||
  { cat "$WORK/bad-ms.out" >&2; fail "2: --auto-follower-balance-ms 0 was not refused by name"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad-sc2" \
    --auto-follower-balance-ms 100 --auto-follower-balance-max-moves 1025 \
    > "$WORK/bad-moves.out" 2>&1; then
  cat "$WORK/bad-moves.out" >&2
  fail "2: --auto-follower-balance-max-moves 1025 was accepted"
fi
grep -q "auto-follower-balance-max-moves must be at most 1024" "$WORK/bad-moves.out" ||
  { cat "$WORK/bad-moves.out" >&2; fail "2: --auto-follower-balance-max-moves 1025 was not refused by name"; }
pass "2. after automatic balance a manual dry run finds nothing; zero interval and over-limit batch flags are refused by name"

echo "E2E-P150-AUTO-FOLLOWER-BALANCE: $PASS passed"
