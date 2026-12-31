#!/bin/bash
# E2E-P149-AUTO-REPAIR: SC --auto-repair-ms N runs the offline-replica repair
# planner periodically while SC is active. One tick repairs at most
# --auto-repair-max-moves replicas; the default is off, and the manual
# `cluster rebalance --repair` command remains available.
#
#   1. SC --auto-repair-ms 300 --auto-repair-max-moves 1 + spu-a/spu-b, rf=2
#      topic auto with two partitions; all leaders b. Start spu-c, kill spu-a
#      and wait until it is offline. Without any manual repair command the SC
#      starts repairs one at a time: both partitions move from a to c, leaders
#      stay b, offsets stay 2 2, records read, and writes continue to 3 3.
#      The SC log shows two auto-repair starts.
#   2. a manual --repair --dry-run then plans nothing; sc refuses a zero
#      --auto-repair-ms and an over-limit --auto-repair-max-moves.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p149.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P149_SC_PORT:-19895}"
A_PORT="${MOONFLUX_P149_A_PORT:-19896}"
B_PORT="${MOONFLUX_P149_B_PORT:-19897}"
C_PORT="${MOONFLUX_P149_C_PORT:-19898}"

fail() { echo "E2E-P149-AUTO-REPAIR FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P149-AUTO-REPAIR PASS: $*"; PASS=$((PASS + 1)); }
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
leader_of() { "$EXE" cluster leader --topic auto --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic auto --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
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
replicas_pair() { # views expected-other (leader is b)
  printf '%s\n' "$1" | while IFS= read -r line; do
    [ -n "$line" ] || continue
    r="$(replicas_of "$line")"
    case ",$r," in
      *",$B,$2,"*|*",$2,$B,"*) ;;
      *) exit 1 ;;
    esac
  done
}
read_records() {
  "$EXE" consume --topic auto --partition "$1" --from 0 --remote "$(leader_of "$1")" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^auto-$1-" "$WORK/read-$1.out" || true)"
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
  --auto-repair-ms 300 --auto-repair-max-moves 1 \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name auto --partitions 2 --replication-factor 2 \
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
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: auto did not get two placed partitions"; }
for p in 0 1; do
  printf 'auto-%s-a\nauto-%s-b\n' "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic auto --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to auto[$p] failed"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "setup: auto[$p] did not reach 2 2 (got $OUT)"; }
done
for p in 0 1; do
  if [ "$(leader_of "$p")" != "$B" ]; then
    "$EXE" cluster move-leader --topic auto --partition "$p" --to "$B" --wait \
      --remote "$SC" > "$WORK/move-$p.out" 2>&1 ||
      { cat "$WORK/move-$p.out"; tail -10 "$WORK/sc.log" >&2; fail "setup: could not move auto[$p] leadership to b"; }
  fi
  [ "$(leader_of "$p")" = "$B" ] || { fail "setup: auto[$p] is not led by b"; }
done
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & C_PID=$!; PIDS="$PIDS $C_PID"
wait_for "$WORK/c.log" "listening on" 150 ||
  { cat "$WORK/c.log"; fail "setup: spu-c did not start"; }
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "setup: spu-c did not register"; }
sleep 1
kill -9 "$A_PID"
wait_node_absent spu-a || { cat "$WORK/sc.log"; fail "setup: spu-a never went offline"; }

# ---- 1. the SC repairs automatically, one move per interval ----------------
REPAIRED=0
for _ in $(seq 1 160); do
  VIEW="$(views)"
  if replicas_pair "$VIEW" "$C"; then
    REPAIRED=1
    break
  fi
  sleep 0.25
done
[ "$REPAIRED" = "1" ] ||
  { printf '%s\n' "$VIEW" >&2; tail -20 "$WORK/sc.log" >&2; fail "1: automatic repair did not move both offline replica slots to c"; }
[ "$(grep -c 'auto-repair: started 1 offline-replica migration' "$WORK/sc.log" || true)" -ge 2 ] ||
  { tail -20 "$WORK/sc.log" >&2; fail "1: the SC log does not show two automatic repair rounds"; }
grep -q "repair: started" "$WORK/sc.log" || true
for p in 0 1; do
  [ "$(leader_of "$p")" = "$B" ] || { fail "1: auto[$p] changed leader during automatic repair"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "1: auto[$p] offsets changed to $OUT after automatic repair"; }
  read_records "$p" 2 || fail "1: auto[$p] records are not readable after automatic repair"
  printf 'auto-%s-c\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic auto --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "1: produce to auto[$p] after automatic repair failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "1: auto[$p] did not reach 3 3 after automatic repair (got $OUT)"; }
done
pass "1. with --auto-repair-ms 300 --auto-repair-max-moves 1 the active SC repaired both offline slots from a to c one per interval, keeping leader and offsets 2 2; writes reach 3 3"

# ---- 2. no manual work remains; invalid auto flags are refused -------------
"$EXE" cluster rebalance --repair --topic auto --dry-run --remote "$SC" \
  > "$WORK/plan.out" 2>&1 || { cat "$WORK/plan.out"; fail "2: manual --repair --dry-run failed"; }
grep -q "no moves needed" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "2: automatic repair left offline replicas for manual repair"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad-sc" \
    --auto-repair-ms 0 > "$WORK/bad-ms.out" 2>&1; then
  cat "$WORK/bad-ms.out" >&2
  fail "2: --auto-repair-ms 0 was accepted"
fi
grep -q "auto-repair-ms must be positive" "$WORK/bad-ms.out" ||
  { cat "$WORK/bad-ms.out" >&2; fail "2: --auto-repair-ms 0 was not refused by name"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad-sc2" \
    --auto-repair-ms 100 --auto-repair-max-moves 1025 > "$WORK/bad-moves.out" 2>&1; then
  cat "$WORK/bad-moves.out" >&2
  fail "2: --auto-repair-max-moves 1025 was accepted"
fi
grep -q "auto-repair-max-moves must be at most 1024" "$WORK/bad-moves.out" ||
  { cat "$WORK/bad-moves.out" >&2; fail "2: --auto-repair-max-moves 1025 was not refused by name"; }
pass "2. after automatic repair a manual dry run finds nothing; zero interval and over-limit batch flags are refused by name"

echo "E2E-P149-AUTO-REPAIR: $PASS passed"
