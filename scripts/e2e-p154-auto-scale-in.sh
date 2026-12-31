#!/bin/bash
# E2E-P154-AUTO-SCALE-IN: SC --auto-retire-target-spus N retires surplus data
# nodes down to N active spus through the existing safe retire preflight. It
# is scale-in only; it never creates a node and leaves leaders/data intact.
#
#   1. SC with --auto-retire-target-spus 2 + spu-a/spu-b, rf=2 topic scl with
#      two partitions (two records each, all on a/b). Start spu-c: with no
#      manual retire command the SC retires the idle c, leaving a/b serving
#      with offsets 2 2, records readable, and writes continuing to 3 3.
#   2. start spu-d: it is retired the same way; a/b still serve. The SC log
#      shows two auto-scale-in retirements.
#   3. --auto-retire-target-spus 0 is refused at startup by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p154.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P154_SC_PORT:-19855}"
A_PORT="${MOONFLUX_P154_A_PORT:-19856}"
B_PORT="${MOONFLUX_P154_B_PORT:-19857}"
C_PORT="${MOONFLUX_P154_C_PORT:-19858}"
D_PORT="${MOONFLUX_P154_D_PORT:-19859}"

fail() { echo "E2E-P154-AUTO-SCALE-IN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P154-AUTO-SCALE-IN PASS: $*"; PASS=$((PASS + 1)); }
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
leader_of() { "$EXE" cluster leader --topic scl --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic scl --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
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
wait_retired() { # address
  for _ in $(seq 1 160); do
    RET="$("$EXE" cluster retire --node "$1" --status --remote "$SC" 2>/dev/null || true)"
    printf '%s\n' "$RET" | grep -q "retired=true" && return 0
    sleep 0.25
  done
  return 1
}
read_records() {
  "$EXE" consume --topic scl --partition "$1" --from 0 --remote "$(leader_of "$1")" \
    2>"$WORK/read-$1.err" | cut -f4 > "$WORK/read-$1.out"
  local n
  n="$(grep -c "^scl-$1-" "$WORK/read-$1.out" || true)"
  [ "$n" = "$2" ] || { cat "$WORK/read-$1.err" "$WORK/read-$1.out" >&2; return 1; }
  return 0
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
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" \
  --auto-retire-target-spus 2 > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name scl --partitions 2 --replication-factor 2 \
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
  [ "$(printf '%s\n' "$VIEW" | grep -c '^    \[[01]\] ')" -eq 2 ] &&
    [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: scl did not get two placed partitions"; }
: > "$WORK/leaders.txt"
for p in 0 1; do
  L="$(leader_of "$p")"
  [ -n "$L" ] || { cat "$WORK/sc.log"; fail "setup: scl[$p] has no leader"; }
  printf '%s %s\n' "$p" "$L" >> "$WORK/leaders.txt"
  printf 'scl-%s-a\nscl-%s-b\n' "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic scl --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$L" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to scl[$p] failed"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "setup: scl[$p] did not reach 2 2 (got $OUT)"; }
done

# ---- 1. adding a third spu is automatically retired -------------------------
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/c.log" "listening on" 150 ||
  { cat "$WORK/c.log"; fail "1: spu-c did not start"; }
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "1: spu-c did not register"; }
wait_retired "$C" ||
  { "$EXE" cluster retire --node "$C" --status --remote "$SC" >&2 || true; tail -20 "$WORK/sc.log" >&2; fail "1: the surplus idle spu-c was not retired automatically"; }
grep -q "auto-scale-in: retiring $C" "$WORK/sc.log" ||
  { tail -20 "$WORK/sc.log" >&2; fail "1: the SC log does not record the automatic retirement of c"; }
VIEW="$(views)"
replicas_intact "$VIEW" || { printf '%s\n' "$VIEW" >&2; fail "1: replica sets changed when c was retired"; }
while read -r p L; do
  [ "$(leader_of "$p")" = "$L" ] || { fail "1: scl[$p] changed leader when c was retired"; }
  OUT="$(wait_offsets "$p" "2 2")"
  [ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "1: scl[$p] offsets changed to $OUT after scale-in"; }
  read_records "$p" 2 || fail "1: scl[$p] records are not readable after scale-in"
  printf 'scl-%s-c\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic scl --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "1: produce to scl[$p] after scale-in failed"; }
  OUT="$(wait_offsets "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "1: scl[$p] did not reach 3 3 after scale-in (got $OUT)"; }
done < "$WORK/leaders.txt"
pass "1. with --auto-retire-target-spus 2 the SC retired the surplus idle spu-c; a/b kept serving with leaders, offsets 2 2 and records intact, writes reached 3 3"

# ---- 2. the next surplus node is retired too --------------------------------
"$EXE" spu --id spu-d --listen "$D" --data-dir "$WORK/d" --sc "$SC" \
  > "$WORK/d.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/d.log" "listening on" 150 ||
  { cat "$WORK/d.log"; fail "2: spu-d did not start"; }
wait_nodes spu-a spu-b spu-d || { cat "$WORK/sc.log"; fail "2: spu-d did not register"; }
wait_retired "$D" ||
  { "$EXE" cluster retire --node "$D" --status --remote "$SC" >&2 || true; tail -20 "$WORK/sc.log" >&2; fail "2: the next surplus spu-d was not retired automatically"; }
grep -q "auto-scale-in: retiring $D" "$WORK/sc.log" ||
  { tail -20 "$WORK/sc.log" >&2; fail "2: the SC log does not record the automatic retirement of d"; }
[ "$(grep -c 'auto-scale-in: retiring' "$WORK/sc.log" || true)" -ge 2 ] ||
  { tail -20 "$WORK/sc.log" >&2; fail "2: expected two automatic retirement log lines"; }
OUT="$(wait_offsets 0 "3 3")"
[ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "2: scl[0] offsets changed to $OUT after retiring d"; }
read_records 0 3 || fail "2: scl[0] records are not readable while a/b continue serving"
pass "2. a second surplus spu-d is retired by the same automatic policy; a/b still serve with offsets 3 3 and readable records"

# ---- 3. flag validation ----------------------------------------------------
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad" \
    --auto-retire-target-spus 0 > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "3: --auto-retire-target-spus 0 was accepted"
fi
grep -q "auto-retire-target-spus must be positive" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: --auto-retire-target-spus 0 was not refused by name"; }
pass "3. --auto-retire-target-spus 0 is refused at startup by name"

echo "E2E-P154-AUTO-SCALE-IN: $PASS passed"
