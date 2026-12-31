#!/bin/bash
# E2E-P162-HA-METADATA-MIRROR: with --ha-witness, metadata saves are majority
# committed to the witness directories before the shared metadata file is
# advanced, and a takeover recovers the highest copy a majority still holds.
#
#   1. three witnesses: a declaration made through SC1 exists identically in
#      all three witness snapshots.
#   2. kill SC1, DELETE the shared metadata.json, then start SC2: it becomes
#      active and still lists the declaration, proving recovery at quorum.
#   3. with one witness gone SC2 can still save (2 of 3); with only one left
#      a save is refused as "metadata not committed" and the declaration does
#      not become visible.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p162.XXXXXX)"
PASS=0
PIDS=""
P1="${MOONFLUX_P162_P1:-19970}"
P2="${MOONFLUX_P162_P2:-19974}"

fail() { echo "E2E-P162-HA-METADATA-MIRROR FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P162-HA-METADATA-MIRROR PASS: $*"; PASS=$((PASS + 1)); }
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
for port in "$P1" "$P2"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SHARED="$WORK/shared"
W1="$WORK/w1"; W2="$WORK/w2"; W3="$WORK/w3"
mkdir -p "$SHARED" "$W1" "$W2" "$W3"
WITNESS="$W1,$W2,$W3"

# ---- 1. one declaration, three identical witness snapshots ----------------
"$EXE" sc --ha --data-dir "$SHARED" --listen "127.0.0.1:$P1" \
  --ha-witness "$WITNESS" > "$WORK/sc1.log" 2>&1 & SC1_PID=$!; PIDS="$PIDS $SC1_PID"
wait_for "$WORK/sc1.log" "majority 2" 150 ||
  { cat "$WORK/sc1.log"; fail "1: SC1 did not announce the witness majority"; }
wait_for "$WORK/sc1.log" "is ACTIVE" 150 ||
  { cat "$WORK/sc1.log"; fail "1: SC1 never became active"; }
"$EXE" topic create --name mirror-a --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$P1" > "$WORK/create1.out" 2>&1 ||
  { cat "$WORK/create1.out"; fail "1: declaration through SC1 failed"; }
for w in "$W1" "$W2" "$W3"; do
  [ -f "$w/sc-metadata.json" ] ||
    { fail "1: witness $w has no sc-metadata.json after the declaration"; }
  grep -q "mirror-a" "$w/sc-metadata.json" ||
    { cat "$w/sc-metadata.json" >&2; fail "1: witness $w lacks mirror-a"; }
done
cmp -s "$W1/sc-metadata.json" "$W2/sc-metadata.json" ||
  fail "1: witness 1 and 2 metadata snapshots differ"
cmp -s "$W1/sc-metadata.json" "$W3/sc-metadata.json" ||
  fail "1: witness 1 and 3 metadata snapshots differ"
pass "1. the active SC wrote identical metadata snapshots to all three witnesses"

# ---- 2. remove the shared metadata file; the mirror majority recovers it ---
kill -9 "$SC1_PID" 2>/dev/null || fail "2: could not kill SC1"
wait "$SC1_PID" 2>/dev/null || true
rm -f "$SHARED/metadata.json"
"$EXE" sc --ha --data-dir "$SHARED" --listen "127.0.0.1:$P2" \
  --ha-witness "$WITNESS" > "$WORK/sc2.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc2.log" "is ACTIVE" 200 ||
  { cat "$WORK/sc2.log"; fail "2: SC2 did not take over after SC1's lease expired"; }
"$EXE" topic list --remote "127.0.0.1:$P2" > "$WORK/list2.out" 2>&1 ||
  { cat "$WORK/list2.out" "$WORK/sc2.log"; fail "2: topic list failed on the recovered active SC"; }
grep -q "mirror-a" "$WORK/list2.out" ||
  { cat "$WORK/list2.out" >&2; fail "2: mirror-a was not recovered from the witness majority"; }
pass "2. with the shared metadata file deleted, the standby took over and recovered the declaration from the witness majority"

# ---- 3. majority writes: one witness down succeeds, two down fails --------
rm -rf "$W3"
"$EXE" topic create --name mirror-two --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$P2" > "$WORK/create2.out" 2>&1 ||
  { cat "$WORK/create2.out"; fail "3: a declaration was refused with 2 of 3 witnesses available"; }
"$EXE" topic list --remote "127.0.0.1:$P2" > "$WORK/list3.out" 2>&1 ||
  { cat "$WORK/list3.out"; fail "3: topic list failed after the 2-of-3 save"; }
grep -q "mirror-two" "$WORK/list3.out" ||
  { cat "$WORK/list3.out" >&2; fail "3: mirror-two did not become visible"; }
rm -rf "$W2"
if "$EXE" topic create --name mirror-fail --partitions 1 --replication-factor 1 \
    --remote "127.0.0.1:$P2" > "$WORK/fail.out" 2>&1; then
  cat "$WORK/fail.out" >&2
  fail "3: a declaration was accepted with only 1 of 3 witnesses"
fi
grep -q "metadata not committed" "$WORK/fail.out" ||
  { cat "$WORK/fail.out" >&2; fail "3: the refusal did not name the missing metadata majority"; }
"$EXE" topic list --remote "127.0.0.1:$P2" > "$WORK/list4.out" 2>&1 ||
  { cat "$WORK/list4.out"; fail "3: topic list failed after the refused save"; }
if grep -q "mirror-fail" "$WORK/list4.out"; then
  cat "$WORK/list4.out" >&2
  fail "3: the refused declaration became visible from an uncommitted copy"
fi
pass "3. a 2-of-3 witness save succeeds, while a 1-of-3 save is refused by name and never becomes visible"

echo "E2E-P162-HA-METADATA-MIRROR: $PASS passed"
