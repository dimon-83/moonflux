#!/bin/bash
# E2E-P152-HA-QUORUM-WITNESS: opt-in SC-HA majority lock over witness
# directories (--ha --ha-witness DIR1,DIR2,...). The active must hold locks on
# len/2+1 witnesses; a standby cannot take the lease without them.
#
#   1. one shared metadata dir + three witness dirs: the first SC becomes
#      active and announces the majority; the second SC sharing the data dir
#      is standby, names the active in refusals, and never writes.
#   2. kill the active: the standby acquires a witness majority (locks released
#      by process death), takes over after the lease expires and serves a
#      write; meanwhile a paused active keeps its locks, so a third SC stays
#      standby and cannot write even after the lease time. Kill the paused
#      active: the third SC then takes over.
#   3. --ha-witness requires --ha, rejects empty and duplicate directories.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p152.XXXXXX)"
PASS=0
PIDS=""
P1="${MOONFLUX_P152_PORT1:-19731}"
P2="${MOONFLUX_P152_PORT2:-19732}"
P3="${MOONFLUX_P152_PORT3:-19733}"

fail() { echo "E2E-P152-HA-QUORUM-WITNESS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P152-HA-QUORUM-WITNESS PASS: $*"; PASS=$((PASS + 1)); }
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
start_sc() { # data-dir port witness-list log
  "$EXE" sc --ha --listen "127.0.0.1:$2" --data-dir "$1" \
    --ha-witness "$3" > "$4" 2>&1 &
  echo $!
}

for port in "$P1" "$P2" "$P3"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SHARED="$WORK/shared"
W1="$WORK/w1"; W2="$WORK/w2"; W3="$WORK/w3"
mkdir -p "$SHARED" "$W1" "$W2" "$W3"
WITNESS="$W1,$W2,$W3"
SC1_PID="$(start_sc "$SHARED" "$P1" "$WITNESS" "$WORK/sc1.log")"; PIDS="$PIDS $SC1_PID"
wait_for "$WORK/sc1.log" "majority 2" 100 ||
  { cat "$WORK/sc1.log"; fail "setup: sc1 did not announce the witness majority"; }
wait_for "$WORK/sc1.log" "is ACTIVE" 100 ||
  { cat "$WORK/sc1.log"; fail "setup: sc1 did not become active with all three witnesses"; }
SC2_PID="$(start_sc "$SHARED" "$P2" "$WITNESS" "$WORK/sc2.log")"; PIDS="$PIDS $SC2_PID"
wait_for "$WORK/sc2.log" "is STANDBY" 100 ||
  { cat "$WORK/sc2.log"; fail "setup: sc2 did not become standby"; }
sleep 0.5
grep -q "is ACTIVE" "$WORK/sc2.log" && fail "setup: sc2 became active while sc1 held the quorum locks"
"$EXE" topic create --name q1 --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$P1" > "$WORK/create1.out" 2>&1 ||
  { cat "$WORK/create1.out"; fail "setup: active sc1 could not create a topic"; }
if "$EXE" topic create --name qstandby --partitions 1 --replication-factor 1 \
    --remote "127.0.0.1:$P2" > "$WORK/standby.out" 2>&1; then
  cat "$WORK/standby.out" >&2
  fail "1: standby sc2 accepted a write"
fi
grep -q "standby" "$WORK/standby.out" && grep -q "127.0.0.1:$P1" "$WORK/standby.out" ||
  { cat "$WORK/standby.out" >&2; fail "1: the standby refusal did not name the active and STANDBY"; }
pass "1. with three witness dirs sc1 is active (majority 2) and sc2 on the shared data dir is standby, naming the active in its refusal"

# ---- 2. kill the active: the standby takes over with the released locks ----
kill -9 "$SC1_PID"
wait_for "$WORK/sc2.log" "is ACTIVE" 160 ||
  { cat "$WORK/sc2.log"; fail "2: sc2 did not take over after sc1 died"; }
"$EXE" topic create --name q2 --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$P2" > "$WORK/create2.out" 2>&1 ||
  { cat "$WORK/create2.out"; fail "2: the new active sc2 could not create a topic"; }
# start a third SC while sc2 is active; it must be standby
SC3_PID="$(start_sc "$SHARED" "$P3" "$WITNESS" "$WORK/sc3.log")"; PIDS="$PIDS $SC3_PID"
wait_for "$WORK/sc3.log" "is STANDBY" 100 ||
  { cat "$WORK/sc3.log"; fail "2: sc3 did not become standby"; }
# pause sc2: it keeps its witness locks, so sc3 must NOT take over even though
# the lease expires (this is the quorum-mode safety/availability tradeoff).
kill -STOP "$SC2_PID"
sleep 2.2
if grep -q "is ACTIVE" "$WORK/sc3.log"; then
  cat "$WORK/sc3.log" >&2
  fail "2: sc3 became active while the paused sc2 still held the witness majority"
fi
if "$EXE" topic create --name qpaused --partitions 1 --replication-factor 1 \
    --remote "127.0.0.1:$P3" > "$WORK/sc3-refuse.out" 2>&1; then
  cat "$WORK/sc3-refuse.out" >&2
  fail "2: sc3 served a write while it lacked the witness majority"
fi
grep -q "standby" "$WORK/sc3-refuse.out" ||
  { cat "$WORK/sc3-refuse.out" >&2; fail "2: sc3 was not refused as STANDBY"; }
# killing the paused holder releases its locks; sc3 can then take over
kill -9 "$SC2_PID"
wait_for "$WORK/sc3.log" "is ACTIVE" 160 ||
  { cat "$WORK/sc3.log"; fail "2: sc3 did not take over after the paused holder was killed"; }
"$EXE" topic create --name q3 --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$P3" > "$WORK/create3.out" 2>&1 ||
  { cat "$WORK/create3.out"; fail "2: the final active sc3 could not create a topic"; }
pass "2. killing sc1 lets sc2 take over and write; a paused sc2 keeps its witness locks so sc3 stays standby and cannot write even after lease expiry, then takes over once sc2 is killed"

# ---- 3. flag validation ----------------------------------------------------
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad1" \
    --ha-witness "$W1" > "$WORK/bad-noha.out" 2>&1; then
  cat "$WORK/bad-noha.out" >&2
  fail "3: --ha-witness without --ha was accepted"
fi
grep -q "ha-witness requires --ha" "$WORK/bad-noha.out" ||
  { cat "$WORK/bad-noha.out" >&2; fail "3: --ha-witness without --ha was not refused by name"; }
if "$EXE" sc --ha --listen "127.0.0.1:0" --data-dir "$WORK/bad2" \
    --ha-witness "$W1,$W1,$W2" > "$WORK/bad-dup.out" 2>&1; then
  cat "$WORK/bad-dup.out" >&2
  fail "3: duplicate witness directories were accepted"
fi
grep -q "ha-witness directories must be distinct" "$WORK/bad-dup.out" ||
  { cat "$WORK/bad-dup.out" >&2; fail "3: duplicate witness directories were not refused by name"; }
if "$EXE" sc --ha --listen "127.0.0.1:0" --data-dir "$WORK/bad3" \
    --ha-witness "$W1,,$W2" > "$WORK/bad-empty.out" 2>&1; then
  cat "$WORK/bad-empty.out" >&2
  fail "3: an empty witness directory entry was accepted"
fi
grep -q "ha-witness entries must not be empty" "$WORK/bad-empty.out" ||
  { cat "$WORK/bad-empty.out" >&2; fail "3: an empty witness entry was not refused by name"; }
pass "3. --ha-witness requires --ha and rejects duplicate or empty directory entries by name"

echo "E2E-P152-HA-QUORUM-WITNESS: $PASS passed"
