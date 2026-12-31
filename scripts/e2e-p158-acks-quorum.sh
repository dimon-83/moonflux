#!/bin/bash
# E2E-P158-ACKS-QUORUM: produce --acks quorum waits for a strict majority of
# the declared replica set, not for every replica. With a 3-replica topic and
# one follower dead, a new batch is quorum-acked on the leader + one follower
# (2 of 3), while --acks all (the old --wait-committed) stalls because the
# offline replica keeps the high watermark below the batch.
#
#   1. RF=3, one follower killed after a warm-up record is fully replicated:
#      --acks quorum succeeds with "quorum-acked: 2 of 3 replicas (quorum 2)",
#      while --acks all with a short --wait-ms fails with "not committed".
#   2. a standalone serve has one replica: --acks quorum is immediately met.
#   3. unknown --acks values and --acks quorum + --wait-committed are refused.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p158.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P158_SC_PORT:-19846}"
A_PORT="${MOONFLUX_P158_A_PORT:-19847}"
B_PORT="${MOONFLUX_P158_B_PORT:-19848}"
C_PORT="${MOONFLUX_P158_C_PORT:-19849}"
SERVE_PORT="${MOONFLUX_P158_SERVE_PORT:-19850}"

fail() { echo "E2E-P158-ACKS-QUORUM FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P158-ACKS-QUORUM PASS: $*"; PASS=$((PASS + 1)); }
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
wait_nodes() {
  for _ in $(seq 1 140); do
    "$EXE" cluster nodes --remote "$SC" 2>/dev/null | grep -q "$1" && return 0
    sleep 0.25
  done
  return 1
}
leader_of() {
  "$EXE" cluster leader --topic "$1" --partition 0 --remote "$SC" 2>/dev/null || true
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT" "$SERVE_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done

# ---- 1. RF=3 with one dead follower: quorum succeeds, all stalls ----------
mkdir -p "$WORK/sc"
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
SC="127.0.0.1:$SC_PORT"
"$EXE" spu --id spu-qa-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
"$EXE" spu --id spu-qa-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" --sc "$SC" \
  > "$WORK/b.log" 2>&1 & B_PID=$!; PIDS="$PIDS $B_PID"
"$EXE" spu --id spu-qa-c --listen "127.0.0.1:$C_PORT" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & C_PID=$!; PIDS="$PIDS $C_PID"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "setup: spu-a did not start"; }
wait_for "$WORK/b.log" "listening on" 150 || { cat "$WORK/b.log"; fail "setup: spu-b did not start"; }
wait_for "$WORK/c.log" "listening on" 150 || { cat "$WORK/c.log"; fail "setup: spu-c did not start"; }
for node in spu-qa-a spu-qa-b spu-qa-c; do
  wait_nodes "$node" || { cat "$WORK/sc.log"; fail "setup: $node did not register"; }
done
"$EXE" topic create --name qa --partitions 1 --replication-factor 3 --remote "$SC" \
  > "$WORK/create.out" 2>&1 || { cat "$WORK/create.out"; fail "setup: qa create failed"; }
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$(leader_of qa)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "setup: qa has no leader"; }

# warm-up: one record must reach every replica before the failure, so the
# offline follower is behind the next batch and keeps HW below it
printf 'warm\n' > "$WORK/warm.txt"
WARM=""
for _ in $(seq 1 50); do
  if "$EXE" produce --topic qa --partition 0 --file "$WORK/warm.txt" --remote "$LEADER" \
      --acks all --wait-ms 4000 > "$WORK/warm.out" 2>&1; then
    WARM=1; break
  fi
  sleep 0.2
done
[ -n "$WARM" ] || { cat "$WORK/warm.out"; fail "setup: warm-up record was not replicated to all three"; }

# kill a follower, never the leader
if [ "$LEADER" = "127.0.0.1:$A_PORT" ]; then
  KILL_PID=$B_PID; KILL_ID=spu-qa-b
else
  KILL_PID=$A_PID; KILL_ID=spu-qa-a
fi
kill -9 "$KILL_PID" 2>/dev/null || fail "1: could not kill $KILL_ID"
wait "$KILL_PID" 2>/dev/null || true
sleep 0.5

printf 'quorum-one\nquorum-two\n' > "$WORK/quorum.txt"
"$EXE" produce --topic qa --partition 0 --file "$WORK/quorum.txt" --remote "$LEADER" \
  --acks quorum --wait-ms 4000 > "$WORK/quorum.out" 2> "$WORK/quorum.err" ||
  { cat "$WORK/quorum.out" "$WORK/quorum.err"; fail "1: --acks quorum failed with one follower down"; }
grep -q "quorum-acked: 2 of 3 replicas (quorum 2)" "$WORK/quorum.out" ||
  { cat "$WORK/quorum.out"; fail "1: expected 2 of 3 replicas (quorum 2)"; }

set +e
"$EXE" produce --topic qa --partition 0 --file "$WORK/warm.txt" --remote "$LEADER" \
  --acks all --wait-ms 1200 > "$WORK/all.out" 2> "$WORK/all.err"
ALL_RC=$?
set -e
[ "$ALL_RC" -ne 0 ] ||
  { cat "$WORK/all.out"; fail "1: --acks all unexpectedly succeeded with an offline replica"; }
grep -q "not committed after 1200 ms" "$WORK/all.err" ||
  { cat "$WORK/all.out" "$WORK/all.err"; fail "1: --acks all did not fail as a stalled watermark"; }
pass "1. RF=3 with one killed follower: --acks quorum succeeded on 2 of 3 replicas; --acks all timed out on the stalled watermark"

# ---- 2. standalone serve: one replica is its own quorum -------------------
mkdir -p "$WORK/serve"
"$EXE" serve --data-dir "$WORK/serve" --listen "127.0.0.1:$SERVE_PORT" > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "listening on" 150 ||
  { cat "$WORK/serve.log"; fail "2: serve did not start"; }
printf 'solo\n' > "$WORK/solo.txt"
"$EXE" produce --topic solo --partition 0 --file "$WORK/solo.txt" --remote "127.0.0.1:$SERVE_PORT" \
  --acks quorum --wait-ms 2000 > "$WORK/solo.out" 2> "$WORK/solo.err" ||
  { cat "$WORK/solo.out" "$WORK/solo.err"; fail "2: serve rejected --acks quorum"; }
grep -q "quorum-acked: 1 of 1 replicas (quorum 1)" "$WORK/solo.out" ||
  { cat "$WORK/solo.out"; fail "2: expected serve to report one replica as its own quorum"; }
pass "2. standalone serve reports its single replica as an immediately met quorum"

# ---- 3. bad modes and conflicting flags are refused by name ---------------
set +e
"$EXE" produce --topic qa --partition 0 --file "$WORK/warm.txt" --remote "$LEADER" \
  --acks bogus > "$WORK/bad.out" 2> "$WORK/bad.err"
BAD_RC=$?
"$EXE" produce --topic qa --partition 0 --file "$WORK/warm.txt" --remote "$LEADER" \
  --acks quorum --wait-committed > "$WORK/conflict.out" 2> "$WORK/conflict.err"
CONFLICT_RC=$?
set -e
[ "$BAD_RC" -ne 0 ] && grep -q -- "--acks expects leader, quorum or all, got bogus" "$WORK/bad.err" ||
  { cat "$WORK/bad.out" "$WORK/bad.err"; fail "3: --acks bogus was not refused by name"; }
[ "$CONFLICT_RC" -ne 0 ] && grep -q -- "--acks quorum conflicts with --wait-committed" "$WORK/conflict.err" ||
  { cat "$WORK/conflict.out" "$WORK/conflict.err"; fail "3: --acks quorum + --wait-committed was not refused by name"; }
pass "3. unknown ack modes and conflicting quorum/all flags are refused by name"

echo "E2E-P158-ACKS-QUORUM: $PASS passed"
