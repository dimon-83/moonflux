#!/bin/bash
# Probe (NOT a gate): reproduces the equal-LEO divergence gap recorded in
# docs/compatibility-matrix.md errata E1 and docs/production-readiness.md §3.
#
# What it shows: two replicas can hold the same number of records (equal
# LEO) with different bytes. Today's divergence rule only fires when the
# local tail is *longer* than the leader's (`resolve_rejoin` -> TruncateTo),
# so the equal-LEO case is neither detected nor repaired, and
# HW = min(LEO) announces the forked prefix as committed.
#
# Contract (after the errata E1 fix):
#   exit 0  the fix holds: the divergence is detected, rolled back and the
#           replica converges to the leader's bytes
#   exit 1  the fix regressed (silent divergence accepted, or no convergence)
#
# It is still a probe rather than a gate: the gate form lives in
# scripts/e2e-p3-replication.sh, which asserts the same three facts inside
# the replication gate. This script stays the standalone reproducer (kept
# because the errata entry links to it).
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
[ -x "$EXE" ] || { echo "cli executable not found; run: moon build --target native" >&2; exit 2; }

WORK="$(mktemp -d /tmp/moonflux-eqleo.XXXXXX)"
SC_PORT="${MOONFLUX_EQLEO_SC_PORT:-19471}"
A_PORT="${MOONFLUX_EQLEO_A_PORT:-19472}"
B_PORT="${MOONFLUX_EQLEO_B_PORT:-19473}"
TOPIC="${MOONFLUX_EQLEO_TOPIC:-eqleo}"

SC_PID=""; A_PID=""; B_PID=""
cleanup() {
  for pid in "$A_PID" "$B_PID" "$SC_PID"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null
    [ -n "$pid" ] && wait "$pid" 2>/dev/null
  done
  rm -rf "$WORK"
}
trap 'cleanup' EXIT

fail() { echo "PROBE-EQLEO FAIL: $*" >&2; exit 2; }

wait_listen() { # $1 = port — bounded, never blocks forever
  for _ in $(seq 1 60); do
    lsof -i ":$1" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1
  done
  return 1
}

start_spu() { # $1 = id, $2 = port, $3 = data dir
  "$EXE" spu --id "$1" --listen "127.0.0.1:$2" --data-dir "$3" \
    --sc "127.0.0.1:$SC_PORT" > "$3.log" 2>&1 &
  echo $!
}

parts() { # $1 = data dir -> the partition's segment bytes
  cat "$1"/topics/"$TOPIC"/partition-0/*.log 2>/dev/null
}

# ---- cluster up ---------------------------------------------------------
mkdir -p "$WORK/sc"
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "sc did not start"; }

"$EXE" topic create --name "$TOPIC" --partitions 1 --replication-factor 2 \
  --remote "127.0.0.1:$SC_PORT" > /dev/null || fail "topic create failed"

A_PID="$(start_spu spu-a "$A_PORT" "$WORK/spu-a")"
B_PID="$(start_spu spu-b "$B_PORT" "$WORK/spu-b")"
wait_listen "$A_PORT" || fail "spu-a did not start"
wait_listen "$B_PORT" || fail "spu-b did not start"

# each node hosts the topic because its own applied spec says so
for node in spu-a spu-b; do
  cat > "$WORK/spec.json" <<EOF
{ "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": { "name": "replicated" },
  "spec": { "source": { "type": "file", "path": "$WORK/in.txt" },
            "transforms": [], "topic": { "name": "$TOPIC" },
            "sink": { "type": "stdout" } } }
EOF
  "$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/$node" > /dev/null \
    || fail "pipeline apply failed for $node"
done
kill "$A_PID" "$B_PID" 2>/dev/null; wait "$A_PID" 2>/dev/null; wait "$B_PID" 2>/dev/null
A_PID="$(start_spu spu-a "$A_PORT" "$WORK/spu-a")"
B_PID="$(start_spu spu-b "$B_PORT" "$WORK/spu-b")"
wait_listen "$A_PORT" || fail "spu-a did not restart"
wait_listen "$B_PORT" || fail "spu-b did not restart"

LEADER=""
for _ in $(seq 1 60); do
  LEADER="$("$EXE" cluster leader --topic "$TOPIC" --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "no leader was assigned"; }

if [ "$LEADER" = "127.0.0.1:$A_PORT" ]; then
  LEADER_DIR="$WORK/spu-a"; FOLLOWER_DIR="$WORK/spu-b"; FOLLOWER_ID=spu-b; FOLLOWER_PORT="$B_PORT"
else
  LEADER_DIR="$WORK/spu-b"; FOLLOWER_DIR="$WORK/spu-a"; FOLLOWER_ID=spu-a; FOLLOWER_PORT="$A_PORT"
fi
echo "PROBE-EQLEO: leader on ${LEADER##*:}, follower is $FOLLOWER_ID"

# ---- 1. leader writes 5 records; the follower replicates them ------------
printf 'L0\nL1\nL2\nL3\nL4\n' > "$WORK/leader.txt"
"$EXE" produce --topic "$TOPIC" --file "$WORK/leader.txt" --remote "$LEADER" > /dev/null \
  || fail "produce failed"

INFO=""
for _ in $(seq 1 80); do
  INFO="$("$EXE" cluster offsets --topic "$TOPIC" --remote "$LEADER" 2>/dev/null || true)"
  case "$INFO" in *"5 5"*) break ;; esac
  sleep 0.25
done
echo "PROBE-EQLEO: after replication, offsets -> $INFO"

cmp -s <(parts "$LEADER_DIR") <(parts "$FOLLOWER_DIR") \
  || fail "the follower did not replicate the leader's bytes before the experiment"
echo "OK  1: the follower replicated the leader's bytes (both at LEO=5)"

# ---- 2. stop the follower, swap in 5 DIFFERENT records (same count) ------
if [ "$FOLLOWER_ID" = "spu-a" ]; then kill "$A_PID" 2>/dev/null; wait "$A_PID" 2>/dev/null
else kill "$B_PID" 2>/dev/null; wait "$B_PID" 2>/dev/null; fi

printf 'X0\nX1\nX2\nX3\nX4\n' > "$WORK/other.txt"
"$EXE" produce --topic "$TOPIC" --file "$WORK/other.txt" --data-dir "$WORK/scratch" > /dev/null \
  || fail "staging produce failed"

# the node is stopped, so this is the one moment the data dir may be touched
for f in "$FOLLOWER_DIR"/topics/"$TOPIC"/partition-0/*.log; do
  cp "$WORK/scratch/topics/$TOPIC/partition-0/$(basename "$f")" "$f"
done
rm -f "$FOLLOWER_DIR"/topics/"$TOPIC"/partition-0/*.idx
echo "OK  2: staged the follower with a different 5 records (LEO stays 5)"

# ---- 3. restart the follower and let it pull ----------------------------
if [ "$FOLLOWER_ID" = "spu-a" ]; then A_PID="$(start_spu spu-a "$A_PORT" "$WORK/spu-a")"
else B_PID="$(start_spu spu-b "$B_PORT" "$WORK/spu-b")"; fi
wait_listen "$FOLLOWER_PORT" || fail "the follower did not come back"

# the probe rides every VERIFY_EVERY-th round: wait (bounded) for the report
DETECTED=no
for _ in $(seq 1 80); do
  if grep -q "committed divergence:" "$FOLLOWER_DIR.log"; then
    DETECTED=yes
    break
  fi
  sleep 0.25
done
FAILCLOSED=no
if ! "$EXE" consume --topic "$TOPIC" --remote "$LEADER" --committed > /dev/null 2> "$WORK/div.err"; then
  if grep -q "committed divergence" "$WORK/div.err"; then FAILCLOSED=yes; fi
fi
if [ "$DETECTED" = "yes" ] && [ "$FAILCLOSED" = "yes" ]; then
  # operator recovery: stop the diverged replica, drop its log, restart it;
  # it re-pulls from the leader and a verified ACK clears the divergence
  if [ "$FOLLOWER_ID" = "spu-a" ]; then kill "$A_PID" 2>/dev/null; wait "$A_PID" 2>/dev/null
  else kill "$B_PID" 2>/dev/null; wait "$B_PID" 2>/dev/null; fi
  rm -rf "$FOLLOWER_DIR/topics/$TOPIC"
  if [ "$FOLLOWER_ID" = "spu-a" ]; then A_PID="$(start_spu spu-a "$A_PORT" "$WORK/spu-a")"
  else B_PID="$(start_spu spu-b "$B_PORT" "$WORK/spu-b")"; fi
  wait_listen "$FOLLOWER_PORT" || fail "the rebuilt follower did not start"
fi
CONVERGED=no
for _ in $(seq 1 100); do
  if cmp -s <(parts "$LEADER_DIR") <(parts "$FOLLOWER_DIR"); then
    CONVERGED=yes
    break
  fi
  sleep 0.25
done

INFO="$("$EXE" cluster offsets --topic "$TOPIC" --remote "$LEADER" 2>/dev/null || true)"
LEADER_READ="$("$EXE" consume --topic "$TOPIC" --data-dir "$LEADER_DIR" --from 3 2>/dev/null | tail -2 | tr '\n' ' ')"
FOLLOWER_READ="$("$EXE" consume --topic "$TOPIC" --data-dir "$FOLLOWER_DIR" --from 3 2>/dev/null | tail -2 | tr '\n' ' ')"

echo
echo "PROBE-EQLEO: offsets after restart -> $INFO"
echo "PROBE-EQLEO: divergence detected   -> $DETECTED"
echo "PROBE-EQLEO: committed read fails closed -> $FAILCLOSED"
echo "PROBE-EQLEO: replica converged     -> $CONVERGED"
echo "PROBE-EQLEO: leader   --from 3     -> $LEADER_READ"
echo "PROBE-EQLEO: follower --from 3     -> $FOLLOWER_READ"

if [ "$DETECTED" = "yes" ] && [ "$FAILCLOSED" = "yes" ] && [ "$CONVERGED" = "yes" ]; then
  echo
  echo "PROBE-EQLEO: FIX HOLDS — equal-LEO divergence inside the committed prefix fails closed, then a rebuilt replica converges."
  exit 0
fi

echo
echo "PROBE-EQLEO: FIX REGRESSED (detected=$DETECTED, failclosed=$FAILCLOSED, converged=$CONVERGED)."
echo "PROBE-EQLEO: reopen compatibility-matrix errata E1."
exit 1
