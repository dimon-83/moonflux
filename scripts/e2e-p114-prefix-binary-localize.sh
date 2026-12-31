#!/bin/bash
# E2E-P114-PREFIX-BINARY-LOCALIZE: F4 — locate a divergent prefix by prefix
# digests in O(log n) probes instead of walking frames one at a time.
#
#   1. RF=2: the leader has 5 frames (one record per produce) replicated to the
#      follower, then 2 more frames; the follower is stopped at 5.
#   2. The follower is staged with the leader's first 5 frames plus 2 DIFFERENT
#      frames (same LEO 7). After restart its frames match the leader's through
#      boundary 5 and differ only in the last frame.
#   3. The follower's prefix digest at LEO 7 differs from the leader's. A
#      binary search over its 6-frame grid (boundaries 0,1,...,6) probes
#      boundaries 3, 4 and 5 — the last common frame boundary is 5, in 3
#      probes, not a walk over every frame.
#   4. The follower rolls back to frame base 5 (dropping the 2 divergent
#      records), re-replicates from the leader, and the replicas converge
#      byte-identically with HW/LEO 7 7.
#
# The old record-level probe stays as the fallback when a peer cannot answer
# the digest question (older leader, compaction holes, different first offset);
# this gate asserts the new path actually ran.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p114.XXXXXX)"
SC_PORT="${MOONFLUX_P114_SC_PORT:-19951}"
A_PORT="${MOONFLUX_P114_A_PORT:-19952}"
B_PORT="${MOONFLUX_P114_B_PORT:-19953}"
TOPIC="binloc"
SC="127.0.0.1:$SC_PORT"
PASS=0
SC_PID=""; A_PID=""; B_PID=""

fail() { echo "E2E-P114-PREFIX-BINARY-LOCALIZE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P114-PREFIX-BINARY-LOCALIZE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $A_PID $B_PID $SC_PID; do kill -9 "$pid" 2>/dev/null; done
  wait 2>/dev/null
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_listen() { # port [tenths]
  local i=0
  while [ "$i" -lt "${2:-100}" ]; do
    lsof -i ":$1" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_offsets() { # expected "hw leo"
  local want="$1" out=""
  for _ in $(seq 1 100); do
    out="$("$EXE" cluster offsets --topic "$TOPIC" --remote "$LEADER" 2>/dev/null || true)"
    [ "$out" = "$want" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
parts() { cat "$1"/topics/"$TOPIC"/partition-0/*.log 2>/dev/null; }

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & SC_PID=$!
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "sc did not start"; }
"$EXE" topic create --name "$TOPIC" --partitions 1 --replication-factor 2 \
  --remote "$SC" > /dev/null 2>&1 || fail "topic create failed"
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!
wait_listen "$A_PORT" || { cat "$WORK/a.log"; fail "spu-a did not start"; }
wait_listen "$B_PORT" || { cat "$WORK/b.log"; fail "spu-b did not start"; }

# Both nodes host the topic through their own applied spec (cluster placement
# follows the declaration; an un-applied node never becomes a replica).
printf 'in\n' > "$WORK/in.txt"
cat > "$WORK/spec.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"binloc"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"transforms":[],
  "topic":{"name":"$TOPIC"},"sink":{"type":"stdout"}}}
EOF
for node in a b; do
  "$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/$node" > /dev/null 2>&1 ||
    fail "pipeline apply failed for node $node"
done
kill -9 "$A_PID" "$B_PID" 2>/dev/null; wait "$A_PID" 2>/dev/null || true; wait "$B_PID" 2>/dev/null || true
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!
wait_listen "$A_PORT" || { cat "$WORK/a.log"; fail "spu-a did not restart"; }
wait_listen "$B_PORT" || { cat "$WORK/b.log"; fail "spu-b did not restart"; }

# Wait for both nodes to register before asking for the leader: a placement
# that has only seen one node would seed a one-replica ledger and the second
# node would never become a replica.
for _ in $(seq 1 80); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in
    *spu-a*spu-b*|*spu-b*spu-a*) break ;;
  esac
  sleep 0.25
done
sleep 1

LEADER=""
for _ in $(seq 1 80); do
  LEADER="$("$EXE" cluster leader --topic "$TOPIC" --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "no leader was assigned"; }
if [ "$LEADER" = "127.0.0.1:$A_PORT" ]; then
  L_DIR="$WORK/a"; F_DIR="$WORK/b"; F_ID=spu-b; F_PORT="$B_PORT"; F_PID="$B_PID"; F_LOG="$WORK/b.log"
else
  L_DIR="$WORK/b"; F_DIR="$WORK/a"; F_ID=spu-a; F_PORT="$A_PORT"; F_PID="$A_PID"; F_LOG="$WORK/a.log"
fi

# ---- 1. five single-record frames, replicated ----------------------------
for i in 1 2 3 4 5; do
  printf 'L%d\n' "$i" > "$WORK/l$i.txt"
  "$EXE" produce --topic "$TOPIC" --file "$WORK/l$i.txt" --remote "$LEADER" \
    > /dev/null 2>&1 || fail "1: produce of leader record $i failed"
done
OUT="$(wait_offsets "5 5")"
[ "$OUT" = "5 5" ] || fail "1: replicas did not reach 5 5 (got $OUT)"
pass "1. five single-record frames replicated (HW/LEO 5 5)"

# ---- 2. the follower is stopped at 5 and the leader advances to 7 --------
kill -9 "$F_PID" 2>/dev/null; wait "$F_PID" 2>/dev/null || true
printf 'L6\nL7\n' > "$WORK/l67.txt"
"$EXE" produce --topic "$TOPIC" --file "$WORK/l67.txt" --remote "$LEADER" \
  > /dev/null 2>&1 || fail "2: leader produce after the follower stopped failed"
OUT="$(wait_offsets "5 7")"
[ "$OUT" = "5 7" ] || fail "2: the leader did not reach HW/LEO 5 7 (got $OUT)"

# Stage the follower: its first five frames are the leader's; append two
# DIFFERENT frames at the same offsets 5 and 6 (same LEO 7).
cp -R "$F_DIR" "$WORK/scratch"
printf 'X6\nX7\n' > "$WORK/x67.txt"
"$EXE" produce --topic "$TOPIC" --file "$WORK/x67.txt" --data-dir "$WORK/scratch" \
  > /dev/null 2>&1 || fail "2: staging the divergent frames failed"
for f in "$WORK/scratch"/topics/"$TOPIC"/partition-0/*.log; do
  cp "$f" "$F_DIR"/topics/"$TOPIC"/partition-0/"$(basename "$f")"
done
rm -f "$F_DIR"/topics/"$TOPIC"/partition-0/*.idx
pass "2. follower staged with two divergent frames [5,7) at the same LEO"

# ---- 3. restart: digest mismatch, binary localization to boundary 5 ------
if [ "$F_ID" = "spu-a" ]; then
  "$EXE" spu --id spu-a --listen "127.0.0.1:$F_PORT" --data-dir "$WORK/a" --sc "$SC" \
    > "$WORK/a.log" 2>&1 & A_PID=$!
else
  "$EXE" spu --id spu-b --listen "127.0.0.1:$F_PORT" --data-dir "$WORK/b" --sc "$SC" \
    > "$WORK/b.log" 2>&1 & B_PID=$!
fi
wait_listen "$F_PORT" || fail "3: the follower did not restart"
LOCATED=no
for _ in $(seq 1 160); do
  if grep -q "first mismatch at frame base 5; prefix digest localization, 3 probe(s)" "$F_LOG" 2>/dev/null; then
    LOCATED=yes; break
  fi
  sleep 0.1
done
[ "$LOCATED" = "yes" ] || { tail -20 "$F_LOG" >&2; fail "3: the follower did not localize the divergence to frame base 5 in 3 digest probes"; }
grep -q "prefix digest localization" "$F_LOG" || fail "3: the log does not say the digest localization ran"
pass "3. prefix digest detected the divergence and localized the last common boundary 5 in 3 probes"

# ---- 4. rollback, re-replication, byte-identical convergence -------------
CONVERGED=no
for _ in $(seq 1 120); do
  if cmp -s <(parts "$L_DIR") <(parts "$F_DIR"); then CONVERGED=yes; break; fi
  sleep 0.25
done
[ "$CONVERGED" = "yes" ] || { tail -10 "$F_LOG" >&2; fail "4: the replicas did not converge after the rollback"; }
OUT="$(wait_offsets "7 7")"
[ "$OUT" = "7 7" ] || fail "4: HW/LEO did not return to 7 7 after the rebuild (got $OUT)"
pass "4. rolled back to 5, re-replicated, byte-identical with HW/LEO 7 7"

echo "E2E-P114-PREFIX-BINARY-LOCALIZE: $PASS passed"
