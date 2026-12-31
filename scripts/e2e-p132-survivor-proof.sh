#!/bin/bash
# E2E-P132-SURVIVOR-PROOF: compaction-aware record-level content proof (wave 2).
#
#   1. RF=2: twelve keyed single-record frames replicate to both nodes. Every
#      produce seals a tiny segment (MOONFLUX_ROLL_BYTES=60), so the keyed
#      compaction has records to drop.
#   2. The LEADER compacts first: its log now has offset holes, the follower's
#      does not. No divergence may be reported in this window — a one-sided
#      compaction is a legitimate difference (the frame chain is simply not
#      comparable), not evidence.
#   3. The follower compacts too. Its frame-byte chain cannot cross the holes,
#      so the old code fell back to the one-frame-per-8-rounds record walk.
#      Now the follower asks the leader for its record-level survivor proof in
#      one CMD_SYNC_SURVIVOR call and the two proofs match: the whole readable
#      prefix is proven, said once in the follower log.
#   4. HW/LEO stay at 12 12 and both segment sets are byte-identical.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p132.XXXXXX)"
SC_PORT="${MOONFLUX_P132_SC_PORT:-19961}"
A_PORT="${MOONFLUX_P132_A_PORT:-19962}"
B_PORT="${MOONFLUX_P132_B_PORT:-19963}"
TOPIC="survproof"
SC="127.0.0.1:$SC_PORT"
PASS=0
SC_PID=""
A_PID=""
B_PID=""
export MOONFLUX_ROLL_BYTES="${MOONFLUX_P132_ROLL_BYTES:-60}"
export MOONFLUX_INDEX_EVERY="${MOONFLUX_P132_INDEX_EVERY:-1}"
export MOONFLUX_RETAIN_BYTES=0

fail() { echo "E2E-P132-SURVIVOR-PROOF FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P132-SURVIVOR-PROOF PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in "$A_PID" "$B_PID" "$SC_PID"; do kill -9 "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_listen() { # port [tenths]
  local i=0
  while [ "$i" -lt "${2:-120}" ]; do
    lsof -i ":$1" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_offsets() { # expected "hw leo"
  local want="$1" out=""
  for _ in $(seq 1 160); do
    out="$("$EXE" cluster offsets --topic "$TOPIC" --remote "$LEADER" 2>/dev/null || true)"
    [ "$out" = "$want" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
parts() { cat "$1"/topics/"$TOPIC"/partition-0/*.log 2>/dev/null; }

for port in "$SC_PORT" "$A_PORT" "$B_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "sc did not start"; }
"$EXE" topic create --name "$TOPIC" --partitions 1 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 || { cat "$WORK/create.out"; fail "topic create failed"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!
wait_listen "$A_PORT" || { cat "$WORK/a.log"; fail "spu-a did not start"; }
wait_listen "$B_PORT" || { cat "$WORK/b.log"; fail "spu-b did not start"; }

printf 'in\n' > "$WORK/in.txt"
cat > "$WORK/spec.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"survproof"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"transforms":[],
  "topic":{"name":"$TOPIC"},"sink":{"type":"stdout"}}}
EOF
for node in a b; do
  "$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/$node" > "$WORK/apply-$node.out" 2>&1 ||
    { cat "$WORK/apply-$node.out"; fail "pipeline apply failed for node $node"; }
done
kill -9 "$A_PID" "$B_PID" 2>/dev/null || true
wait "$A_PID" 2>/dev/null || true
wait "$B_PID" 2>/dev/null || true
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!
wait_listen "$A_PORT" || { cat "$WORK/a.log"; fail "spu-a did not restart"; }
wait_listen "$B_PORT" || { cat "$WORK/b.log"; fail "spu-b did not restart"; }
for _ in $(seq 1 100); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in
    *spu-a*spu-b*|*spu-b*spu-a*) break ;;
  esac
  sleep 0.25
done
sleep 1

LEADER=""
for _ in $(seq 1 100); do
  LEADER="$("$EXE" cluster leader --topic "$TOPIC" --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "no leader was assigned"; }
if [ "$LEADER" = "127.0.0.1:$A_PORT" ]; then
  L_DIR="$WORK/a"; F_DIR="$WORK/b"; F_PORT="$B_PORT"; F_LOG="$WORK/b.log"
  F_ID=spu-b; F_PID="$B_PID"; FOLLOWER="127.0.0.1:$B_PORT"
else
  L_DIR="$WORK/b"; F_DIR="$WORK/a"; F_PORT="$A_PORT"; F_LOG="$WORK/a.log"
  F_ID=spu-a; F_PID="$A_PID"; FOLLOWER="127.0.0.1:$A_PORT"
fi

# ---- 1. twelve keyed single-record frames, replicated ----------------------
printf 'k1:v1\n' > "$WORK/rec.txt"
# Keys repeat after the first four records, then k1 runs to the end. The last
# occurrence of each key is at offsets 5, 6, 7 and 11, so keyed compaction
# leaves survivors {5,6,7,11}: a real hole at 8..10 (a contiguous suffix would
# keep the frame-byte chain alive and never exercise the survivor proof).
for i in $(seq 1 12); do
  case "$i" in
    1|5|9|10|11|12) key=k1 ;;
    2|6) key=k2 ;;
    3|7) key=k3 ;;
    *) key=k4 ;;
  esac
  printf '%s:v%s\n' "$key" "$i" > "$WORK/rec.txt"
  "$EXE" produce --topic "$TOPIC" --file "$WORK/rec.txt" --key-separator ':' \
    --remote "$LEADER" > "$WORK/produce.out" 2>&1 ||
    { cat "$WORK/produce.out"; fail "1: produce of record $i failed"; }
done
OUT="$(wait_offsets "12 12")"
[ "$OUT" = "12 12" ] || { tail -5 "$WORK/a.log" "$WORK/b.log" >&2; fail "1: replicas did not reach HW/LEO 12 12 (got $OUT)"; }
pass "1. twelve keyed records replicated (HW/LEO 12 12)"

# ---- 2. the leader compacts first: one-sided holes must not look divergent --
"$EXE" cluster compact --topic "$TOPIC" --partition 0 --remote "$LEADER" \
  > "$WORK/leader-compact.out" 2>&1 ||
  { cat "$WORK/leader-compact.out"; fail "2: leader compaction failed"; }
grep -q "records dropped" "$WORK/leader-compact.out" ||
  { cat "$WORK/leader-compact.out"; fail "2: compaction did not report dropped records"; }
grep -Eq "records dropped" "$WORK/leader-compact.out" &&
  ! grep -q " 0 records dropped" "$WORK/leader-compact.out" ||
  { cat "$WORK/leader-compact.out"; fail "2: the leader dropped no records, so there are no holes to test"; }
sleep 2
if grep -Eq "divergent prefix|committed divergence|survivor proof mismatch" "$F_LOG"; then
  tail -20 "$F_LOG" >&2
  fail "2: a one-sided compaction was reported as a divergence"
fi
OUT="$(wait_offsets "12 12")"
[ "$OUT" = "12 12" ] || fail "2: a one-sided compaction stalled the watermarks (got $OUT)"
pass "2. leader-only compaction left holes without a false divergence (HW/LEO 12 12)"

# ---- 3. the follower compacts: survivor proof accepted in one call ---------
"$EXE" cluster compact --topic "$TOPIC" --partition 0 --remote "$FOLLOWER" \
  > "$WORK/follower-compact.out" 2>&1 ||
  { cat "$WORK/follower-compact.out"; fail "3: follower compaction failed"; }
grep -q "records dropped" "$WORK/follower-compact.out" ||
  { cat "$WORK/follower-compact.out"; fail "3: follower compaction did not report dropped records"; }
PROVED=no
for _ in $(seq 1 200); do
  if grep -q "survivor proof accepted for $TOPIC\[0\] at leo 12" "$F_LOG" 2>/dev/null; then
    PROVED=yes; break
  fi
  sleep 0.1
done
[ "$PROVED" = "yes" ] || { tail -25 "$F_LOG" >&2; fail "3: no survivor proof was accepted across the compaction holes"; }
if grep -Eq "divergent prefix|committed divergence|survivor proof mismatch" "$F_LOG"; then
  tail -20 "$F_LOG" >&2
  fail "3: an equal compacted prefix was reported as a divergence"
fi
pass "3. after both replicas compacted, the record-level survivor proof was accepted"

# ---- 4. watermarks and bytes ------------------------------------------------
OUT="$(wait_offsets "12 12")"
[ "$OUT" = "12 12" ] || fail "4: HW/LEO moved after the proof (got $OUT)"
CONVERGED=no
for _ in $(seq 1 80); do
  if cmp -s <(parts "$L_DIR") <(parts "$F_DIR"); then CONVERGED=yes; break; fi
  sleep 0.25
done
[ "$CONVERGED" = "yes" ] || fail "4: replicas are not byte-identical after compaction"
pass "4. HW/LEO stayed 12 12 and both segment sets are byte-identical"

# ---- 5. replication still works after the proof ----------------------------
printf 'k5:picked\n' > "$WORK/rec.txt"
"$EXE" produce --topic "$TOPIC" --file "$WORK/rec.txt" --key-separator ':' \
  --remote "$LEADER" > "$WORK/produce5.out" 2>&1 ||
  { cat "$WORK/produce5.out"; fail "5: produce after the proof failed"; }
OUT="$(wait_offsets "13 13")"
[ "$OUT" = "13 13" ] || { tail -5 "$WORK/a.log" "$WORK/b.log" >&2; fail "5: replicas did not reach 13 13 after the proof"; }
pass "5. replication continues after the compaction-aware proof (HW/LEO 13 13)"

# ---- 6. comparable surviving sets with different content are a mismatch -----
kill -9 "$F_PID" 2>/dev/null || true
wait "$F_PID" 2>/dev/null || true
for i in 13 14 15 16; do
  key="k$(( (i - 13) % 4 + 1 ))"
  printf '%s:L%s\n' "$key" "$i" > "$WORK/rec.txt"
  "$EXE" produce --topic "$TOPIC" --file "$WORK/rec.txt" --key-separator ':' \
    --remote "$LEADER" > "$WORK/produce.out" 2>&1 ||
    { cat "$WORK/produce.out"; fail "6: produce of leader record $i failed"; }
done
sleep 1
# Stage the follower's copy: its compacted log plus four DIFFERENT records at
# the same offsets 13..16, made into a scratch copy of its data dir.
rm -rf "$WORK/scratch"
cp -R "$F_DIR" "$WORK/scratch"
for i in 13 14 15 16; do
  key="k$(( (i - 13) % 4 + 1 ))"
  printf '%s:X%s\n' "$key" "$i" > "$WORK/rec.txt"
  "$EXE" produce --topic "$TOPIC" --file "$WORK/rec.txt" --key-separator ':' \
    --data-dir "$WORK/scratch" > "$WORK/produce.out" 2>&1 ||
    { cat "$WORK/produce.out"; fail "6: staging the divergent record $i failed"; }
done
for f in "$WORK/scratch"/topics/"$TOPIC"/partition-0/*.log; do
  cp "$f" "$F_DIR"/topics/"$TOPIC"/partition-0/"$(basename "$f")"
done
rm -f "$F_DIR"/topics/"$TOPIC"/partition-0/*.idx
if [ "$F_ID" = "spu-a" ]; then
  "$EXE" spu --id spu-a --listen "127.0.0.1:$F_PORT" --data-dir "$WORK/a" --sc "$SC" \
    > "$WORK/a.log" 2>&1 & A_PID=$!
else
  "$EXE" spu --id spu-b --listen "127.0.0.1:$F_PORT" --data-dir "$WORK/b" --sc "$SC" \
    > "$WORK/b.log" 2>&1 & B_PID=$!
fi
wait_listen "$F_PORT" || { cat "$F_LOG"; fail "6: the follower did not restart"; }
MISMATCH=no
for _ in $(seq 1 200); do
  if grep -q "survivor proof mismatch" "$F_LOG" 2>/dev/null; then MISMATCH=yes; break; fi
  sleep 0.1
done
[ "$MISMATCH" = "yes" ] ||
  { tail -25 "$F_LOG" >&2; fail "6: equal surviving offset sets with different content were not reported by the survivor proof"; }
if grep -q "committed divergence" "$F_LOG"; then
  tail -20 "$F_LOG" >&2
  fail "6: divergence beyond the committed prefix was misclassified as committed divergence"
fi
pass "6. comparable surviving sets with different content are a survivor mismatch (not a false proof)"

# ---- 7. the record probe still localizes and repairs it ---------------------
CONVERGED=no
for _ in $(seq 1 240); do
  if cmp -s <(parts "$L_DIR") <(parts "$F_DIR"); then CONVERGED=yes; break; fi
  sleep 0.25
done
[ "$CONVERGED" = "yes" ] || { tail -15 "$F_LOG" >&2; fail "7: the divergent follower did not converge after repair"; }
OUT="$(wait_offsets "17 17")"
[ "$OUT" = "17 17" ] || fail "7: HW/LEO did not reach 17 17 after repair (got $OUT)"
pass "7. record-level localization and repair converge the divergent follower (HW/LEO 17 17)"

echo "E2E-P132-SURVIVOR-PROOF: $PASS passed"
