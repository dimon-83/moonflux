#!/bin/bash
# E2E-P135-NODE-JOIN-SAFE-PLACEMENT: adding a data node must never move an
# existing partition to a node that has no data yet. This gate reproduces the
# data-loss case that the hash-based reshape caused: rf=1 topic "alpha"
# (odd hash) on one node, two records, then a second node joins. Before the
# fix the control plane placed alpha[0] on the empty new node as its leader
# (LEO 0) and the old copy stopped being served; the two records were gone
# from the API.
#
#   1. SC + spu-a, rf=1 topic alpha, two records (offsets 2 2).
#   2. spu-b joins (its data dir has the same applied pipeline). The leader
#      of alpha, its offsets 2 2, its two records and spu-a's assignment all
#      stay; spu-b holds no partition; no "placed alpha[0]" action is logged.
#   3. A brand-new topic beta (rf=1) is placed by the new pool and its leader
#      is spu-b (fnv1a("beta") parity over two sorted node ids), and a write
#      to it succeeds: the new node still earns new work.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p135.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P135_SC_PORT:-19981}"
A_PORT="${MOONFLUX_P135_A_PORT:-19982}"
B_PORT="${MOONFLUX_P135_B_PORT:-19983}"

fail() { echo "E2E-P135-NODE-JOIN-SAFE-PLACEMENT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P135-NODE-JOIN-SAFE-PLACEMENT PASS: $*"; PASS=$((PASS + 1)); }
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
wait_offsets() { # expected hw leo remote
  local want="$1" remote="$2" out=""
  for _ in $(seq 1 160); do
    out="$("$EXE" cluster offsets --topic alpha --partition 0 --remote "$remote" 2>/dev/null || true)"
    [ "$out" = "$want" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done

mkdir -p "$WORK/sc"
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
SC="127.0.0.1:$SC_PORT"
"$EXE" topic create --name alpha --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/create.out" 2>&1 || { cat "$WORK/create.out"; fail "setup: topic create failed"; }
printf 'in\n' > "$WORK/in.txt"
cat > "$WORK/spec.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"alpha"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"transforms":[],
  "topic":{"name":"alpha"},"sink":{"type":"stdout"}}}
EOF
"$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/a" > "$WORK/appA.out" 2>&1 ||
  { cat "$WORK/appA.out"; fail "setup: pipeline apply for a failed"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "setup: spu-a did not start"; }
# the applied topic is hosted after a restart (same shape as the placement gates)
kill -9 "$A_PID" 2>/dev/null || true
wait "$A_PID" 2>/dev/null || true
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "setup: spu-a did not restart"; }
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic alpha --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "setup: no leader for alpha"; }
printf 'one\ntwo\n' > "$WORK/rec.txt"
"$EXE" produce --topic alpha --file "$WORK/rec.txt" --remote "$LEADER" > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "1: produce failed"; }
OUT="$(wait_offsets "2 2" "$LEADER")"
[ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "1: alpha did not reach 2 2 (got $OUT)"; }
pass "1. alpha has two records at offsets 2 2 on spu-a"

# ---- 2. a new node joins: existing partition must not move -----------------
"$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/b" > "$WORK/appB.out" 2>&1 ||
  { cat "$WORK/appB.out"; fail "2: pipeline apply for b failed"; }
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!; PIDS="$PIDS $B_PID"
wait_for "$WORK/b.log" "listening on" 150 || { cat "$WORK/b.log"; fail "2: spu-b did not start"; }
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in *spu-b*) break ;; esac
  sleep 0.25
done
case "$NODES" in
  *spu-b*) ;;
  *) cat "$WORK/sc.log" >&2; fail "2: spu-b did not register" ;;
esac
sleep 3
L2="$("$EXE" cluster leader --topic alpha --remote "$SC" 2>/dev/null || true)"
[ "$L2" = "$LEADER" ] ||
  { cat "$WORK/sc.log" >&2; fail "2: adding spu-b moved alpha's leader from $LEADER to '$L2'"; }
OUT="$(wait_offsets "2 2" "$LEADER")"
[ "$OUT" = "2 2" ] || { cat "$WORK/sc.log" >&2; fail "2: offsets after the join were $OUT, data may have moved"; }
"$EXE" consume --topic alpha --from 0 --remote "$LEADER" > "$WORK/read.out" 2> "$WORK/read.err" ||
  { cat "$WORK/read.err"; fail "2: consume after the join failed"; }
grep -q $'\tone$' "$WORK/read.out" && grep -q $'\ttwo$' "$WORK/read.out" ||
  { cat "$WORK/read.out" >&2; fail "2: the pre-existing records are no longer readable"; }
if grep -Eq "placed alpha\[0\].*:${B_PORT}|assigned leader of alpha\[0\]: 127\.0\.0\.1:${B_PORT}" "$WORK/sc.log"; then
  cat "$WORK/sc.log" >&2
  fail "2: the control plane placed the existing alpha partition on the new node"
fi
if grep -q "no longer assigned alpha\[0\]" "$WORK/a.log"; then
  cat "$WORK/a.log" >&2
  fail "2: spu-a was told it no longer holds alpha"
fi
B_NODE="$(printf '%s\n' "$NODES" | grep '^spu-b:spu')"
case "$B_NODE" in
  *leo=0*) ;;
  *) printf '%s\n' "$NODES" >&2; fail "2: spu-b unexpectedly holds data after joining (leo not 0)" ;;
esac
pass "2. spu-b joined without moving alpha: leader, offsets 2 2, records and spu-a's assignment stay"

# ---- 3. new work still reaches the new node ---------------------------------
"$EXE" topic create --name beta --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/create-beta.out" 2>&1 || { cat "$WORK/create-beta.out"; fail "3: beta topic create failed"; }
BL=""
for _ in $(seq 1 160); do
  BL="$("$EXE" cluster leader --topic beta --remote "$SC" 2>/dev/null || true)"
  [ -n "$BL" ] && break
  sleep 0.25
done
[ -n "$BL" ] || { cat "$WORK/sc.log"; fail "3: beta never got a leader"; }
[ "$BL" = "127.0.0.1:$B_PORT" ] ||
  { cat "$WORK/sc.log" >&2; fail "3: beta's leader is $BL, expected the new node 127.0.0.1:$B_PORT"; }
printf 'b1\n' > "$WORK/rec.txt"
"$EXE" produce --topic beta --file "$WORK/rec.txt" --remote "$BL" > "$WORK/prod-beta.out" 2>&1 ||
  { cat "$WORK/prod-beta.out"; fail "3: produce to the new topic on the new node failed"; }
"$EXE" cluster offsets --topic beta --partition 0 --remote "$BL" > "$WORK/off-beta.out" 2>&1 ||
  { cat "$WORK/off-beta.out"; fail "3: beta offsets failed"; }
[ "$(cat "$WORK/off-beta.out")" = "1 1" ] ||
  { cat "$WORK/off-beta.out"; fail "3: beta did not reach 1 1"; }
"$EXE" consume --topic beta --from 0 --remote "$BL" > "$WORK/read-beta.out" 2>&1 ||
  { cat "$WORK/read-beta.out"; fail "3: beta consume failed"; }
grep -q $'\tb1$' "$WORK/read-beta.out" ||
  { cat "$WORK/read-beta.out"; fail "3: beta's record is not readable"; }
pass "3. a newly declared topic (beta) is placed on the new node and accepts writes"

echo "E2E-P135-NODE-JOIN-SAFE-PLACEMENT: $PASS passed"
