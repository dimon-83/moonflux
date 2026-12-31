#!/bin/bash
# E2E-P139-CLUSTER-REBALANCE: bring a target data node into existing replica
# sets through controlled learner migrations (decision 224's primitive).
#
#   1. SC + three spus, rf=2 topic m1 with five records at 5 5: identify the
#      leader, the follower and the idle third node.
#   2. cluster rebalance --to <idle> --wait replaces the follower with the
#      target: the leader is unchanged, m1's replica set contains the target
#      and not the old follower, offsets stay 5 5 and all five records are
#      readable.
#   3. an rf=1 topic has no follower to replace: rebalance --topic solo --wait
#      reports nothing pending and does not move the sole replica.
#   4. an unregistered target is refused.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p139.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P139_SC_PORT:-19992}"
A_PORT="${MOONFLUX_P139_A_PORT:-19993}"
B_PORT="${MOONFLUX_P139_B_PORT:-19994}"
C_PORT="${MOONFLUX_P139_C_PORT:-19995}"

fail() { echo "E2E-P139-CLUSTER-REBALANCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P139-CLUSTER-REBALANCE PASS: $*"; PASS=$((PASS + 1)); }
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
wait_offsets() { # expected hw leo
  local want="$1" out=""
  for _ in $(seq 1 160); do
    out="$("$EXE" cluster offsets --topic m1 --partition 0 --remote "$LEADER" 2>/dev/null || true)"
    [ "$out" = "$want" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
view_line() { "$EXE" cluster status --remote "$SC" 2>/dev/null | grep '^    \[0\] '; }
contains_addr() {
  case ",$1," in *",$2,"*) return 0 ;; esac
  return 1
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT"; do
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
"$EXE" topic create --name m1 --partitions 1 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "setup: topic create failed"; }
printf 'in\n' > "$WORK/in.txt"
cat > "$WORK/spec.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"m1"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"transforms":[],
  "topic":{"name":"m1"},"sink":{"type":"stdout"}}}
EOF
for node in a b c; do
  "$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/$node" > "$WORK/apply-$node.out" 2>&1 ||
    { cat "$WORK/apply-$node.out"; fail "setup: pipeline apply for $node failed"; }
done
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & PIDS="$PIDS $!"
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & PIDS="$PIDS $!"
"$EXE" spu --id spu-c --listen "127.0.0.1:$C_PORT" --data-dir "$WORK/c" \
  --sc "$SC" > "$WORK/c.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "setup: spu-a did not start"; }
wait_for "$WORK/b.log" "listening on" 150 || { cat "$WORK/b.log"; fail "setup: spu-b did not start"; }
wait_for "$WORK/c.log" "listening on" 150 || { cat "$WORK/c.log"; fail "setup: spu-c did not start"; }
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in
    *spu-a*spu-b*spu-c*|*spu-c*spu-b*spu-a*) break ;;
  esac
  sleep 0.25
done
sleep 1
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic m1 --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "setup: no leader for m1"; }
printf 'r1\nr2\nr3\nr4\nr5\n' > "$WORK/rec.txt"
"$EXE" produce --topic m1 --file "$WORK/rec.txt" --remote "$LEADER" > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "1: produce failed"; }
OUT="$(wait_offsets "5 5")"
[ "$OUT" = "5 5" ] || { cat "$WORK/sc.log"; fail "1: m1 did not reach 5 5 (got $OUT)"; }
VIEW="$(view_line)"
REPLICAS="$(printf '%s\n' "$VIEW" | sed -E 's/.*replicas=([^ ]+) .*/\1/')"
F=""
T=""
for node in "127.0.0.1:$A_PORT" "127.0.0.1:$B_PORT" "127.0.0.1:$C_PORT"; do
  if contains_addr "$REPLICAS" "$node"; then
    if [ "$node" != "$LEADER" ]; then F="$node"; fi
  else
    T="$node"
  fi
done
[ -n "$F" ] && [ -n "$T" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "1: could not identify follower ($F) and idle node ($T)"; }
pass "1. m1 at 5 5: leader $LEADER, follower $F, idle target $T"

# ---- 2. rebalance brings the idle node in as a follower --------------------
"$EXE" cluster rebalance --to "$T" --topic m1 --wait --remote "$SC" \
  > "$WORK/rebalance.out" 2>&1 ||
  { cat "$WORK/rebalance.out" >&2; tail -8 "$WORK/sc.log" >&2; fail "2: cluster rebalance --wait did not complete"; }
grep -q "no pending learner migrations remain" "$WORK/rebalance.out" ||
  { cat "$WORK/rebalance.out"; fail "2: rebalance --wait did not report an empty pending set"; }
VIEW="$(view_line)"
printf '%s\n' "$VIEW" | grep -q "leader=$LEADER " ||
  { printf '%s\n' "$VIEW" >&2; fail "2: the leader changed during the rebalance"; }
REPLICAS2="$(printf '%s\n' "$VIEW" | sed -E 's/.*replicas=([^ ]+) .*/\1/')"
contains_addr "$REPLICAS2" "$T" && ! contains_addr "$REPLICAS2" "$F" ||
  { printf '%s\n' "$VIEW" >&2; fail "2: m1's replica set was not moved from $F to $T"; }
OUT="$(wait_offsets "5 5")"
[ "$OUT" = "5 5" ] || { cat "$WORK/sc.log"; fail "2: offsets moved to $OUT after the rebalance"; }
"$EXE" consume --topic m1 --from 0 --remote "$LEADER" > "$WORK/read.out" 2> "$WORK/read.err" ||
  { cat "$WORK/read.err"; fail "2: consume after the rebalance failed"; }
[ "$(grep -c $'\tr' "$WORK/read.out" || true)" -eq 5 ] ||
  { cat "$WORK/read.out" >&2; fail "2: the five records are not all readable after the rebalance"; }
grep -q "rebalance to $T: started 1 learner migration(s)" "$WORK/sc.log" ||
  { tail -8 "$WORK/sc.log" >&2; fail "2: the control-plane log did not record the rebalance start"; }
grep -q "replica migration complete: m1\[0\] replaced follower" "$WORK/sc.log" ||
  { tail -8 "$WORK/sc.log" >&2; fail "2: the control-plane log did not record the migration completion"; }
pass "2. rebalance moved the follower slot of m1 from $F to $T with the leader unchanged, offsets 5 5 and records readable"

# ---- 3. rf=1 has no follower slot to replace -------------------------------
"$EXE" topic create --name solo --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/create-solo.out" 2>&1 ||
  { cat "$WORK/create-solo.out"; fail "3: solo topic create failed"; }
SLEADER=""
for _ in $(seq 1 120); do
  SLEADER="$("$EXE" cluster leader --topic solo --remote "$SC" 2>/dev/null || true)"
  [ -n "$SLEADER" ] && break
  sleep 0.25
done
[ -n "$SLEADER" ] || { cat "$WORK/sc.log"; fail "3: solo never got a leader"; }
"$EXE" cluster rebalance --to "$T" --topic solo --wait --remote "$SC" \
  > "$WORK/solo.out" 2>&1 ||
  { cat "$WORK/solo.out" >&2; fail "3: rebalance of an rf=1 topic failed"; }
grep -q "started 0 learner migration(s)" "$WORK/sc.log" ||
  { tail -8 "$WORK/sc.log" >&2; fail "3: the control plane tried to move an rf=1 partition"; }
AFTER="$("$EXE" cluster leader --topic solo --remote "$SC" 2>/dev/null || true)"
[ "$AFTER" = "$SLEADER" ] ||
  { fail "3: the rf=1 partition's leader moved from $SLEADER to $AFTER"; }
pass "3. an rf=1 partition has no follower to replace: rebalance starts nothing and its leader stays $SLEADER"

# ---- 4. an unregistered target is refused ----------------------------------
if "$EXE" cluster rebalance --to "127.0.0.1:1" --remote "$SC" > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "4: an unregistered target was accepted"
fi
grep -q "is not a registered node" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "4: the refusal did not name the target as unregistered"; }
pass "4. an unregistered target is refused by name"

echo "E2E-P139-CLUSTER-REBALANCE: $PASS passed"
