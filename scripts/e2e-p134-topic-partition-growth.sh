#!/bin/bash
# E2E-P134-TOPIC-PARTITION-GROWTH: a declared topic can grow its partition
# count with `topic alter --partitions N`; existing partitions keep their
# index and data, only new indexes are placed.
#
#   1. standalone serve: topic grow 1 -> 3 partitions. Partition 0 keeps its
#      two records and offsets 2 2; produce to partition 2 works and offsets
#      are 2 2 (unless one record). Shrink, unchanged, unknown topic and a
#      missing --partitions are refused by name.
#   2. cluster (SC + two spus, RF=2): an RF=2 topic grows 1 -> 3. The control
#      plane reconciles the new partitions, a leader is assigned to partition 2
#      and writes to the new partitions work without touching the old ones.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p134.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P134_SC_PORT:-19971}"
A_PORT="${MOONFLUX_P134_A_PORT:-19972}"
B_PORT="${MOONFLUX_P134_B_PORT:-19973}"

fail() { echo "E2E-P134-TOPIC-PARTITION-GROWTH FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P134-TOPIC-PARTITION-GROWTH PASS: $*"; PASS=$((PASS + 1)); }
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
parse_port() { grep -F "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1; }
wait_offsets() { # expected "hw leo" [topic] [partition] [remote]
  local want="$1" topic="${2:-grow2}" partition="${3:-0}" remote="${4:-$LEADER}" out=""
  for _ in $(seq 1 160); do
    out="$("$EXE" cluster offsets --topic "$topic" --partition "$partition" --remote "$remote" 2>/dev/null || true)"
    [ "$out" = "$want" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
expect_reject() { # label message command...
  local label="$1" message="$2"
  shift 2
  if "$@" > "$WORK/reject.out" 2>&1; then
    cat "$WORK/reject.out" >&2
    fail "1: $label was accepted"
  fi
  grep -q "$message" "$WORK/reject.out" ||
    { cat "$WORK/reject.out" >&2; fail "1: $label was refused without the named reason"; }
}
count_values() { # file pattern
  grep -c "$2" "$1" || true
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done

# ---- 1. standalone serve ---------------------------------------------------
"$EXE" serve --listen 127.0.0.1:0 --metrics-listen 127.0.0.1:0 \
  --data-dir "$WORK/serve" > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log"; fail "1: serve did not start"; }
SERVE="127.0.0.1:$(parse_port "$WORK/serve.log" 'moonflux serve listening')"
"$EXE" topic create --name grow --partitions 1 --replication-factor 1 \
  --remote "$SERVE" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "1: topic create failed"; }
printf 'a0\n' > "$WORK/rec.txt"
"$EXE" produce --topic grow --file "$WORK/rec.txt" --remote "$SERVE" > "$WORK/p0.out" 2>&1 ||
  { cat "$WORK/p0.out"; fail "1: produce before alter failed"; }
"$EXE" produce --topic grow --file "$WORK/rec.txt" --remote "$SERVE" > "$WORK/p0b.out" 2>&1 ||
  { cat "$WORK/p0b.out"; fail "1: second produce before alter failed"; }
"$EXE" cluster offsets --topic grow --partition 0 --remote "$SERVE" \
  > "$WORK/off0.out" 2>&1 || { cat "$WORK/off0.out"; fail "1: offsets before alter failed"; }
[ "$(cat "$WORK/off0.out")" = "2 2" ] ||
  { cat "$WORK/off0.out"; fail "1: partition 0 was not at 2 2 before alter"; }

"$EXE" topic alter --name grow --partitions 3 --remote "$SERVE" > "$WORK/alter.out" 2>&1 ||
  { cat "$WORK/alter.out"; fail "1: topic alter failed"; }
grep -q "now has 3 partition(s)" "$WORK/alter.out" ||
  { cat "$WORK/alter.out"; fail "1: alter did not report 3 partitions"; }
"$EXE" topic list --remote "$SERVE" > "$WORK/list.out" 2>&1 ||
  { cat "$WORK/list.out"; fail "1: topic list failed"; }
grep -q $'grow\tpartitions=3\treplication_factor=1' "$WORK/list.out" ||
  { cat "$WORK/list.out"; fail "1: topic list does not show the grown declaration"; }

# the old partition keeps its records and offsets
"$EXE" consume --topic grow --partition 0 --from 0 --remote "$SERVE" \
  > "$WORK/read0.out" 2>&1 || { cat "$WORK/read0.out"; fail "1: consume partition 0 failed"; }
[ "$(count_values "$WORK/read0.out" 'a0')" -eq 2 ] ||
  { cat "$WORK/read0.out"; fail "1: partition 0 lost records or offsets"; }
# a new partition works and starts empty
printf 'a2\n' > "$WORK/rec.txt"
"$EXE" produce --topic grow --partition 2 --file "$WORK/rec.txt" --remote "$SERVE" \
  > "$WORK/p2.out" 2>&1 ||
  { cat "$WORK/p2.out"; fail "1: produce to new partition 2 failed"; }
"$EXE" produce --topic grow --partition 2 --file "$WORK/rec.txt" --remote "$SERVE" \
  > "$WORK/p2b.out" 2>&1 ||
  { cat "$WORK/p2b.out"; fail "1: second produce to new partition 2 failed"; }
"$EXE" consume --topic grow --partition 2 --from 0 --remote "$SERVE" \
  > "$WORK/read2.out" 2>&1 || { cat "$WORK/read2.out"; fail "1: consume of partition 2 failed"; }
[ "$(count_values "$WORK/read2.out" 'a2')" -eq 2 ] ||
  { cat "$WORK/read2.out"; fail "1: the new partition did not receive its records"; }
"$EXE" cluster offsets --topic grow --partition 2 --remote "$SERVE" \
  > "$WORK/off2.out" 2>&1 || { cat "$WORK/off2.out"; fail "1: offsets of partition 2 failed"; }
[ "$(cat "$WORK/off2.out")" = "2 2" ] ||
  { cat "$WORK/off2.out"; fail "1: new partition 2 did not reach 2 2"; }

expect_reject "a partition shrink" "only partition growth" \
  "$EXE" topic alter --name grow --partitions 2 --remote "$SERVE"
expect_reject "an unchanged partition count" "nothing to change" \
  "$EXE" topic alter --name grow --partitions 3 --remote "$SERVE"
expect_reject "an unknown topic" "no such topic" \
  "$EXE" topic alter --name nope --partitions 2 --remote "$SERVE"
expect_reject "a missing --partitions" "is required" \
  "$EXE" topic alter --name grow --remote "$SERVE"
# refusals wrote nothing: the declaration is still 3
"$EXE" topic list --remote "$SERVE" > "$WORK/list2.out" 2>&1 ||
  { cat "$WORK/list2.out"; fail "1: topic list after refusals failed"; }
grep -q $'grow\tpartitions=3\treplication_factor=1' "$WORK/list2.out" ||
  { cat "$WORK/list2.out"; fail "1: a refused alter changed the declaration"; }
pass "1. standalone: 1->3 partitions, old data intact, new partition writable, bad alters refused"

# ---- 2. cluster: the new partitions are placed and served ------------------
mkdir -p "$WORK/sc"
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "2: sc did not start"; }
SC="127.0.0.1:$SC_PORT"
"$EXE" topic create --name grow2 --partitions 1 --replication-factor 2 \
  --remote "$SC" > "$WORK/create2.out" 2>&1 ||
  { cat "$WORK/create2.out"; fail "2: topic create failed"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!; PIDS="$PIDS $B_PID"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "2: spu-a did not start"; }
wait_for "$WORK/b.log" "listening on" 150 || { cat "$WORK/b.log"; fail "2: spu-b did not start"; }
printf 'in\n' > "$WORK/in.txt"
cat > "$WORK/spec.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"grow2"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"transforms":[],
  "topic":{"name":"grow2"},"sink":{"type":"stdout"}}}
EOF
for node in a b; do
  "$EXE" pipeline apply -f "$WORK/spec.json" --data-dir "$WORK/$node" > "$WORK/apply-$node.out" 2>&1 ||
    { cat "$WORK/apply-$node.out"; fail "2: pipeline apply failed for node $node"; }
done
# restart the nodes so they host the applied topic (the same shape other
# placement gates use: an un-applied node never becomes a replica)
kill -9 "$A_PID" "$B_PID" 2>/dev/null || true
wait "$A_PID" 2>/dev/null || true
wait "$B_PID" 2>/dev/null || true
sleep 0.3
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/a" \
  --sc "$SC" > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/b" \
  --sc "$SC" > "$WORK/b.log" 2>&1 & B_PID=$!; PIDS="$PIDS $B_PID"
wait_for "$WORK/a.log" "listening on" 150 || { cat "$WORK/a.log"; fail "2: spu-a did not restart"; }
wait_for "$WORK/b.log" "listening on" 150 || { cat "$WORK/b.log"; fail "2: spu-b did not restart"; }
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
  LEADER="$("$EXE" cluster leader --topic grow2 --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "2: no leader for grow2 partition 0"; }
printf 'c0\n' > "$WORK/rec.txt"
"$EXE" produce --topic grow2 --file "$WORK/rec.txt" --remote "$LEADER" > "$WORK/pc0.out" 2>&1 ||
  { cat "$WORK/pc0.out"; fail "2: produce before the alter failed"; }
OUT="$(wait_offsets "1 1" grow2 0 "$LEADER")"
[ "$OUT" = "1 1" ] || { cat "$WORK/sc.log"; fail "2: partition 0 was not at 1 1 (got $OUT)"; }

"$EXE" topic alter --name grow2 --partitions 3 --remote "$SC" > "$WORK/alter2.out" 2>&1 ||
  { cat "$WORK/alter2.out"; fail "2: cluster topic alter failed"; }
L2=""
for _ in $(seq 1 160); do
  L2="$("$EXE" cluster leader --topic grow2 --partition 2 --remote "$SC" 2>/dev/null || true)"
  [ -n "$L2" ] && break
  sleep 0.25
done
[ -n "$L2" ] || { cat "$WORK/sc.log"; fail "2: the new partition 2 never got a leader"; }
"$EXE" produce --topic grow2 --partition 2 --file "$WORK/rec.txt" --remote "$L2" \
  > "$WORK/pc2.out" 2>&1 ||
  { cat "$WORK/pc2.out"; fail "2: produce to the new cluster partition 2 failed"; }
OUT="$(wait_offsets "1 1" grow2 2 "$L2")"
[ "$OUT" = "1 1" ] || { cat "$WORK/sc.log"; fail "2: new partition 2 was not at 1 1 (got $OUT)"; }
OUT="$(wait_offsets "1 1" grow2 0 "$LEADER")"
[ "$OUT" = "1 1" ] || fail "2: partition 0 changed after the alter (got $OUT)"
"$EXE" consume --topic grow2 --partition 2 --from 0 --remote "$L2" \
  > "$WORK/readc2.out" 2>&1 || { cat "$WORK/readc2.out"; fail "2: consume of cluster partition 2 failed"; }
[ "$(count_values "$WORK/readc2.out" 'c0')" -eq 1 ] ||
  { cat "$WORK/readc2.out"; fail "2: the new cluster partition did not return its record"; }
expect_reject "a cluster shrink" "only partition growth" \
  "$EXE" topic alter --name grow2 --partitions 1 --remote "$SC"
pass "2. cluster: partitions 1->3 placed, new partition 2 led and writable, old partition 0 untouched"

echo "E2E-P134-TOPIC-PARTITION-GROWTH: $PASS passed"
