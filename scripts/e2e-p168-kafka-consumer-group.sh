#!/bin/bash
# E2E-P168-KAFKA-CONSUMER-GROUP: Kafka consumer-group membership and offsets.
#
#   1. Single member: a group source consumes the seeded records, commits its
#      next offset, the process is killed, and a new process with the same
#      group resumes at that committed offset (it sees only the newly appended
#      record, not the seed).
#   2. Two members: both join the same group. Only the leader's assignment
#      owns the partition, so the follower stays quiet; the leader commits.
#      After the leader process is killed, the follower's heartbeat notices
#      the session expiry, rejoins alone, takes the partition and consumes the
#      next record.
#   3. Group URL tuning is validated at apply time (group required, heartbeat
#      at most one third of the session, rebalance >= session).
#
# The peer is scripts/kafka_test_broker.py, extended with an independent group
# coordinator for OffsetCommit/OffsetFetch/FindCoordinator/JoinGroup/
# Heartbeat/LeaveGroup/SyncGroup. The protocol type is the client's own
# "moonflux" / "single-partition" (not the Java range/sticky assignor); the
# broker still enforces membership, generations and the session fence.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p168.XXXXXX)"
PORT="${MOONFLUX_P168_PORT:-20030}"
PASS=0
PIDS=""

fail() { echo "E2E-P168-KAFKA-CONSUMER-GROUP FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P168-KAFKA-CONSUMER-GROUP PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in $PIDS; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the fixture"
if lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $PORT is already in use"
fi

wait_for() { # file regex [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qE "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_for_fixed() { # file fixed-text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
write_spec() { # path name source-json sink-json
  printf '{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"%s"},"spec":{"source":%s,"topic":{"name":"%s-events"},"sink":%s}}\n' \
    "$2" "$3" "$2" "$4" > "$1"
}
group_url() { # group [from]
  printf 'kafka://127.0.0.1:%s/events?group=%s&from=%s&session_timeout_ms=2000&rebalance_timeout_ms=3000&heartbeat_ms=500' \
    "$PORT" "$1" "${2:-earliest}"
}
start_source() { # spec datadir name -> echoes pid
  local spec="$1" datadir="$2" name="$3"
  "$EXE" pipeline apply -f "$spec" --data-dir "$datadir" > "$WORK/$name.apply" 2>&1 ||
    { cat "$WORK/$name.apply" >&2; fail "applying source '$name' failed"; }
  "$EXE" pipeline run --data-dir "$datadir" > "$WORK/$name.out" 2> "$WORK/$name.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  echo "$pid"
}
stop_pid() {
  local pid="$1"
  [ -n "$pid" ] || return 0
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
produce_value() { # value name
  local value="$1" name="$2"
  printf '%s\n' "$value" > "$WORK/in-$name.txt"
  write_spec "$WORK/prod-$name.json" "prod-$name" \
    "{\"type\":\"file\",\"path\":\"$WORK/in-$name.txt\"}" \
    "{\"type\":\"kafka\",\"url\":\"kafka://127.0.0.1:$PORT/events\"}"
  "$EXE" pipeline apply -f "$WORK/prod-$name.json" --data-dir "$WORK/prod-$name" > "$WORK/prod-$name.apply" 2>&1 ||
    { cat "$WORK/prod-$name.apply" >&2; fail "applying producer '$name' failed"; }
  "$EXE" pipeline run --data-dir "$WORK/prod-$name" > /dev/null 2> "$WORK/prod-$name.err" ||
    fail "producing '$value' failed: $(cat "$WORK/prod-$name.err")"
  for _ in $(seq 1 100); do
    wait_for_fixed "$WORK/received.txt" "$value" 1 && return 0
    sleep 0.1
  done
  fail "the broker never received produced value '$value'"
}

cat > "$WORK/seed.json" <<'JSON'
[{"key":"k1","value":"one","timestamp":1000,"headers":[]},{"key":"k2","value":"two","timestamp":1001,"headers":[]}]
JSON
python3 "$ROOT/scripts/kafka_test_broker.py" --listen "127.0.0.1:$PORT" \
  --topic events --facts "$WORK/facts.txt" --received "$WORK/received.txt" \
  --seed-json "$WORK/seed.json" > "$WORK/broker.log" 2>&1 &
BROKER_PID=$!
PIDS="$PIDS $BROKER_PID"
for _ in $(seq 1 100); do
  grep -q "kafka test broker listening" "$WORK/broker.log" 2>/dev/null && break
  sleep 0.1
done
grep -q "kafka test broker listening" "$WORK/broker.log" ||
  { cat "$WORK/broker.log"; fail "the broker never listened"; }

# ---- 1. committed offset survives a member restart ------------------------
write_spec "$WORK/g1.json" "g1" \
  "{\"type\":\"kafka\",\"url\":\"$(group_url g1 earliest)\"}" \
  '{"type":"stdout"}'
G1A=$(start_source "$WORK/g1.json" "$WORK/g1-a" "g1a")
for _ in $(seq 1 200); do
  grep -q '^two$' "$WORK/g1a.out" 2>/dev/null && break
  sleep 0.1
done
[ "$(cat "$WORK/g1a.out" 2>/dev/null)" = "$(printf 'one\ntwo')" ] ||
  fail "the first group member delivered: $(cat "$WORK/g1a.out" 2>/dev/null) / $(cat "$WORK/g1a.err" 2>/dev/null)"
wait_for "$WORK/facts.txt" '^offsetcommit group=g1 .* offset=2 ' 150 ||
  fail "the first group member never committed offset 2: $(grep -E 'g1' "$WORK/facts.txt" | tail -20)"
stop_pid "$G1A"
sleep 2.6

produce_value "three" "three"
write_spec "$WORK/g1b.json" "g1" \
  "{\"type\":\"kafka\",\"url\":\"$(group_url g1 earliest)\"}" \
  '{"type":"stdout"}'
G1B=$(start_source "$WORK/g1b.json" "$WORK/g1-b" "g1b")
for _ in $(seq 1 200); do
  grep -q '^three$' "$WORK/g1b.out" 2>/dev/null && break
  sleep 0.1
done
sleep 0.5
[ "$(cat "$WORK/g1b.out" 2>/dev/null)" = "three" ] ||
  fail "a restarted group member did not resume at the committed offset (output: $(cat "$WORK/g1b.out" 2>/dev/null))"
wait_for "$WORK/facts.txt" '^offsetfetch group=g1 .* offset=2$' 150 ||
  fail "the restarted member did not fetch the committed offset 2: $(grep -E 'g1' "$WORK/facts.txt" | tail -20)"
wait_for "$WORK/facts.txt" '^offsetcommit group=g1 .* offset=3 ' 150 ||
  fail "the restarted member never committed offset 3: $(grep -E 'g1' "$WORK/facts.txt" | tail -20)"
stop_pid "$G1B"
pass "1. a group member committed offset 2; after restart the same group resumed at 2 and consumed only the new record"

# ---- 2. two members, one owner, rebalance after leader death --------------
write_spec "$WORK/g2.json" "g2" \
  "{\"type\":\"kafka\",\"url\":\"$(group_url g2 earliest)\"}" \
  '{"type":"stdout"}'
G2A=$(start_source "$WORK/g2.json" "$WORK/g2-a" "g2a")
for _ in $(seq 1 250); do
  grep -q '^three$' "$WORK/g2a.out" 2>/dev/null && break
  sleep 0.1
done
[ "$(cat "$WORK/g2a.out" 2>/dev/null)" = "$(printf 'one\ntwo\nthree')" ] ||
  fail "the first g2 member delivered: $(cat "$WORK/g2a.out" 2>/dev/null) / $(cat "$WORK/g2a.err" 2>/dev/null)"
wait_for "$WORK/facts.txt" '^offsetcommit group=g2 .* offset=3 ' 150 ||
  fail "the first g2 member never committed offset 3: $(grep -E 'g2' "$WORK/facts.txt" | tail -20)"

G2B=$(start_source "$WORK/g2.json" "$WORK/g2-b" "g2b")
wait_for "$WORK/facts.txt" '^joingroup group=g2 .* generation=2 .* members=2 ' 200 ||
  fail "the second member did not trigger generation 2 with two members: $(grep -E 'g2' "$WORK/facts.txt" | tail -30)"
wait_for "$WORK/facts.txt" '^syncgroup group=g2 .* error=0 assignments=2$' 200 ||
  fail "the leader did not send assignments for both members"
wait_for "$WORK/facts.txt" '^syncgroup group=g2 .* error=0 assignments=0$' 200 ||
  fail "the follower did not receive the leader's assignment"

produce_value "four" "four"
for _ in $(seq 1 200); do
  grep -q '^four$' "$WORK/g2a.out" 2>/dev/null && break
  sleep 0.1
done
[ "$(cat "$WORK/g2a.out" 2>/dev/null)" = "$(printf 'one\ntwo\nthree\nfour')" ] ||
  fail "the owning member g2a delivered: $(cat "$WORK/g2a.out" 2>/dev/null) / $(cat "$WORK/g2a.err" 2>/dev/null)"
wait_for "$WORK/facts.txt" '^offsetcommit group=g2 .* offset=4 ' 150 ||
  fail "the owner never committed offset 4"
sleep 0.8
[ ! -s "$WORK/g2b.out" ] ||
  fail "the unassigned follower also consumed records: $(cat "$WORK/g2b.out")"

stop_pid "$G2A"
wait_for "$WORK/facts.txt" '^joingroup group=g2 .* generation=3 .* members=1 ' 250 ||
  fail "the follower did not rejoin alone after the owner's session expired: $(grep -E 'g2' "$WORK/facts.txt" | tail -30)"
produce_value "five" "five"
for _ in $(seq 1 200); do
  grep -q '^five$' "$WORK/g2b.out" 2>/dev/null && break
  sleep 0.1
done
sleep 0.5
[ "$(cat "$WORK/g2b.out" 2>/dev/null)" = "five" ] ||
  fail "the surviving follower took over but delivered: $(cat "$WORK/g2b.out" 2>/dev/null) / $(cat "$WORK/g2b.err" 2>/dev/null)"
[ ! -s "$WORK/g2a.out" ] || true
pass "2. two members joined; only the leader owned the partition, and after it died the follower rejoined alone and consumed the next record"

# ---- 3. group URL tuning is validated at apply ----------------------------
refuse_apply() { # name url
  local path="$WORK/refuse-$1.json"
  write_spec "$path" "refuse-$1" \
    "{\"type\":\"kafka\",\"url\":\"$2\"}" '{"type":"stdout"}'
  if "$EXE" pipeline apply -f "$path" --data-dir "$WORK/refuse-$1" > "$WORK/refuse-$1.out" 2>&1; then
    fail "invalid group URL was accepted at apply: $2"
  fi
  grep -q 'kafka urls look like' "$WORK/refuse-$1.out" ||
    fail "the group refusal does not name the URL shape: $(cat "$WORK/refuse-$1.out")"
}
refuse_apply nogroup "kafka://127.0.0.1:$PORT/events?heartbeat_ms=1000"
refuse_apply toofast "kafka://127.0.0.1:$PORT/events?group=g&session_timeout_ms=4000&heartbeat_ms=2000"
refuse_apply shortrebalance "kafka://127.0.0.1:$PORT/events?group=g&session_timeout_ms=6000&rebalance_timeout_ms=4000&heartbeat_ms=1000"
pass "3. group tuning without a group, an over-fast heartbeat and rebalance < session are refused at apply"

echo "E2E-P168-KAFKA-CONSUMER-GROUP: $PASS passed"
