#!/bin/bash
# E2E-P111-BACKPRESSURE-LIVENESS: a slow/failing sink must not make a LIVE
# pipeline look dead.
#
# Why this gate exists: the run table and the consumer group both sweep a
# member silent for NODE_TIMEOUT_MS (3s). A `pipeline run` whose sink is
# retrying used to sleep through the backoff without a heartbeat, so a sink
# that stayed down for one retry window produced:
#   - the run going `offline` while its process was alive,
#   - the group member being swept (members 1 -> 0, epoch +1) while it held a
#     partition, which is a rebalance and a duplicate-delivery window for no
#     reason.
# A retry is backpressure, not death, and liveness is not progress.
#
# Legs:
#   1. HTTP sink answers 500 to the first 3 POSTs (backoff 1s + 2s + 4s, past
#      the 3s window). ~4s in, while the batch is still undelivered: the run is
#      still `running`, the group still has its member and the SAME epoch, and
#      no progress was committed (commits stay 0). Once the sink recovers the
#      batch is delivered exactly once, the group commits it, and the epoch
#      never moved (no rebalance).
#   2. counterexample: a member that is really dead (kill -9) is still swept
#      and the run goes offline — the fix must not disable liveness sweeping.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p111.XXXXXX)"
SC_PORT="${MOONFLUX_P111_SC_PORT:-19921}"
NODE_PORT="${MOONFLUX_P111_NODE_PORT:-19922}"
SINK_PORT="${MOONFLUX_P111_SINK_PORT:-19923}"
DEAD_PORT="${MOONFLUX_P111_DEAD_PORT:-19924}"
SC="127.0.0.1:$SC_PORT"
PASS=0
PIDS=""

fail() { echo "E2E-P111-BACKPRESSURE-LIVENESS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P111-BACKPRESSURE-LIVENESS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; done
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
group_line() { "$EXE" group list --remote "$SC" 2>/dev/null | awk -v g="$1" '$1 == g'; }
group_epoch() { group_line "$1" | sed -E 's/.*epoch=([0-9]+).*/\1/'; }
group_members() { group_line "$1" | sed -E 's/.*members=([0-9]+).*/\1/'; }
group_commits() { group_line "$1" | sed -E 's/.*commits=([0-9]+).*/\1/'; }
run_line() { "$EXE" run list --remote "$SC" 2>/dev/null | awk -v t="$1" '$2 == "task=" t'; }
stop_run() {
  kill -TERM "$1" 2>/dev/null
  local i=0
  while [ "$i" -lt 120 ] && kill -0 "$1" 2>/dev/null; do sleep 0.1; i=$((i + 1)); done
  kill -0 "$1" 2>/dev/null && { kill -9 "$1" 2>/dev/null; return 1; }
  return 0
}

mkdir -p "$WORK/sc" "$WORK/n1"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "the control plane did not start"; }
"$EXE" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$WORK/n1" --sc "$SC" \
  > "$WORK/n1.log" 2>&1 & PIDS="$PIDS $!"
wait_listen "$NODE_PORT" || { cat "$WORK/n1.log"; fail "the data node did not start"; }
sleep 2

for t in g-in g-dead; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 --remote "$SC" \
    > /dev/null 2>&1 || { cat "$WORK/sc.log"; fail "declaring $t failed"; }
done
sleep 1

IN_LEADER="$("$EXE" cluster leader --topic g-in --remote "$SC" 2>/dev/null)"
DEAD_LEADER="$("$EXE" cluster leader --topic g-dead --remote "$SC" 2>/dev/null)"
[ -n "$IN_LEADER" ] || fail "g-in has no host"
[ -n "$DEAD_LEADER" ] || fail "g-dead has no host"

# HTTP sink: 500 on the first 3 POSTs, then 200. Backoff 1s+2s+4s crosses the
# 3s liveness window deterministically (no sleeps in the gate decide it).
echo '{"ok":true}' > "$WORK/body.json"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$SINK_PORT" \
  --body "$WORK/body.json" --log "$WORK/http.jsonl" \
  --post-log "$WORK/posts.txt" --fail-first 3 > "$WORK/sink.log" 2>&1 &
PIDS="$PIDS $!"
wait_listen "$SINK_PORT" || { cat "$WORK/sink.log"; fail "the HTTP sink fixture did not start"; }

cat > "$WORK/spec.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"bp-live"},
 "spec":{"source":{"type":"group","name":"g-in","group":"bps"},
  "topic":{"name":"g-in"},"transforms":[],
  "sink":{"type":"http","url":"http://127.0.0.1:$SINK_PORT/hook"}}}
JSON

printf 'one\ntwo\n' > "$WORK/in.txt"
"$EXE" produce --topic g-in --file "$WORK/in.txt" --remote "$IN_LEADER" > /dev/null 2>&1 ||
  fail "producing the two records failed"

"$EXE" pipeline run --name bp-live --control "$SC" --spec "$WORK/spec.json" \
  > "$WORK/run.out" 2> "$WORK/run.err" &
RUN_PID=$!
PIDS="$PIDS $RUN_PID"

# Wait until the join is visible and the sink has failed twice (attempt 2 is
# ~1s into the 7s retry sequence).
JOINED=no
for _ in $(seq 1 100); do
  if group_line bps | grep -q 'members=1' && grep -q "attempt 2" "$WORK/run.err" 2>/dev/null; then
    JOINED=yes; break
  fi
  sleep 0.1
done
[ "$JOINED" = "yes" ] || { cat "$WORK/run.err"; fail "1: the run did not join the group and reach its second sink attempt"; }
EPOCH0="$(group_epoch bps)"
[ -n "$EPOCH0" ] || fail "1: the group has no epoch after the join"

# ~4s after the join, well past the 3s liveness window, the third attempt is
# still in its 4s backoff and the batch is still undelivered.
sleep 3.5
[ "$(group_members bps)" = "1" ] || {
  group_line bps; cat "$WORK/run.err"
  fail "1: a live run's group membership was swept while its sink was retrying"
}
[ "$(group_epoch bps)" = "$EPOCH0" ] || {
  group_line bps
  fail "1: the group generation moved during a sink retry with no real membership change"
}
run_line bp-live | grep -q 'state=running' || {
  run_line bp-live; cat "$WORK/run.err"
  fail "1: the run table marked a live, backpressured run offline"
}
[ "$(group_commits bps)" = "0" ] || {
  group_line bps
  fail "1: progress was committed while the batch was still undelivered"
}
pass "1a. during a >3s sink backoff: run still running, group still has its member and same epoch, nothing committed"

# The fourth POST succeeds. The batch must land exactly once and the group
# must commit it, still without an epoch change (no rebalance, no duplicate).
DELIVERED=no
for _ in $(seq 1 150); do
  if [ -f "$WORK/posts.txt" ] && grep -q "one" "$WORK/posts.txt" && grep -q "two" "$WORK/posts.txt"; then
    DELIVERED=yes; break
  fi
  sleep 0.1
done
[ "$DELIVERED" = "yes" ] || { cat "$WORK/run.err"; fail "1: the batch was not delivered after the sink recovered"; }
COMMITTED=no
for _ in $(seq 1 60); do
  [ "$(group_commits bps)" != "0" ] && [ -n "$(group_commits bps)" ] && { COMMITTED=yes; break; }
  sleep 0.1
done
[ "$COMMITTED" = "yes" ] || { group_line bps; fail "1: the delivered batch was not committed by the group"; }
[ "$(group_epoch bps)" = "$EPOCH0" ] || {
  group_line bps
  fail "1: the group rebalanced after the sink recovered"
}
for _ in $(seq 1 30); do
  n="$(grep -o 'one' "$WORK/posts.txt" | wc -l | tr -d ' ')"
  [ "$n" = "1" ] && break
  sleep 0.1
done
[ "$(grep -o 'one' "$WORK/posts.txt" | wc -l | tr -d ' ')" = "1" ] || {
  cat "$WORK/posts.txt"; fail "1: the recovered batch was delivered more than once"
}
stop_run "$RUN_PID" || { cat "$WORK/run.err"; fail "1: the run did not stop on SIGTERM"; }
pass "1b. after recovery the batch is delivered once and committed; the generation never moved"

# ---- 2. counterexample: a really dead member is still swept --------------
cat > "$WORK/spec-dead.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"bp-dead"},
 "spec":{"source":{"type":"group","name":"g-dead","group":"dead"},
  "topic":{"name":"g-dead"},"transforms":[],
  "sink":{"type":"http","url":"http://127.0.0.1:$DEAD_PORT/hook"}}}
JSON
printf 'gone\n' > "$WORK/dead.txt"
"$EXE" produce --topic g-dead --file "$WORK/dead.txt" --remote "$DEAD_LEADER" > /dev/null 2>&1 ||
  fail "2: producing to g-dead failed"
"$EXE" pipeline run --name bp-dead --control "$SC" --spec "$WORK/spec-dead.json" \
  > "$WORK/dead.out" 2> "$WORK/dead.err" &
DEAD_PID=$!
PIDS="$PIDS $DEAD_PID"
JOINED=no
for _ in $(seq 1 100); do
  if group_line dead | grep -q 'members=1' && run_line bp-dead | grep -q 'state=running'; then
    JOINED=yes; break
  fi
  sleep 0.1
done
[ "$JOINED" = "yes" ] || { cat "$WORK/dead.err"; fail "2: the second run never joined its group"; }
kill -9 "$DEAD_PID" 2>/dev/null || true
SWEPT=no
for _ in $(seq 1 80); do
  if group_line dead | grep -q 'members=0'; then SWEPT=yes; break; fi
  sleep 0.1
done
[ "$SWEPT" = "yes" ] || { group_line dead; fail "2: a dead group member was not swept (sweeping must still work)"; }
OFFLINE=no
for _ in $(seq 1 80); do
  if run_line bp-dead | grep -q 'state=offline'; then OFFLINE=yes; break; fi
  sleep 0.1
done
[ "$OFFLINE" = "yes" ] || { run_line bp-dead; fail "2: a dead run was not marked offline"; }
pass "2. counterexample: a kill -9'd member is still swept and its run goes offline"

echo "E2E-P111-BACKPRESSURE-LIVENESS: $PASS passed"
