#!/bin/bash
# E2E-P112-RUNNER-METRICS: the runner's own /metrics + /healthz surface.
#
# The observability gap said "runner 自有 /metrics" was not there: serve/sc/spu
# had the P35 surface, the supervisor that owns the tasks did not. This gate
# checks the supervisor's surface the same way the server gates do:
#
#   1. with --metrics-listen, /metrics exposes gauges over the LIVE runner
#      state (tasks, children, scheduled tasks) and its counters (spawns,
#      restarts, ...); the task NAME never appears (labels stay un-tainted).
#   2. /healthz really reads the task document and reports the checks.
#   3. an unknown path gets a named 404; the surface is only HTTP, not a
#      second command path.
#   4. the counter is live: a task whose child exits 1 (on-failure) restarts,
#      and moonflux_runner_restarts_total grows.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p112.XXXXXX)"
METRICS_PORT="${MOONFLUX_P112_METRICS_PORT:-19931}"
PASS=0
PIDS=""

fail() { echo "E2E-P112-RUNNER-METRICS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P112-RUNNER-METRICS PASS: $*"; PASS=$((PASS + 1)); }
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

wait_port() { # port [tenths]
  local i=0
  while [ "$i" -lt "${2:-100}" ]; do
    lsof -i ":$1" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
metric() { # name -> value (empty when absent)
  curl -s "http://127.0.0.1:$METRICS_PORT/metrics" 2>/dev/null |
    awk -v n="$1" '$1 == n { print $2 }'
}

mkdir -p "$WORK/d"
cat > "$WORK/fake-cli.sh" <<'EOF'
#!/bin/sh
# The supervisor is what is under test here; the child only has to start,
# stay alive long enough to be counted, then leave with a failure so
# on-failure restarts it and the restart counter moves.
sleep 2
exit 1
EOF
chmod +x "$WORK/fake-cli.sh"
printf '{"x":1}\n' > "$WORK/in.jsonl"
cat > "$WORK/task.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"metric-task"},
 "spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},"topic":{"name":"metric-topic"},
  "sink":{"type":"stdout"}}}
EOF
"$EXE" pipeline apply -f "$WORK/task.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "setup: pipeline apply failed"; }

"$EXE" runner --data-dir "$WORK/d" --cli "$WORK/fake-cli.sh" \
  --metrics-listen "127.0.0.1:$METRICS_PORT" > "$WORK/runner.out" 2> "$WORK/runner.err" &
RUNNER_PID=$!
PIDS="$PIDS $RUNNER_PID"

wait_port "$METRICS_PORT" || {
  cat "$WORK/runner.out" "$WORK/runner.err" >&2
  fail "the runner did not open its metrics listener"
}

# The runner's child lives ~2s at a time; poll for a scrape that observes it.
SAW_CHILD=no
for _ in $(seq 1 200); do
  if [ "$(metric moonflux_runner_children)" = "1" ]; then SAW_CHILD=yes; break; fi
  sleep 0.1
done
METRICS="$(curl -s "http://127.0.0.1:$METRICS_PORT/metrics" 2>/dev/null)"
[ "$SAW_CHILD" = "yes" ] || {
  printf '%s\n' "$METRICS"; cat "$WORK/runner.err" >&2
  fail "1: the runner never reported its live child as moonflux_runner_children 1"
}
printf '%s\n' "$METRICS" | grep -q '^moonflux_runner_tasks 1$' ||
  { printf '%s\n' "$METRICS"; fail "1: moonflux_runner_tasks is not the task-set count"; }
printf '%s\n' "$METRICS" | grep -q '^moonflux_runner_scheduled_tasks 0$' ||
  { printf '%s\n' "$METRICS"; fail "1: moonflux_runner_scheduled_tasks is not 0 for an unscheduled task"; }
printf '%s\n' "$METRICS" | grep -q '^moonflux_uptime_ms [0-9][0-9]*$' ||
  { printf '%s\n' "$METRICS"; fail "1: moonflux_uptime_ms is missing"; }
printf '%s\n' "$METRICS" | grep -q '^moonflux_runner_spawns_total [0-9][0-9]*$' ||
  { printf '%s\n' "$METRICS"; fail "1: the spawn counter is missing"; }
if printf '%s\n' "$METRICS" | grep -q 'metric-task'; then
  printf '%s\n' "$METRICS"
  fail "1: a user-supplied task name leaked into the metrics output (labels must stay un-tainted)"
fi
pass "1. /metrics reports live runner gauges and counters; no task name leaked"

# /healthz: a real read of the task document plus the runner's liveness.
CODE="$(curl -s -o "$WORK/health.json" -w '%{http_code}' \
  "http://127.0.0.1:$METRICS_PORT/healthz" 2>/dev/null)"
[ "$CODE" = "200" ] || { cat "$WORK/health.json" >&2; fail "2: /healthz did not answer 200 (got $CODE)"; }
grep -q '"status":"ok"' "$WORK/health.json" || { cat "$WORK/health.json"; fail "2: /healthz status is not ok"; }
for check in '"task_set":"ok"' '"not_stopping":"ok"' '"metrics":"ok"'; do
  grep -q "$check" "$WORK/health.json" || { cat "$WORK/health.json"; fail "2: /healthz is missing $check"; }
done
pass "2. /healthz reads the task document and answers all checks ok"

# Unknown path is a named 404, not a second command surface.
CODE="$(curl -s -o "$WORK/nope.txt" -w '%{http_code}' \
  "http://127.0.0.1:$METRICS_PORT/nope" 2>/dev/null)"
[ "$CODE" = "404" ] || { cat "$WORK/nope.txt" >&2; fail "3: an unknown path answered $CODE, not 404"; }
grep -q 'serves /metrics and /healthz only' "$WORK/nope.txt" ||
  { cat "$WORK/nope.txt"; fail "3: the 404 does not say what this port serves"; }
pass "3. an unknown path is a named 404"

# The restart counter moves when a child exits 1 and on-failure restarts it.
RESTARTED=no
for _ in $(seq 1 250); do
  v="$(metric moonflux_runner_restarts_total)"
  case "$v" in
    ''|0) ;;
    *[!0-9]*) ;;
    *) if [ "$v" -ge 1 ] 2>/dev/null; then RESTARTED=yes; break; fi ;;
  esac
  sleep 0.1
done
[ "$RESTARTED" = "yes" ] || {
  curl -s "http://127.0.0.1:$METRICS_PORT/metrics" >&2
  cat "$WORK/runner.err" >&2
  fail "4: moonflux_runner_restarts_total did not grow after an on-failure restart"
}
pass "4. the restart counter moves when an exiting child is restarted on failure"

echo "E2E-P112-RUNNER-METRICS: $PASS passed"
