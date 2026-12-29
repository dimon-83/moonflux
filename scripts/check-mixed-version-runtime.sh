#!/bin/bash
# Probe (needs an older build, so not in gates.sh): mixed-version CONSUMER
# GROUP protocol, RUN registration and task-set apply. Two directions:
#
#   1. NEW sc + NEW spu, driven by the OLD CLI   (old client -> new servers)
#   2. OLD sc + OLD spu, driven by the NEW CLI   (new client -> old servers)
#
# Each scenario verifies:
#   - a group-source `pipeline run --control` joins, reads the topic, delivers
#     both records to stdout, and is visible in `run list` (state running);
#   - `group list` shows the member and at least one committed offset;
#   - `pipeline apply --remote` publishes a task set and `pipeline list --remote`
#     reads it back.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OLD="${1:?usage: scripts/check-mixed-version-runtime.sh <old-cli> [new-cli]}"
NEW="${2:-$ROOT/_build/native/debug/build/apps/cli/cli.exe}"
[ -x "$OLD" ] || { echo "old cli not executable: $OLD" >&2; exit 2; }
[ -x "$NEW" ] || { echo "new cli not executable: $NEW" >&2; exit 2; }

W="$(mktemp -d /tmp/mf-mixedrt.XXXXXX)"
SC_PORT=19881; NODE_PORT=19882
SC="127.0.0.1:$SC_PORT"
PIDS=""
PASS=0
fail() { echo "MIXED-RUNTIME FAIL: $*" >&2; exit 1; }
pass() { echo "MIXED-RUNTIME PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null; wait "$p" 2>/dev/null; done
  GATE_REAP_TARGET="$W" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$W"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
wait_log() {
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_port() {
  local i=0
  while [ "$i" -lt "${2:-100}" ]; do
    lsof -i ":$1" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
ports_free() {
  local i=0
  while [ "$i" -lt 80 ]; do
    if ! lsof -i ":$SC_PORT" -sTCP:LISTEN > /dev/null 2>&1 &&
      ! lsof -i ":$NODE_PORT" -sTCP:LISTEN > /dev/null 2>&1; then
      return 0
    fi
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
stop_cluster() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null; done
  for p in $PIDS; do wait "$p" 2>/dev/null || true; done
  PIDS=""
  ports_free || fail "cluster processes did not release their ports"
}

run_scenario() { # name sc-binary spu-binary cli-binary
  local name="$1" scbin="$2" spubin="$3" cli="$4"
  local D="$W/$name"
  mkdir -p "$D/sc" "$D/node"
  echo "--- $name"
  "$scbin" sc --listen "$SC" --data-dir "$D/sc" > "$D/sc.log" 2>&1 & PIDS="$PIDS $!"
  wait_log "$D/sc.log" "moonflux sc listening" || { cat "$D/sc.log"; fail "$name: sc did not start"; }
  "$spubin" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$D/node" \
    --sc "$SC" > "$D/node.log" 2>&1 & PIDS="$PIDS $!"
  wait_port "$NODE_PORT" || { cat "$D/node.log"; fail "$name: node did not start"; }
  local nodes=""
  for _ in $(seq 1 100); do
    nodes="$("$cli" cluster nodes --remote "$SC" 2>/dev/null || true)"
    case "$nodes" in *n1*) break ;; esac
    sleep 0.25
  done
  case "$nodes" in
    *n1*) ;;
    *) echo "$nodes" >&2; cat "$D/node.log" >&2; fail "$name: node n1 never registered" ;;
  esac

  "$cli" topic create --name gin --partitions 1 --replication-factor 1 \
    --remote "$SC" > "$D/create.out" 2>&1 ||
    { cat "$D/create.out" >&2; fail "$name: topic create failed"; }
  local leader=""
  for _ in $(seq 1 100); do
    leader="$("$cli" cluster leader --topic gin --remote "$SC" 2>/dev/null || true)"
    [ -n "$leader" ] && break
    sleep 0.25
  done
  [ -n "$leader" ] || { cat "$D/sc.log" >&2; fail "$name: no leader for gin"; }
  printf 'rt-one\nrt-two\n' > "$D/in.txt"
  "$cli" produce --topic gin --file "$D/in.txt" --remote "$leader" > "$D/produce.out" 2>&1 ||
    { cat "$D/produce.out" >&2; fail "$name: produce failed"; }

  cat > "$D/group.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"grp-live"},
 "spec":{"source":{"type":"group","name":"gin","group":"grp"},
  "topic":{"name":"gin"},"transforms":[],"sink":{"type":"stdout"}}}
JSON
  "$cli" pipeline run --name grp-live --control "$SC" --spec "$D/group.json" \
    > "$D/run.out" 2> "$D/run.err" & RUN_PID=$!; PIDS="$PIDS $RUN_PID"
  local delivered=no
  for _ in $(seq 1 150); do
    if grep -q "rt-one" "$D/run.out" 2>/dev/null && grep -q "rt-two" "$D/run.out" 2>/dev/null; then
      delivered=yes; break
    fi
    sleep 0.1
  done
  [ "$delivered" = "yes" ] || { cat "$D/run.out" "$D/run.err" >&2; fail "$name: the group-source run did not deliver both records"; }

  local runs=""
  for _ in $(seq 1 100); do
    runs="$("$cli" run list --remote "$SC" 2>/dev/null || true)"
    case "$runs" in *"task=grp-live"*state=running*) break ;; esac
    sleep 0.1
  done
  case "$runs" in
    *"task=grp-live"*state=running*) ;;
    *) echo "$runs" >&2; cat "$D/run.err" >&2; fail "$name: the run did not appear as running in run list" ;;
  esac

  local g=""
  for _ in $(seq 1 100); do
    g="$("$cli" group list --remote "$SC" 2>/dev/null | awk '$1 == "grp"')"
    case "$g" in *"members=1"*commits=[1-9]*) break ;; esac
    sleep 0.1
  done
  case "$g" in
    *"members=1"*commits=[1-9]*) ;;
    *) echo "group list: $g" >&2; cat "$D/run.err" >&2; fail "$name: group grp did not show one member with a commit"; ;;
  esac

  # Stop the run gracefully, then exercise the task-set apply/list surface.
  kill -TERM "$RUN_PID" 2>/dev/null || true
  wait "$RUN_PID" 2>/dev/null || true
  sleep 0.3
  cat > "$D/task.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"mixed-task"},
 "spec":{"source":{"type":"file","path":"$D/in.txt"},"topic":{"name":"mixed-task-topic"},
  "transforms":[],"sink":{"type":"stdout"}}}
JSON
  "$cli" pipeline apply -f "$D/task.json" --remote "$SC" > "$D/apply.out" 2>&1 ||
    { cat "$D/apply.out" >&2; fail "$name: pipeline apply --remote failed"; }
  "$cli" pipeline list --remote "$SC" > "$D/list.out" 2>&1 ||
    { cat "$D/list.out" >&2; fail "$name: pipeline list --remote failed"; }
  grep -q "mixed-task" "$D/list.out" ||
    { cat "$D/list.out" >&2; fail "$name: pipeline list lacks the applied task"; }

  stop_cluster
  pass "$name: group source delivered, run registered, group committed, task set applied and listed"
}

run_scenario "new-sc+new-spu/old-cli" "$NEW" "$NEW" "$OLD"
run_scenario "old-sc+old-spu/new-cli" "$OLD" "$OLD" "$NEW"

echo "MIXED-RUNTIME DONE $PASS scenario(s)"
