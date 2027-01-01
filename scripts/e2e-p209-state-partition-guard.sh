#!/bin/bash
# E2E-P209-STATE-PARTITION-GUARD: growing a state topic's partition count in
# place is refused on both hosts, because the partition count is part of the
# key layout (FNV-1a % P). Old rows stay in old partitions while new writes
# hash to the new layout; a restart could resurrect stale values. The refusal
# names the task and the offline migration path; ordinary topics still grow.
#
#   1. standalone serve: a task in the local task set owns the state topic;
#      `topic alter` on it is refused, the declaration stays unchanged, and a
#      non-state data topic still grows.
#   2. control plane: the same for the cluster task-set document.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p209.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P209-STATE-PARTITION-GUARD FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P209-STATE-PARTITION-GUARD PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_log() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
parse_port() { grep -F "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1; }

# Writes a spec whose state topic is <prefix>-state and data topic <prefix>-data.
write_spec() { # path prefix
  cat > "$1" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "$2"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "$2-data"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "k"}},
      {"type": "builtin", "operator": "std.counter@1.0.0", "config": {}}
    ],
    "state": {"topic": "$2-state"},
    "sink": {"type": "stdout"}
  }
}
JSON
  printf '{"k":"a"}\n' > "$WORK/in.jsonl"
}

expect_guard_refusal() { # label topic task remote output
  local label="$1" topic="$2" task="$3" remote="$4" out="$5"
  if "$EXE" topic alter --name "$topic" --partitions 2 --remote "$remote" > "$out" 2>&1; then
    cat "$out" >&2
    fail "$label: state topic $topic was grown in place"
  fi
  grep -qF "state topic '$topic'" "$out" ||
    { cat "$out" >&2; fail "$label: refusal did not name the state topic"; }
  grep -qF "used by task '$task'" "$out" ||
    { cat "$out" >&2; fail "$label: refusal did not name the owning task"; }
  grep -qF "state migrate" "$out" ||
    { cat "$out" >&2; fail "$label: refusal did not point at offline state migration"; }
  "$EXE" topic list --remote "$remote" > "$out.list" 2>&1 ||
    { cat "$out.list" >&2; fail "$label: topic list failed"; }
  grep -F "$topic" "$out.list" | grep -q "partitions=1" ||
    { cat "$out.list" >&2; fail "$label: refusal still changed the declaration"; }
}

expect_plain_growth() { # label topic remote
  local label="$1" topic="$2" remote="$3"
  "$EXE" topic alter --name "$topic" --partitions 2 --remote "$remote" > "$WORK/plain.out" 2>&1 ||
    { cat "$WORK/plain.out" >&2; fail "$label: ordinary topic $topic was refused"; }
  grep -qF "now has 2 partition(s)" "$WORK/plain.out" ||
    { cat "$WORK/plain.out" >&2; fail "$label: ordinary topic did not grow"; }
}

# ---- 1. standalone serve ---------------------------------------------------
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
wait_log "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log"; fail "1: serve did not start"; }
SERVE="127.0.0.1:$(parse_port "$WORK/serve.log" 'moonflux serve listening')"
write_spec "$WORK/serve-spec.json" guard-local
"$EXE" topic create --name guard-local-state --partitions 1 --replication-factor 1 \
  --remote "$SERVE" > "$WORK/serve-create-state.out" 2>&1 ||
  { cat "$WORK/serve-create-state.out"; fail "1: state topic create failed"; }
"$EXE" topic create --name guard-local-data --partitions 1 --replication-factor 1 \
  --remote "$SERVE" > "$WORK/serve-create-data.out" 2>&1 ||
  { cat "$WORK/serve-create-data.out"; fail "1: data topic create failed"; }
"$EXE" pipeline apply -f "$WORK/serve-spec.json" --data-dir "$WORK/serve" \
  > "$WORK/serve-apply.out" 2>&1 ||
  { cat "$WORK/serve-apply.out"; fail "1: local pipeline apply failed"; }

expect_guard_refusal "1" "guard-local-state" "guard-local" "$SERVE" "$WORK/serve-refuse.out"
expect_plain_growth "1" "guard-local-data" "$SERVE"
pass "1. standalone serve refuses growing a state topic, names the task/migration, and still grows an ordinary topic"

# ---- 2. control plane ------------------------------------------------------
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
PIDS="$PIDS $!"
wait_log "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "2: sc did not start"; }
SC="127.0.0.1:$(parse_port "$WORK/sc.log" 'moonflux sc listening')"
write_spec "$WORK/sc-spec.json" guard-sc
"$EXE" topic create --name guard-sc-state --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/sc-create-state.out" 2>&1 ||
  { cat "$WORK/sc-create-state.out"; fail "2: state topic create failed"; }
"$EXE" topic create --name guard-sc-data --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/sc-create-data.out" 2>&1 ||
  { cat "$WORK/sc-create-data.out"; fail "2: data topic create failed"; }
"$EXE" pipeline apply -f "$WORK/sc-spec.json" --remote "$SC" \
  > "$WORK/sc-apply.out" 2>&1 ||
  { cat "$WORK/sc-apply.out"; fail "2: remote pipeline apply failed"; }

expect_guard_refusal "2" "guard-sc-state" "guard-sc" "$SC" "$WORK/sc-refuse.out"
expect_plain_growth "2" "guard-sc-data" "$SC"
pass "2. control plane refuses growing a state topic from the cluster task set, and still grows an ordinary topic"

echo "E2E-P209-STATE-PARTITION-GUARD: $PASS/2 passed"
