#!/bin/bash
# E2E-P83-GROUP-EXTRA-JOIN: a group extra source as join right input.
# Primary source is a local file; the right side is a cluster topic read as a
# group member (commit carried by the group heartbeat, not by a state cursor).
#
#   1. join matches the file left row with the group-read cluster right row;
#      after a clean stop the group has committed offset 1 and no members.
#   2. a re-run reads only the newly produced right row (the group's committed
#      offset, not from=beginning, decides the start), and the persisted join
#      state still carries the left side.
#   3. a group extra source without a control plane is refused by name.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p78.XXXXXX)"
SC_PORT="${MOONFLUX_P78_SC_PORT:-19981}"
METRICS_PORT="${MOONFLUX_P78_METRICS_PORT:-19982}"
NODE_PORT="${MOONFLUX_P78_NODE_PORT:-19983}"
PASS=0
RUN_PID=""

fail() { echo "E2E-P83-GROUP-EXTRA-JOIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P83-GROUP-EXTRA-JOIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$WORK" ] && { GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh"; sleep 0.2; rm -rf "$WORK"; }
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_listen() {
  local port="$1" i=0
  while [ "$i" -lt 80 ]; do
    lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
SC="127.0.0.1:$SC_PORT"
stop_run() {
  kill -TERM "$1" 2>/dev/null
  local i=0
  while [ "$i" -lt 120 ] && kill -0 "$1" 2>/dev/null; do sleep 0.1; i=$((i + 1)); done
  kill -0 "$1" 2>/dev/null && { kill -9 "$1" 2>/dev/null; return 1; }
  return 0
}
wait_out() { # $1 file, $2 pattern
  local i=0
  while [ "$i" -lt 120 ]; do
    grep -q "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}

"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" --metrics-listen "127.0.0.1:$METRICS_PORT" \
  > "$WORK/sc.log" 2>&1 &
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "control plane did not start"; }
"$EXE" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$WORK/n1" --sc "$SC" \
  > "$WORK/n1.log" 2>&1 &
wait_listen "$NODE_PORT" || { cat "$WORK/n1.log"; fail "data node did not start"; }
sleep 2
"$EXE" topic create --name p78-right --partitions 1 --replication-factor 1 --remote "$SC" \
  > /dev/null 2>&1 || { cat "$WORK/sc.log" >&2; fail "could not declare p78-right"; }
sleep 1
LEADER="$("$EXE" cluster leader --topic p78-right --remote "$SC" 2>/dev/null)"
[ -n "$LEADER" ] || fail "p78-right has no host"

cat > "$WORK/left.jsonl" <<'EOF'
{"id":"a","ts":0}
EOF
printf '{"id":"a","ts":500}\n' > "$WORK/right1.jsonl"
"$EXE" produce --topic p78-right --file "$WORK/right1.jsonl" --remote "$LEADER" > /dev/null 2>&1 ||
  fail "produce right1 failed"

cat > "$WORK/spec.json" <<'JSON'
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p78"},
  "spec": {
    "source": {"type": "file", "path": "PLACEHOLDER"},
    "sources": {"rights": {"type": "group", "name": "p78-right", "group": "p78-join"}},
    "topic": {"name": "p78-in"},
    "state": {"topic": "p78-state"},
    "transforms": [
      {"type": "join", "right": "rights", "how": "inner",
       "on": "left.payload.id == right.payload.id", "window_ms": 1000,
       "left_key": "payload.id", "right_key": "payload.id",
       "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
      {"type": "mbel-record", "project": {"l": "payload.left.ts", "r": "payload.right.ts"}}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
p = w + "/spec.json"
f = json.load(open(p))
f["spec"]["source"]["path"] = w + "/left.jsonl"
json.dump(f, open(p, "w"), indent=2)
PY

# ---- 1. group extra source participates in the join ----
"$EXE" pipeline run --data-dir "$WORK/d" --control "$SC" --spec "$WORK/spec.json" \
  > "$WORK/out1.txt" 2> "$WORK/err1.txt" &
RUN_PID=$!
wait_out "$WORK/out1.txt" '{"l":0,"r":500}' ||
  { tail -15 "$WORK/err1.txt" >&2; fail "1: group extra join did not match"; }
sleep 1.2
stop_run "$RUN_PID" || { cat "$WORK/err1.txt" >&2; fail "1: run did not stop"; }
RUN_PID=""
DESC="$("$EXE" group describe --name p78-join --remote "$SC" 2>/dev/null || true)"
echo "$DESC" | grep -q 'committed=1' ||
  { echo "$DESC" >&2; fail "1: group committed offset is not 1"; }
if echo "$DESC" | grep -q '^  member'; then
  echo "$DESC" >&2; fail "1: group still has a member after a clean stop"
fi
pass "1. group extra source joined to the file left row; stop committed offset 1 and left the group"

# ---- 2. restart reads only the new right row from the group's committed offset ----
cat > "$WORK/left.jsonl" <<'EOF'
{"id":"a","ts":3000}
EOF
printf '{"id":"a","ts":3200}\n' > "$WORK/right2.jsonl"
"$EXE" produce --topic p78-right --file "$WORK/right2.jsonl" --remote "$LEADER" > /dev/null 2>&1 ||
  fail "produce right2 failed"
"$EXE" pipeline run --data-dir "$WORK/d" --control "$SC" --spec "$WORK/spec.json" \
  > "$WORK/out2.txt" 2> "$WORK/err2.txt" &
RUN_PID=$!
wait_out "$WORK/out2.txt" '{"l":3000,"r":3200}' ||
  { tail -15 "$WORK/err2.txt" >&2; fail "2: restart did not match the new right row"; }
sleep 1.2
stop_run "$RUN_PID" || { cat "$WORK/err2.txt" >&2; fail "2: second run did not stop"; }
RUN_PID=""
python3 - "$WORK/out2.txt" <<'PY' || fail "2: restart replayed an old right row or missed the new match"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"l": 3000, "r": 3200}], rows
PY
pass "2. restart resumed at the group committed offset: only {l:3000,r:3200}"

# ---- 3. no control plane -> named refusal ----
if "$EXE" pipeline run --data-dir "$WORK/local" --spec "$WORK/spec.json" \
  > "$WORK/bad.out" 2> "$WORK/bad.err"; then
  fail "3: group extra source without a control plane accepted"
fi
grep -q "needs a coordinator" "$WORK/bad.err" ||
  { cat "$WORK/bad.err" >&2; fail "3: refusal does not name the missing coordinator"; }
pass "3. a group extra source without a control plane is refused by name"

echo "E2E-P83-GROUP-EXTRA-JOIN: $PASS passed"
