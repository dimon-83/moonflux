#!/bin/bash
# E2E-P88-FLOW-GROUP-SOURCE: FlowSpec group connector + flow run --control.
#   1. flow plan accepts a group connector and uses its topic as data topic.
#   2. flow run --control passes the control plane to its compute child; the
#      group primary reads the cluster topic while state/result topic are local,
#      and the aggregate rule writes a local result topic.
#   3. flow run without --control refuses a group-source flow before spawning.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p88.XXXXXX)"
SC_PORT="${MOONFLUX_P88_SC_PORT:-20984}"
METRICS_PORT="${MOONFLUX_P88_METRICS_PORT:-20985}"
NODE_PORT="${MOONFLUX_P88_NODE_PORT:-20986}"
PASS=0
FLOW_PID=""

fail() { echo "E2E-P88-FLOW-GROUP-SOURCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P88-FLOW-GROUP-SOURCE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$FLOW_PID" ] && { kill -9 "$FLOW_PID" 2>/dev/null || true; }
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
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" --metrics-listen "127.0.0.1:$METRICS_PORT" \
  > "$WORK/sc.log" 2>&1 &
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "control plane did not start"; }
"$EXE" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$WORK/n1" --sc "$SC" \
  > "$WORK/n1.log" 2>&1 &
wait_listen "$NODE_PORT" || { cat "$WORK/n1.log"; fail "data node did not start"; }
sleep 2
"$EXE" topic create --name p88-in --partitions 1 --replication-factor 1 --remote "$SC" \
  > /dev/null 2>&1 || { cat "$WORK/sc.log" >&2; fail "could not declare p88-in"; }
sleep 1
LEADER="$("$EXE" cluster leader --topic p88-in --remote "$SC" 2>/dev/null)"
[ -n "$LEADER" ] || fail "p88-in has no host"
cat > "$WORK/in.jsonl" <<'EOF'
{"id":"a","value":10,"ts":0}
{"id":"a","value":30,"ts":500}
{"id":"a","value":50,"ts":1000}
EOF
"$EXE" produce --topic p88-in --file "$WORK/in.jsonl" --remote "$LEADER" > /dev/null 2>&1 ||
  fail "produce p88-in failed"

cat > "$WORK/flow.json" <<JSON
{
  "version": 1, "id": "p88-flow", "mode": "stream",
  "schemas": {
    "Sample": {"fields": {"id": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
    "Stats": {"key": "group", "fields": {
      "window_start": {"type": "datetime"}, "window_end": {"type": "datetime"},
      "group": {"type": "string"}, "cnt": {"type": "int"}, "avg": {"type": "float"}}}
  },
  "sources": {
    "events": {"connector": {"type": "group", "name": "p88-in", "group": "p88-grp"},
               "schema": "Sample", "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"}
  },
  "rules": {
    "agg": {"kind": "aggregate", "input": "events",
            "window": {"type": "tumbling", "ms": 1000},
            "aggregates": [{"op": "count", "as": "cnt"}, {"op": "avg", "field": "value", "as": "avg"}],
            "emits": {"schema": "Stats"}}
  },
  "steps": [{"id": "stats", "rule": "agg"}],
  "results": {"stats": {"schema": "Stats", "key": "group",
                           "store": [{"type": "topic", "name": "p88-stats"}]}},
  "execution": {"state": {"topic": "p88-state"}}
}
JSON

# ---- 1. plan accepts group and uses its topic as data topic ----
"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "1: flow plan rejected group connector"; }
grep -q '"type":"group"' "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: plan lacks group source"; }
grep -q 'topic p88-in' "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: data topic is not the group topic"; }
pass "1. flow plan accepts the group connector and data topic equals the group topic"

# ---- 2. flow run without --control refuses before spawning ----
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
if "$EXE" flow run --name p88-flow --data-dir "$WORK/d" --cli "$EXE" > "$WORK/nocontrol.out" 2>&1; then
  fail "2: group-source flow accepted without --control"
fi
grep -q "uses a group source" "$WORK/nocontrol.out" ||
  { cat "$WORK/nocontrol.out" >&2; fail "2: refusal does not name the group source"; }
grep -q -- "--control" "$WORK/nocontrol.out" ||
  { cat "$WORK/nocontrol.out" >&2; fail "2: refusal does not mention --control"; }
pass "2. flow run refuses a group-source flow without --control before spawning"

# ---- 3. flow run --control reads the cluster group topic into local result ----
"$EXE" flow run --name p88-flow --data-dir "$WORK/d" --control "$SC" --cli "$EXE" \
  > "$WORK/run.out" 2> "$WORK/run.err" &
FLOW_PID=$!
OUT=""
for i in $(seq 1 160); do
  OUT="$("$EXE" consume --topic p88-stats --data-dir "$WORK/d" --from 0 2>/dev/null || true)"
  [ -n "$OUT" ] && break
  sleep 0.1
done
if [ -z "$OUT" ]; then
  tail -20 "$WORK/run.err" >&2
  for f in "$WORK"/d/logs/*.stderr; do [ -f "$f" ] && { echo "--- $f" >&2; cat "$f" >&2; }; done
  fail "3: group-source flow produced no result"
fi
kill -TERM "$FLOW_PID" 2>/dev/null || true
wait "$FLOW_PID" 2>/dev/null || true
FLOW_PID=""
printf '%s\n' "$OUT" > "$WORK/stats.out"
python3 - "$WORK/stats.out" <<'PY' || fail "3: aggregate result is wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
r = json.loads(rows[0][3])
assert r["group"] == "a" and r["window_start"] == 0 and r["window_end"] == 1000, r
assert r["cnt"] == 2 and r["avg"] == 20, r
PY
pass "3. flow run --control read the cluster group topic and wrote the local aggregate result (count 2, avg 20)"

echo "E2E-P88-FLOW-GROUP-SOURCE: $PASS passed"
