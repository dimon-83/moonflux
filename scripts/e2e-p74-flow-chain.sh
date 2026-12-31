#!/bin/bash
# E2E-P74-FLOW-CHAIN: rule orchestration through result topics.
# Flow A (file source) writes chain.alerts; Flow B uses chain.alerts as its
# primary `topic` source and writes chain.alerts2. This is the FlowSpec way to
# chain a rule's result into another rule without an in-memory DAG.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p74.XXXXXX)"
PASS=0
PID=""

fail() { echo "E2E-P74-FLOW-CHAIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P74-FLOW-CHAIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { [ -n "$PID" ] && kill "$PID" 2>/dev/null || true; rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
cat > "$WORK/in.jsonl" <<'EOF'
{"point":"p","value":25,"ts":0}
{"point":"p","value":30,"ts":1000}
EOF

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
alert = {"key": "alertId", "fields": {
    "alertId": {"type": "string"}, "type": {"type": "string"}, "point": {"type": "string"},
    "status": {"type": "string"}, "value": {"type": "float"}, "threshold": {"type": "float"},
    "count": {"type": "int"}, "firstAt": {"type": "datetime"}, "lastAt": {"type": "datetime"},
}}

def flow(fid, source, schema_name, schema, event_field, time_format, result_name, result_topic, count):
    return {
        "version": 1, "id": fid, "mode": "stream",
        "schemas": {"Source": schema, "Alert": alert},
        "sources": {"samples": {"connector": source, "schema": schema_name,
                                "key": ["point"], "eventTime": event_field, "timeFormat": time_format}},
        "rules": {"r": {"kind": "consecutive", "input": "samples",
                        "condition": {"field": "value", "op": "gt", "value": 20},
                        "by": ["point"], "bucket": 1000, "count": count, "gap": "break", "late": "reject",
                        "emits": {"firing": {"event": "FIRING_" + fid, "status": "FIRING", "schema": "Alert"},
                                  "resolved": {"event": "RESOLVED_" + fid, "status": "RESOLVED", "schema": "Alert"}}}},
        "steps": [{"id": result_name, "rule": "r"}],
        "results": {result_name: {"schema": "Alert", "key": "alertId",
                                  "store": [{"type": "topic", "name": result_topic}]}},
        "execution": {"state": {"topic": fid + ".state"}},
    }

a = flow("chain-a", {"type": "file", "path": w + "/in.jsonl"}, "Source",
         {"fields": {"point": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
         "ts", "epoch_ms", "alerts", "chain.alerts", 2)
b = flow("chain-b", {"type": "topic", "name": "chain.alerts", "from": "beginning"}, "Source",
         {"fields": {"alertId": {"type": "string"}, "point": {"type": "string"}, "value": {"type": "float"},
                     "firstAt": {"type": "datetime"}, "lastAt": {"type": "datetime"}}},
         "firstAt", "iso8601", "alerts2", "chain.alerts2", 1)
json.dump(a, open(w + "/a.json", "w"), indent=2)
json.dump(b, open(w + "/b.json", "w"), indent=2)
bad = json.loads(json.dumps(b))
bad["sources"]["samples"]["connector"]["name"] = "Bad Name"
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

# ---- 1. plan chain-b: topic source keeps the upstream result topic as data topic ----
PLAN="$("$EXE" flow plan --file "$WORK/b.json" 2>&1)" || fail "1: flow plan failed: $PLAN"
echo "$PLAN" | grep -q 'source      {"type":"topic","name":"chain.alerts"' ||
  { echo "$PLAN" >&2; fail "1: plan does not show the topic source"; }
echo "$PLAN" | grep -q 'topic chain.alerts' || fail "1: data topic is not the source topic name"
pass "1. flow plan accepts a topic source and uses its name as the data topic"

# ---- 2. run flow A then flow B; B consumes A's result topic ----
"$EXE" flow apply --file "$WORK/a.json" --data-dir "$WORK/d" > "$WORK/apply-a.out" 2>&1 ||
  { cat "$WORK/apply-a.out" >&2; fail "2: apply A failed"; }
"$EXE" flow run --name chain-a --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run-a.log" 2>&1 ||
  { tail -10 "$WORK/run-a.log" >&2; fail "2: run A failed"; }
"$EXE" flow apply --file "$WORK/b.json" --data-dir "$WORK/d" > "$WORK/apply-b.out" 2>&1 ||
  { cat "$WORK/apply-b.out" >&2; fail "2: apply B failed"; }
"$EXE" flow run --name chain-b --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run-b.log" 2>&1 &
PID=$!
i=0
OUT=""
while [ "$i" -lt 60 ]; do
  OUT="$("$EXE" consume --topic chain.alerts2 --data-dir "$WORK/d" --from 0 2>/dev/null || true)"
  [ -n "$OUT" ] && break
  sleep 0.1
  i=$((i + 1))
done
if [ -z "$OUT" ]; then
  kill "$PID" 2>/dev/null || true
  tail -10 "$WORK/run-b.log" >&2
  fail "2: chain-b did not write chain.alerts2"
fi
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
printf '%s\n' "$OUT" | python3 -c '
import json, sys
rows = [l.rstrip("\n").split("\t") for l in sys.stdin if l.strip()]
assert len(rows) == 1, rows
a = json.loads(rows[0][3])
assert a["status"] == "FIRING" and a["type"] == "FIRING_chain-b", a
assert a["point"] == "p" and a["value"] == 30 and a["count"] == 1, a
' || fail "2: chained alert is wrong"
pass "2. flow B consumed chain.alerts (flow A's result) and emitted FIRING_chain-b to chain.alerts2"

# ---- 3. invalid topic connector name is rejected at plan ----
if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "3: invalid topic name was accepted"
fi
grep -q "topic name must be" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: invalid topic name refusal lacks its reason"; }
pass "3. an invalid topic connector name is rejected at plan time"

echo "E2E-P74-FLOW-CHAIN: $PASS passed"
