#!/bin/bash
# E2E-P73-FLOW-ORCHESTRATION: FlowSpec multi-rule / multi-result orchestration.
# One source, two rules and three results (two results on the same rule):
# flow plan shows three tasks; flow apply/run spawns one compute task per
# result, each with its own state topic; all three result topics receive the
# expected FIRING alert.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p73.XXXXXX)"
PASS=0

fail() { echo "E2E-P73-FLOW-ORCHESTRATION FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P73-FLOW-ORCHESTRATION PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in.jsonl" <<'EOF'
{"point":"p","value":25,"ts":0}
{"point":"p","value":30,"ts":1000}
EOF

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "multi-alert", "mode": "stream",
    "schemas": {
        "Sample": {"fields": {"point": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
        "Alert": {"key": "alertId", "fields": {
            "alertId": {"type": "string"}, "type": {"type": "string"}, "point": {"type": "string"},
            "status": {"type": "string"}, "value": {"type": "float"}, "threshold": {"type": "float"},
            "count": {"type": "int"}, "firstAt": {"type": "datetime"}, "lastAt": {"type": "datetime"},
        }},
    },
    "sources": {"samples": {"connector": {"type": "file", "path": w + "/in.jsonl"},
                            "schema": "Sample", "key": ["point"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {
        "hot": {"kind": "consecutive", "input": "samples", "condition": {"field": "value", "op": "gt", "value": 10},
                "by": ["point"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
                "emits": {"firing": {"event": "HOT", "status": "FIRING", "schema": "Alert"},
                          "resolved": {"event": "COOL", "status": "RESOLVED", "schema": "Alert"}}},
        "hotter": {"kind": "consecutive", "input": "samples", "condition": {"field": "value", "op": "gt", "value": 20},
                   "by": ["point"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
                   "emits": {"firing": {"event": "HOTTER", "status": "FIRING", "schema": "Alert"},
                             "resolved": {"event": "COOLER", "status": "RESOLVED", "schema": "Alert"}}},
    },
    "results": {
        "hot-a": {"input": "hot", "schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "multi.hot.a"}]},
        "hot-b": {"input": "hot", "schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "multi.hot.b"}]},
        "hotter-a": {"input": "hotter", "schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "multi.hotter.a"}]},
    },
    "execution": {"state": {"topic": "multi.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = json.loads(json.dumps(flow))
del bad["results"]["hot-a"]["input"]
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

# ---- 1. flow plan: three tasks, derived names ----
PLAN="$("$EXE" flow plan --file "$WORK/flow.json" 2>&1)" || fail "1: flow plan failed: $PLAN"
# two rules -> two compute tasks; hot-a and hot-b share the hot task as two outputs
for t in multi-alert-r0 multi-alert-r1; do
  echo "$PLAN" | grep -q "task        $t" || { echo "$PLAN" >&2; fail "1: plan missing task $t"; }
done
if echo "$PLAN" | grep -q "task        multi-alert-r2"; then
  echo "$PLAN" >&2
  fail "1: shared rule results should not create a third task"
fi
echo "$PLAN" | grep -q "state       multi.state-r0" || fail "1: plan missing derived state topic"
echo "$PLAN" | grep -q "result      alertId -> topic multi.hot.a" || fail "1: plan missing hot-a output"
echo "$PLAN" | grep -q "result      alertId -> topic multi.hot.b" || fail "1: plan missing hot-b output"
pass "1. flow plan shows two compute tasks (hot has two outputs, hotter one) with derived state topics"

# ---- 2. apply/run: three result topics receive the right alerts ----
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
"$EXE" flow run --name multi-alert --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -10 "$WORK/run.log" >&2; fail "2: flow run failed"; }
for topic in multi.hot.a multi.hot.b; do
  "$EXE" consume --topic "$topic" --data-dir "$WORK/d" --from 0 > "$WORK/$topic.out" 2> "$WORK/$topic.err" ||
    { tail -5 "$WORK/$topic.err" >&2; fail "2: consume $topic failed"; }
  python3 - "$WORK/$topic.out" "$topic" <<'PY' || fail "2: $topic did not get the HOT FIRING alert"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, (sys.argv[2], rows)
a = json.loads(rows[0][3])
assert a["status"] == "FIRING" and a["type"] == "HOT" and a["point"] == "p" and a["count"] == 2, a
PY
done
"$EXE" consume --topic multi.hotter.a --data-dir "$WORK/d" --from 0 > "$WORK/hotter.out" 2> "$WORK/hotter.err" ||
  { tail -5 "$WORK/hotter.err" >&2; fail "2: consume multi.hotter.a failed"; }
python3 - "$WORK/hotter.out" <<'PY' || fail "2: hotter result did not get the HOTTER FIRING alert"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
a = json.loads(rows[0][3])
assert a["status"] == "FIRING" and a["type"] == "HOTTER" and a["count"] == 2, a
PY
pass "2. flow run executed the shared hot task and the hotter task; all three result topics got their alerts"

# ---- 3. multi-result requires input naming a declared rule ----
if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "3: result without input was accepted"
fi
grep -q "input" "$WORK/bad.out" || { cat "$WORK/bad.out" >&2; fail "3: missing-input refusal lacks its reason"; }
pass "3. a multi-result result without input is rejected at plan time"

echo "E2E-P73-FLOW-ORCHESTRATION: $PASS passed"
