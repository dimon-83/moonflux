#!/bin/bash
# E2E-P68-FLOW-MULTI: FlowSpec M3 — multiple sources, pre-rule mbel-record and
# join transforms compiled through the same PipelineSpec schema, then the
# existing consecutive rule operators, one result topic, no dispatch.
#
# Covered:
#   1. flow plan compiles: extra source, join + mbel-record pre-transforms,
#      then std.keyfield + std.threshold-run
#   2. flow apply/run executes the two file sources through join -> record
#      projection -> consecutive rule and writes a FIRING alert
#   3. an undeclared join right source is rejected at plan time
#   4. a pre-transform type other than mbel-record/join is rejected
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p68.XXXXXX)"
PASS=0

fail() { echo "E2E-P68-FLOW-MULTI FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P68-FLOW-MULTI PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/left.jsonl" <<'EOF'
{"id":"a","ts":0,"value":25}
{"id":"a","ts":1000,"value":30}
EOF
cat > "$WORK/right.jsonl" <<'EOF'
{"id":"a","ts":500,"label":"ok"}
EOF

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "join-alert", "title": "join alert", "mode": "stream",
    "schemas": {
        "Left": {"fields": {"id": {"type": "string"}, "ts": {"type": "datetime"}, "value": {"type": "float"}}},
        "Right": {"fields": {"id": {"type": "string"}, "ts": {"type": "datetime"}, "label": {"type": "string"}}},
        "Alert": {"key": "alertId", "fields": {
            "alertId": {"type": "string"}, "type": {"type": "string"}, "point": {"type": "string"},
            "status": {"type": "string"}, "value": {"type": "float"}, "threshold": {"type": "float"},
            "count": {"type": "int"}, "firstAt": {"type": "datetime"}, "lastAt": {"type": "datetime"},
        }},
    },
    "sources": {
        "left": {"connector": {"type": "file", "path": w + "/left.jsonl"}, "schema": "Left",
                 "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"},
        "rights": {"connector": {"type": "file", "path": w + "/right.jsonl"}, "schema": "Right",
                   "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"},
    },
    "transforms": [
        {"type": "join", "right": "rights", "how": "inner",
         "on": "left.payload.id == right.payload.id", "window_ms": 1000,
         "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
        {"type": "mbel-record", "project": {
            "id": "payload.left.id", "ts": "payload.left.ts",
            "value": "payload.left.value", "label": "payload.right.label",
        }},
    ],
    "rules": {"r": {
        "kind": "consecutive", "input": "left",
        "condition": {"field": "value", "op": "gt", "value": 20},
        "by": ["id"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
        "emits": {"firing": {"event": "JOIN_FIRING", "status": "FIRING", "schema": "Alert"},
                  "resolved": {"event": "JOIN_RESOLVED", "status": "RESOLVED", "schema": "Alert"}},
    }},
    "steps": [{"id": "alerts", "rule": "r"}],
    "results": {"alerts": {
        "schema": "Alert", "key": "alertId",
        "store": [{"type": "topic", "name": "join.alerts"}],
    }},
    "execution": {"state": {"topic": "join.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)

bad_right = json.loads(json.dumps(flow))
bad_right["transforms"][0]["right"] = "missing"
json.dump(bad_right, open(w + "/bad-right.json", "w"), indent=2)

bad_type = json.loads(json.dumps(flow))
bad_type["transforms"][1]["type"] = "expr"
json.dump(bad_type, open(w + "/bad-type.json", "w"), indent=2)
PY

# ---- 1. plan: extra source, pre-transforms, then the rule operators ----
PLAN="$("$EXE" flow plan --file "$WORK/flow.json" 2>&1)" || fail "1: flow plan failed: $PLAN"
echo "$PLAN" | grep -q "extra       rights:" || fail "1: plan does not name the extra source"
echo "$PLAN" | grep -q 'pre         {"type":"join"' || fail "1: plan does not list the join pre-transform"
echo "$PLAN" | grep -q 'pre         {"type":"mbel-record"' || fail "1: plan does not list the mbel-record pre-transform"
echo "$PLAN" | grep -q "std.keyfield@1.0.0" || fail "1: plan lost std.keyfield"
echo "$PLAN" | grep -q "std.threshold-run@1.0.0" || fail "1: plan lost std.threshold-run"
pass "1. flow plan shows the extra source, join + mbel-record pre-transforms, and the rule operators"

# ---- 2. apply/run: join -> record projection -> consecutive rule -> FIRING ----
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
"$EXE" flow run --name join-alert --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -10 "$WORK/run.log" >&2; fail "2: flow run failed"; }
"$EXE" consume --topic join.alerts --data-dir "$WORK/d" --from 0 > "$WORK/result.out" 2> "$WORK/result.err" ||
  { tail -5 "$WORK/result.err" >&2; fail "2: consume result failed"; }
python3 - "$WORK/result.out" <<'PY' || fail "2: FIRING alert is wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, f"expected one alert row, got {len(rows)}: {rows}"
alert = json.loads(rows[0][3])
assert alert["status"] == "FIRING" and alert["type"] == "JOIN_FIRING", alert
assert alert["point"] == "a" and alert["value"] == 30 and alert["threshold"] == 20 and alert["count"] == 2, alert
assert alert["alertId"] == "a:0", alert
PY
pass "2. join + mbel-record pre-transforms fed the consecutive rule; the 2-hit bucket emitted FIRING"

# ---- 3. undeclared join right source is a plan-time error ----
if "$EXE" flow plan --file "$WORK/bad-right.json" > "$WORK/bad-right.out" 2>&1; then
  fail "3: undeclared join right source accepted"
fi
grep -q "not declared in spec.sources" "$WORK/bad-right.out" ||
  { cat "$WORK/bad-right.out" >&2; fail "3: undeclared-right error lacks its reason"; }
pass "3. an undeclared join right source is rejected at plan time"

# ---- 4. non-record/join pre-transform types are refused ----
if "$EXE" flow plan --file "$WORK/bad-type.json" > "$WORK/bad-type.out" 2>&1; then
  fail "4: expr pre-transform accepted in FlowSpec"
fi
grep -q "FlowSpec transforms support mbel-record and join only" "$WORK/bad-type.out" ||
  { cat "$WORK/bad-type.out" >&2; fail "4: unsafe pre-transform refusal lacks its reason"; }
pass "4. a pre-transform type other than mbel-record/join is rejected"

echo "E2E-P68-FLOW-MULTI: $PASS passed"
