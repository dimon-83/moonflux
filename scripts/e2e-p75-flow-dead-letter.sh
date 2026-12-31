#!/bin/bash
# E2E-P75-FLOW-DEAD-LETTER: FlowSpec dead_letter + pre-transform mbel-record
# on_error=dead_letter. A bad source line is dead-lettered before the rule;
# the good lines feed the consecutive rule and produce a FIRING alert.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p75.XXXXXX)"
PASS=0

fail() { echo "E2E-P75-FLOW-DEAD-LETTER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P75-FLOW-DEAD-LETTER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in.jsonl" <<'EOF'
{"point":"p","value":25,"ts":0}
not json
{"point":"p","value":30,"ts":1000}
EOF

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "flow-dlq", "mode": "stream",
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
    "transforms": [
        {"type": "mbel-record", "filter": "payload.value > 0", "on_error": "dead_letter",
         "project": {"point": "payload.point", "value": "payload.value", "ts": "payload.ts"}},
    ],
    "rules": {"hot": {"kind": "consecutive", "input": "samples",
                      "condition": {"field": "value", "op": "gt", "value": 20},
                      "by": ["point"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
                      "emits": {"firing": {"event": "FLOW_HOT", "status": "FIRING", "schema": "Alert"},
                                "resolved": {"event": "FLOW_COOL", "status": "RESOLVED", "schema": "Alert"}}}},
    "steps": [{"id": "alerts", "rule": "hot"}],
    "results": {"alerts": {"schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "flow-dlq.alerts"}]}},
    "dead_letter": {"topic": "flow-dlq.dlq"},
    "execution": {"state": {"topic": "flow-dlq.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = json.loads(json.dumps(flow))
bad["dead_letter"]["topic"] = "flow-dlq.alerts"
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

# ---- 1. dead_letter colliding with the result topic is rejected at plan ----
if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "1: dead_letter topic equal to result topic was accepted"
fi
grep -q "dead-letter topic must differ" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "1: collision refusal lacks its reason"; }
pass "1. FlowSpec dead_letter colliding with data/result/state is rejected at plan time"

# ---- 2. apply/run flow: bad line dead-lettered, rule still emits FIRING ----
"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "2: flow plan failed"; }
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
"$EXE" flow run --name flow-dlq --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -10 "$WORK/run.log" >&2; fail "2: flow run failed"; }
"$EXE" consume --topic flow-dlq.dlq --data-dir "$WORK/d" --from 0 > "$WORK/dlq.out" 2> "$WORK/dlq.err" ||
  { tail -5 "$WORK/dlq.err" >&2; fail "2: consume dead-letter topic failed"; }
python3 - "$WORK/dlq.out" <<'PY' || fail "2: FlowSpec dead-letter envelope is wrong"
import base64, json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
e = json.loads(rows[0][3])
assert e["pipeline"] == "flow-dlq" and e["transform"] == "mbel-record#0", e
assert "not JSON" in e["error"], e
assert base64.b64decode(e["record"]["value_b64"]) == b"not json", e
PY
"$EXE" consume --topic flow-dlq.alerts --data-dir "$WORK/d" --from 0 > "$WORK/alerts.out" 2> "$WORK/alerts.err" ||
  { tail -5 "$WORK/alerts.err" >&2; fail "2: consume result topic failed"; }
python3 - "$WORK/alerts.out" <<'PY' || fail "2: FlowSpec rule result is wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
a = json.loads(rows[0][3])
assert a["status"] == "FIRING" and a["type"] == "FLOW_HOT" and a["count"] == 2 and a["value"] == 30, a
PY
pass "2. FlowSpec dead-letter: bad line went to the DLQ, good lines fed the rule and emitted FLOW_HOT"

echo "E2E-P75-FLOW-DEAD-LETTER: $PASS passed"
