#!/bin/bash
# E2E-P76-FLOW-TOPIC-JOIN: FlowSpec join with a topic extra source.
# Primary source is a file; spec.sources.<right> is a platform topic produced
# into the same data dir; FlowSpec compiles the join + mbel-record projection
# before the consecutive rule and writes the FIRING alert to the result topic.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p76.XXXXXX)"
PASS=0
PID=""

fail() { echo "E2E-P76-FLOW-TOPIC-JOIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P76-FLOW-TOPIC-JOIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { [ -n "$PID" ] && kill "$PID" 2>/dev/null || true; rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
cat > "$WORK/left.jsonl" <<'EOF'
{"id":"a","ts":0,"value":25}
{"id":"a","ts":1000,"value":30}
EOF
printf '{"id":"a","ts":500,"label":"ok"}\n' > "$WORK/right.jsonl"
"$EXE" produce --topic flow-join.right --file "$WORK/right.jsonl" --data-dir "$WORK/d" > /dev/null 2>&1 ||
  fail "produce right topic failed"

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "flow-join", "mode": "stream",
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
        "rights": {"connector": {"type": "topic", "name": "flow-join.right", "from": "beginning"},
                   "schema": "Right", "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"},
    },
    "transforms": [
        {"type": "join", "right": "rights", "how": "inner",
         "on": "left.payload.id == right.payload.id", "window_ms": 1000,
         "left_key": "payload.id", "right_key": "payload.id",
         "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
        {"type": "mbel-record", "project": {
            "id": "payload.left.id", "ts": "payload.left.ts", "value": "payload.left.value",
        }},
    ],
    "rules": {"r": {
        "kind": "consecutive", "input": "left",
        "condition": {"field": "value", "op": "gt", "value": 20},
        "by": ["id"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
        "emits": {"firing": {"event": "JOIN_HOT", "status": "FIRING", "schema": "Alert"},
                  "resolved": {"event": "JOIN_COOL", "status": "RESOLVED", "schema": "Alert"}},
    }},
    "steps": [{"id": "alerts", "rule": "r"}],
    "results": {"alerts": {"schema": "Alert", "key": "alertId",
                           "store": [{"type": "topic", "name": "flow-join.alerts"}]}},
    "execution": {"state": {"topic": "flow-join.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
PY

PLAN="$("$EXE" flow plan --file "$WORK/flow.json" 2>&1)" || { echo "$PLAN" >&2; fail "1: flow plan failed"; }
echo "$PLAN" | grep -q "extra       rights:" || { echo "$PLAN" >&2; fail "1: plan missing topic extra source"; }
echo "$PLAN" | grep -q 'pre         {"type":"join"' || { echo "$PLAN" >&2; fail "1: plan missing join pre-transform"; }
pass "1. flow plan shows the topic extra source and join pre-transform"

"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
"$EXE" flow run --name flow-join --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 &
PID=$!
i=0
OUT=""
while [ "$i" -lt 80 ]; do
  OUT="$("$EXE" consume --topic flow-join.alerts --data-dir "$WORK/d" --from 0 2>/dev/null || true)"
  [ -n "$OUT" ] && break
  sleep 0.1
  i=$((i + 1))
done
if [ -z "$OUT" ]; then
  kill "$PID" 2>/dev/null || true
  tail -10 "$WORK/run.log" >&2
  fail "2: flow join produced no alert"
fi
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
printf '%s\n' "$OUT" > "$WORK/alerts.out"
python3 - "$WORK/alerts.out" <<'PY' || fail "2: FlowSpec topic join alert is wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
a = json.loads(rows[0][3])
assert a["status"] == "FIRING" and a["type"] == "JOIN_HOT" and a["count"] == 2 and a["value"] == 30, a
PY
pass "2. FlowSpec join with topic right source matched both left events and emitted JOIN_HOT"

echo "E2E-P76-FLOW-TOPIC-JOIN: $PASS passed"
