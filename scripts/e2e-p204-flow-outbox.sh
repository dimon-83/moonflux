#!/bin/bash
# E2E-P204-FLOW-OUTBOX: FlowSpec delivery.outbox reaches the runtime spec.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p204.XXXXXX)"
PASS=0
fail() { echo "E2E-P204-FLOW-OUTBOX FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P204-FLOW-OUTBOX PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
cat > "$WORK/in.jsonl" <<'JSON'
{"dev":"d1","ts":1000}
JSON
python3 - "$WORK" <<'PY'
import copy, json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "p204", "mode": "stream",
    "delivery": {"outbox": True},
    "schemas": {
        "Telemetry": {"fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"}}},
        "TimeoutEvent": {"key": "group", "fields": {"group": {"type": "string"}, "status": {"type": "string"}}},
    },
    "sources": {"devices": {"connector": {"type": "file", "path": w + "/in.jsonl"}, "schema": "Telemetry", "key": ["dev"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"silent": {"kind": "absent", "input": "devices", "timeout": "30s", "late": "drop", "emits": {"schema": "TimeoutEvent"}}},
    "steps": [{"id": "timeouts", "rule": "silent"}],
    "results": {"timeouts": {"schema": "TimeoutEvent", "key": "group", "store": [{"type": "topic", "name": "p204.results"}]}},
    "execution": {"state": {"topic": "p204.state"}},
    "watermark": {"eof_flush": True},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = copy.deepcopy(flow)
bad["delivery"] = {"exactly_once": True}
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "1: flow apply failed"; }
grep -Eq '"outbox"[[:space:]]*:[[:space:]]*true' "$WORK/d/topology.json" ||
  { cat "$WORK/d/topology.json" >&2; fail "1: topology lacks delivery.outbox=true"; }
"$EXE" flow run --name p204 --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -20 "$WORK/run.log" >&2; fail "1: flow run failed"; }
"$EXE" consume --topic p204.results --data-dir "$WORK/d" --from 0 > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { cat "$WORK/err.txt" >&2; fail "1: consume failed"; }
grep -q '"status":"TIMEOUT"' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "1: outbox flow produced no timeout result"; }
pass "1. FlowSpec delivery.outbox=true reached the runtime spec and ran"

if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "2: unknown delivery field accepted"
fi
grep -q "unknown field exactly_once" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "2: refusal does not name the unknown delivery field"; }
pass "2. unknown delivery field refused at plan"

echo "E2E-P204-FLOW-OUTBOX: $PASS/2 passed"
