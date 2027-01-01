#!/bin/bash
# E2E-P192-FLOW-WHEN: rule-level `when` pre-filter (conditional routing between
# rule tasks). Two absent rules read one source; each rule task receives only
# records matching its `when`, so each result topic holds its own branch.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p192.XXXXXX)"
PASS=0
fail() { echo "E2E-P192-FLOW-WHEN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P192-FLOW-WHEN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in.jsonl" <<'JSON'
{"dev":"low1","value":10,"ts":1000}
{"dev":"high1","value":100,"ts":1000}
JSON

python3 - "$WORK" <<'PY'
import copy, json, sys
w = sys.argv[1]
def rule(cond):
    return {"kind": "absent", "input": "devices", "when": cond, "timeout": "30s",
            "late": "drop", "emits": {"schema": "TimeoutEvent"}}
flow = {
    "version": 1, "id": "when-route", "mode": "stream",
    "schemas": {
        "Telemetry": {"fields": {"dev": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
        "TimeoutEvent": {"key": "group", "fields": {"group": {"type": "string"}, "status": {"type": "string"}}},
    },
    "sources": {"devices": {"connector": {"type": "file", "path": w + "/in.jsonl"},
                            "schema": "Telemetry", "key": ["dev"],
                            "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"high": rule("payload.value > 50"), "low": rule("payload.value <= 50")},
    "results": {
        "high-out": {"input": "high", "schema": "TimeoutEvent", "key": "group",
                     "store": [{"type": "topic", "name": "when-route.high"}]},
        "low-out": {"input": "low", "schema": "TimeoutEvent", "key": "group",
                    "store": [{"type": "topic", "name": "when-route.low"}]},
    },
    "execution": {"state": {"topic": "when-route.state"}},
    "watermark": {"eof_flush": True},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
empty = copy.deepcopy(flow)
empty["rules"]["high"]["when"] = ""
json.dump(empty, open(w + "/empty.json", "w"), indent=2)
bad = copy.deepcopy(flow)
bad["rules"]["high"]["when"] = "payload.value >"
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

# ---- 1. plan, apply, run: each rule task only gets its branch ----
"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "1: flow plan failed"; }
grep -q "when-route-r0" "$WORK/plan.out" && grep -q "when-route-r1" "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: plan lacks two rule tasks"; }
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "1: flow apply failed"; }
"$EXE" flow run --name when-route --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -20 "$WORK/run.log" >&2; fail "1: flow run failed"; }
"$EXE" consume --topic when-route.high --data-dir "$WORK/d" --from 0 > "$WORK/high.txt" 2> "$WORK/high.err" ||
  { cat "$WORK/high.err" >&2; fail "1: consume high failed"; }
"$EXE" consume --topic when-route.low --data-dir "$WORK/d" --from 0 > "$WORK/low.txt" 2> "$WORK/low.err" ||
  { cat "$WORK/low.err" >&2; fail "1: consume low failed"; }
grep -q '"group":"high1"' "$WORK/high.txt" || { cat "$WORK/high.txt" >&2; fail "1: high branch missing high1"; }
! grep -q '"group":"low1"' "$WORK/high.txt" || { cat "$WORK/high.txt" >&2; fail "1: low1 leaked into high branch"; }
grep -q '"group":"low1"' "$WORK/low.txt" || { cat "$WORK/low.txt" >&2; fail "1: low branch missing low1"; }
! grep -q '"group":"high1"' "$WORK/low.txt" || { cat "$WORK/low.txt" >&2; fail "1: high1 leaked into low branch"; }
pass "1. two rules read one source and route by when: high branch only high1, low branch only low1"

# ---- 2. empty when refused at plan ----
if "$EXE" flow plan --file "$WORK/empty.json" > "$WORK/empty.out" 2>&1; then
  cat "$WORK/empty.out" >&2; fail "2: empty when accepted"
fi
pass "2. empty when refused at plan"

# ---- 3. syntactically invalid when refused before running ----
if "$EXE" flow apply --file "$WORK/bad.json" --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1; then
  fail "3: invalid when expression accepted at apply (plan may be structural only)"
fi
pass "3. invalid when expression refused at apply"

echo "E2E-P192-FLOW-WHEN: $PASS/3 passed"
