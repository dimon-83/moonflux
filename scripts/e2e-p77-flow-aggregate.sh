#!/bin/bash
# E2E-P77-FLOW-AGGREGATE: FlowSpec `kind: aggregate` rule.
# A file source feeds a tumbling window aggregate (count + avg) with a HAVING
# filter (post-rule mbel-record) and writes one closed hot window to the result
# topic. Also checks that an unknown window type is refused at plan time.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p77.XXXXXX)"
PASS=0

fail() { echo "E2E-P77-FLOW-AGGREGATE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P77-FLOW-AGGREGATE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

cat > "$WORK/in.jsonl" <<'EOF'
{"point":"a","value":10,"ts":0}
{"point":"a","value":20,"ts":500}
{"point":"a","value":30,"ts":1000}
{"point":"a","value":50,"ts":1500}
{"point":"a","value":40,"ts":2000}
EOF

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "agg-flow", "mode": "stream",
    "schemas": {
        "Sample": {"fields": {
            "point": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"},
        }},
        "WindowStats": {"key": "group", "fields": {
            "window_start": {"type": "datetime"}, "window_end": {"type": "datetime"},
            "group": {"type": "string"}, "cnt": {"type": "int"}, "avgValue": {"type": "float"},
        }},
    },
    "sources": {"samples": {"connector": {"type": "file", "path": w + "/in.jsonl"},
                            "schema": "Sample", "key": ["point"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"stats": {
        "kind": "aggregate", "input": "samples",
        "window": {"type": "tumbling", "ms": 1000},
        "aggregates": [{"op": "count", "as": "cnt"}, {"op": "avg", "field": "value", "as": "avgValue"}],
        "having": "payload.avgValue > 20",
        "emits": {"schema": "WindowStats"},
    }},
    "steps": [{"id": "stats-out", "rule": "stats"}],
    "results": {"stats-out": {"schema": "WindowStats", "key": "group",
                              "store": [{"type": "topic", "name": "agg-flow.stats"}]}},
    "execution": {"state": {"topic": "agg-flow.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = json.loads(json.dumps(flow))
bad["rules"]["stats"]["window"]["type"] = "bogus"
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

# ---- 1. plan shows std.aggregate and the HAVING mbel-record ----
"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "1: flow plan failed"; }
grep -q "std.aggregate" "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: plan lacks std.aggregate"; }
grep -q "mbel-record" "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: plan lacks HAVING filter"; }
pass "1. flow plan shows the std.aggregate operator and the post-rule HAVING filter"

# ---- 2. apply/run: only the hot window (avg 40) passes HAVING ----
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
"$EXE" flow run --name agg-flow --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -10 "$WORK/run.log" >&2; fail "2: flow run failed"; }
"$EXE" consume --topic agg-flow.stats --data-dir "$WORK/d" --from 0 > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { tail -5 "$WORK/err.txt" >&2; fail "2: consume result failed"; }
python3 - "$WORK/out.txt" <<'PY' || fail "2: aggregate result is wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, f"expected exactly one HAVING-passing window, got {rows}"
r = json.loads(rows[0][3])
assert r["group"] == "a" and r["window_start"] == 1000 and r["window_end"] == 2000, r
assert r["cnt"] == 2 and r["avgValue"] == 40, r
PY
pass "2. aggregate closed the windows; HAVING kept only window 1000..2000 (count 2, avg 40)"

# ---- 3. unknown window type is refused at plan time ----
if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "3: unsupported window type accepted"
fi
grep -q "tumbling, hopping, session, count or sliding" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: window refusal lacks its reason"; }
pass "3. unsupported window type is rejected by name at plan time"

echo "E2E-P77-FLOW-AGGREGATE: $PASS passed"
