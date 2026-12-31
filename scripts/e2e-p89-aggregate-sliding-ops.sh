#!/bin/bash
# E2E-P89-AGGREGATE-SLIDING-OPS:
#   1. std.aggregate sliding window (event-triggered): each row emits the
#      aggregate over [ts-window_ms, ts], including collect and stddev
#      (population, as eKuiper stddev).
#   2. tumbling window with collect/stddev closes once for the completed window
#      and does not emit the trailing open window (no EOF flush yet).
#   3. FlowSpec maps window.type=sliding, op collect/stddev (array result
#      schema) and produces the same aggregates through flow plan/apply/run.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p89.XXXXXX)"
PASS=0
FAIL=""
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

fail() { echo "E2E-P89-AGGREGATE-SLIDING-OPS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P89-AGGREGATE-SLIDING-OPS PASS: $*"; PASS=$((PASS + 1)); }

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }
KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
AGG="$ROOT/_build/wasm/debug/build/apps/operator-aggregate/operator-aggregate.wasm"

cat > "$WORK/in.jsonl" <<'EOF'
{"id":"a","value":10,"ts":0}
{"id":"a","value":30,"ts":500}
{"id":"a","value":50,"ts":1000}
EOF

# make_spec <out> <window> <state>
make_spec() {
  local out="$1" window="$2" state="$3"
  cat > "$out" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p89-$window"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p89-$window-in"},
    "state": {"topic": "$state"},
    "transforms": [
      {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "id"}},
      {"type": "wasm", "module": "$AGG", "config": {
        "window": "$window", "time_field": "ts", "time_format": "epoch_ms",
        "window_ms": 1000, "late": "reject",
        "aggregates": [
          {"op": "count", "as": "cnt"},
          {"op": "avg", "field": "value", "as": "avg"},
          {"op": "collect", "field": "value", "as": "vals"},
          {"op": "stddev", "field": "value", "as": "sd"}
        ]
      }}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON
}

# ---- 1. sliding window ----
make_spec "$WORK/sliding.json" "sliding" "p89-sliding-state"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/sliding.json" > "$WORK/out1.txt" 2> "$WORK/err1.txt" ||
  { tail -10 "$WORK/err1.txt" >&2; fail "1: sliding pipeline failed"; }
python3 - "$WORK/out1.txt" <<'PY' || fail "1: sliding aggregate results are wrong"
import json, math, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 3, rows
expected = [
    (0, 0, 1, 10, [10], 0.0),
    (0, 500, 2, 20, [10, 30], 10.0),
    (0, 1000, 3, 30, [10, 30, 50], math.sqrt(800 / 3)),
]
for r, (ws, we, cnt, avg, vals, sd) in zip(rows, expected):
    assert (r["window_start"], r["window_end"], r["cnt"], r["avg"]) == (ws, we, cnt, avg), r
    assert r["vals"] == vals, r
    assert abs(r["sd"] - sd) < 1e-6, r
PY
pass "1. sliding window emitted one result per row with count/avg/collect/stddev (population)"

# ---- 2. tumbling window with collect/stddev ----
make_spec "$WORK/tumbling.json" "tumbling" "p89-tumbling-state"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/tumbling.json" > "$WORK/out2.txt" 2> "$WORK/err2.txt" ||
  { tail -10 "$WORK/err2.txt" >&2; fail "2: tumbling collect/stddev pipeline failed"; }
python3 - "$WORK/out2.txt" <<'PY' || fail "2: tumbling collect/stddev result is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
r = rows[0]
assert (r["window_start"], r["window_end"], r["cnt"], r["avg"]) == (0, 1000, 2, 20), r
assert r["vals"] == [10, 30] and abs(r["sd"] - 10.0) < 1e-9, r
PY
pass "2. tumbling window with collect/stddev emitted the completed window and no trailing window"

# ---- 3. FlowSpec sliding + collect/stddev + array schema ----
cat > "$WORK/flow.json" <<'JSON'
{
  "version": 1, "id": "p89-flow", "mode": "stream",
  "schemas": {
    "Sample": {"fields": {"id": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
    "Stats": {"key": "group", "fields": {
      "window_start": {"type": "datetime"}, "window_end": {"type": "datetime"},
      "group": {"type": "string"}, "cnt": {"type": "int"}, "avg": {"type": "float"},
      "vals": {"type": "array"}, "sd": {"type": "float"}}}
  },
  "sources": {
    "samples": {"connector": {"type": "file", "path": "PLACEHOLDER"},
                "schema": "Sample", "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"}
  },
  "rules": {
    "agg": {"kind": "aggregate", "input": "samples",
            "window": {"type": "sliding", "ms": 1000},
            "aggregates": [
              {"op": "count", "as": "cnt"},
              {"op": "avg", "field": "value", "as": "avg"},
              {"op": "collect", "field": "value", "as": "vals"},
              {"op": "stddev", "field": "value", "as": "sd"}
            ],
            "emits": {"schema": "Stats"}}
  },
  "steps": [{"id": "stats", "rule": "agg"}],
  "results": {"stats": {"schema": "Stats", "key": "group",
                           "store": [{"type": "topic", "name": "p89.stats"}]}},
  "execution": {"state": {"topic": "p89.flow.state"}}
}
JSON
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
p = w + "/flow.json"
f = json.load(open(p))
f["sources"]["samples"]["connector"]["path"] = w + "/in.jsonl"
json.dump(f, open(p, "w"), indent=2)
PY
"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "3: flow plan rejected sliding/collect/stddev"; }
grep -q '"window":"sliding"' "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "3: plan lacks sliding config"; }
grep -q '"op":"collect"' "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "3: plan lacks collect"; }
grep -q '"op":"stddev"' "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "3: plan lacks stddev"; }
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d3" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "3: flow apply failed"; }
"$EXE" flow run --name p89-flow --data-dir "$WORK/d3" --cli "$EXE" > "$WORK/flowrun.out" 2> "$WORK/flowrun.err" ||
  { tail -10 "$WORK/flowrun.err" >&2; fail "3: flow run failed"; }
"$EXE" consume --topic p89.stats --data-dir "$WORK/d3" --from 0 > "$WORK/stats.out" 2> "$WORK/stats.err" ||
  { tail -5 "$WORK/stats.err" >&2; fail "3: consume p89.stats failed"; }
python3 - "$WORK/stats.out" <<'PY' || fail "3: FlowSpec sliding collect/stddev result is wrong"
import json, math, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 3, rows
vals = [json.loads(r[3]) for r in rows]
assert [v["cnt"] for v in vals] == [1, 2, 3], vals
assert [v["vals"] for v in vals] == [[10], [10, 30], [10, 30, 50]], vals
assert abs(vals[2]["sd"] - math.sqrt(800 / 3)) < 1e-6, vals
PY
pass "3. FlowSpec mapped sliding + collect/stddev (array schema) and produced three aggregate results"

echo "E2E-P89-AGGREGATE-SLIDING-OPS: $PASS passed"
