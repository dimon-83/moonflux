#!/bin/bash
# E2E-P92-LATE-DROP: the opt-in `late:"drop"` policy for windowed operators.
#
# The default stays `late:"reject"` (whole batch refused by name; see
# e2e-p62/p64). This gate proves the downgrade path:
#   1. std.aggregate late:"drop": a late row is skipped (not counted, not an
#      error), emitted windows carry late_dropped, and the counter persists
#      in the per-key state.
#   2. std.threshold-run late:"drop": a late row is skipped, alerts still fire
#      and resolve, and the state topic records dropped=1.
#   3. FlowSpec accepts `late:"drop"` for aggregate and consecutive rules and
#      compiles it into the operator config; other values are refused by name.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p92.XXXXXX)"
PASS=0

fail() { echo "E2E-P92-LATE-DROP FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P92-LATE-DROP PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
AGG="$ROOT/_build/wasm/debug/build/apps/operator-aggregate/operator-aggregate.wasm"
THRESH="$ROOT/_build/wasm/debug/build/apps/operator-threshold-run/operator-threshold-run.wasm"

# ---- fixtures ----
cat > "$WORK/agg.jsonl" <<'EOF'
{"point":"demo","temperature":30,"humidity":80,"ts":0}
{"point":"demo","temperature":32,"humidity":90,"ts":1000}
{"point":"demo","temperature":34,"humidity":70,"ts":2000}
{"point":"demo","temperature":20,"humidity":60,"ts":5000}
{"point":"demo","temperature":22,"humidity":65,"ts":6000}
{"point":"demo","temperature":31,"humidity":81,"ts":1000}
{"point":"demo","temperature":24,"humidity":70,"ts":7000}
{"point":"demo","temperature":10,"humidity":10,"ts":10000}
EOF

cat > "$WORK/thresh.jsonl" <<'EOF'
{"point":"p","cod":320,"ts":0}
{"point":"p","cod":330,"ts":3600000}
{"point":"p","cod":340,"ts":0}
{"point":"p","cod":10,"ts":7200000}
EOF

# make_pipeline <file> <name> <data> <state> <config-json>
make_pipeline() {
  cat > "$1" <<EOF
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "$2"},
  "spec": {
    "source": {"type": "file", "path": "$3"},
    "topic": {"name": "$2-in"},
    "state": {"topic": "$4"},
    "transforms": [
      {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "point"}},
      {"type": "wasm", "module": "$5", "config": $6}
    ],
    "sink": {"type": "stdout"}
  }
}
EOF
}

# ---- 1. aggregate late:drop skips + counts + persists ----
AGG_CFG='{"time_field":"ts","time_format":"epoch_ms","window_ms":5000,"late":"drop","aggregates":[{"op":"count","as":"count"},{"op":"avg","field":"temperature","as":"avg_temp"}]}'
make_pipeline "$WORK/agg.json" "p92-agg" "$WORK/agg.jsonl" "p92-agg-state" "$AGG" "$AGG_CFG"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/agg.json" > "$WORK/agg.out" 2> "$WORK/agg.err" ||
  { tail -5 "$WORK/agg.err" >&2; fail "1: aggregate late:drop pipeline failed"; }
python3 - "$WORK/agg.out" <<'PY' || fail "1: aggregate late:drop output is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 2, rows
a, b = rows
assert (a["window_start"], a["window_end"], a["count"], a["avg_temp"], a["late_dropped"]) == (0, 5000, 3, 32, 0), a
# the late ts=1000 row belongs to closed window 0: skipped, not counted in
# window 5000, and reported on the next emitted window
assert (b["window_start"], b["window_end"], b["count"], b["avg_temp"], b["late_dropped"]) == (5000, 10000, 3, 22, 1), b
PY
"$EXE" consume --topic p92-agg-state --data-dir "$WORK/d1" --from 0 2>/dev/null > "$WORK/agg.state" ||
  fail "1: could not read the aggregate state topic"
grep -q '"late_dropped":1' "$WORK/agg.state" ||
  { cat "$WORK/agg.state" >&2; fail "1: persisted aggregate state lost late_dropped=1"; }
pass "1. aggregate late:drop skipped the late row (not counted), reported late_dropped=1, and persisted it"

# ---- 2. threshold-run late:drop keeps the alert run alive and counts ----
THRESH_CFG='{"value_field":"cod","time_field":"ts","time_format":"epoch_ms","op":"gt","threshold":300,"bucket_ms":3600000,"consecutive":2,"late":"drop","event_firing":"FIRED","event_resolved":"RESOLVED","firing_status":"FIRING","resolved_status":"RESOLVED"}'
make_pipeline "$WORK/thresh.json" "p92-thresh" "$WORK/thresh.jsonl" "p92-thresh-state" "$THRESH" "$THRESH_CFG"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/thresh.json" > "$WORK/thresh.out" 2> "$WORK/thresh.err" ||
  { tail -5 "$WORK/thresh.err" >&2; fail "2: threshold-run late:drop pipeline failed"; }
python3 - "$WORK/thresh.out" <<'PY' || fail "2: threshold-run late:drop output is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [r["status"] for r in rows] == ["FIRING", "RESOLVED"], rows
assert rows[0]["count"] == 2 and rows[1]["count"] == 2, rows
PY
"$EXE" consume --topic p92-thresh-state --data-dir "$WORK/d2" --from 0 2>/dev/null > "$WORK/thresh.state" ||
  fail "2: could not read the threshold-run state topic"
grep -q 'dropped=1' "$WORK/thresh.state" ||
  { cat "$WORK/thresh.state" >&2; fail "2: persisted threshold-run state lost dropped=1"; }
pass "2. threshold-run late:drop skipped the old-bucket row, still emitted FIRING+RESOLVED, and persisted dropped=1"

# ---- 3. FlowSpec exposes late:drop for aggregate and consecutive ----
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "drop-flow", "mode": "stream",
    "schemas": {
        "Sample": {"fields": {"point": {"type": "string"}, "temperature": {"type": "float"}, "ts": {"type": "datetime"}}},
        "WindowStats": {"key": "group", "fields": {
            "window_start": {"type": "datetime"}, "window_end": {"type": "datetime"},
            "group": {"type": "string"}, "cnt": {"type": "int"},
        }},
    },
    "sources": {"samples": {"connector": {"type": "file", "path": w + "/agg.jsonl"},
                            "schema": "Sample", "key": ["point"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"stats": {
        "kind": "aggregate", "input": "samples", "late": "drop",
        "window": {"type": "tumbling", "ms": 5000},
        "aggregates": [{"op": "count", "as": "cnt"}],
        "emits": {"schema": "WindowStats"},
    }},
    "steps": [{"id": "stats-out", "rule": "stats"}],
    "results": {"stats-out": {"schema": "WindowStats", "key": "group",
                              "store": [{"type": "topic", "name": "drop-flow.stats"}]}},
    "execution": {"state": {"topic": "drop-flow.state"}},
}
json.dump(flow, open(w + "/flow-agg.json", "w"), indent=2)
bad = json.loads(json.dumps(flow))
bad["rules"]["stats"]["late"] = "bogus"
json.dump(bad, open(w + "/flow-bad.json", "w"), indent=2)
PY
"$EXE" flow plan --file "$WORK/flow-agg.json" > "$WORK/plan-agg.out" 2>&1 ||
  { cat "$WORK/plan-agg.out" >&2; fail "3: FlowSpec aggregate late:drop rejected"; }
grep -q '"late":"drop"' "$WORK/plan-agg.out" ||
  { cat "$WORK/plan-agg.out" >&2; fail "3: FlowSpec aggregate config lost late:drop"; }
python3 - "$ROOT/examples/flows/cod-alert/flow.json" "$WORK/flow-cod.json" <<'PY'
import json, sys
flow = json.load(open(sys.argv[1], encoding="utf-8"))
for rule in flow["rules"].values():
    if rule.get("kind") == "consecutive":
        rule["late"] = "drop"
json.dump(flow, open(sys.argv[2], "w"), indent=2)
PY
"$EXE" flow plan --file "$WORK/flow-cod.json" > "$WORK/plan-cod.out" 2>&1 ||
  { cat "$WORK/plan-cod.out" >&2; fail "3: FlowSpec consecutive late:drop rejected"; }
grep -q '"late":"drop"' "$WORK/plan-cod.out" ||
  { cat "$WORK/plan-cod.out" >&2; fail "3: FlowSpec consecutive config lost late:drop"; }
if "$EXE" flow plan --file "$WORK/flow-bad.json" > "$WORK/plan-bad.out" 2>&1; then
  fail "3: FlowSpec accepted late=bogus"
fi
grep -q "late must be reject or drop" "$WORK/plan-bad.out" ||
  { cat "$WORK/plan-bad.out" >&2; fail "3: FlowSpec late refusal lacks its reason"; }
pass "3. FlowSpec accepts late:drop for aggregate+consecutive, compiles it, and refuses other values by name"

echo "E2E-P92-LATE-DROP: $PASS passed"
