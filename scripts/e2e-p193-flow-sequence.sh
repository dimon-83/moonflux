#!/bin/bash
# E2E-P193-FLOW-SEQUENCE: FlowSpec `kind: sequence` rule compiles to
# std.keyfield -> std.sequence (wasm catalog operator) and emits matches.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p193.XXXXXX)"
PASS=0
fail() { echo "E2E-P193-FLOW-SEQUENCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P193-FLOW-SEQUENCE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/ops.log" 2>&1 ||
  { tail -20 "$WORK/ops.log" >&2; fail "could not build operator modules"; }

cat > "$WORK/in.jsonl" <<'JSON'
{"g":"g1","ts":1000,"event":"A","v":1}
{"g":"g1","ts":1200,"event":"B","v":2}
{"g":"g2","ts":1000,"event":"A","v":9}
JSON

python3 - "$WORK" <<'PY'
import copy, json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "seq-flow", "mode": "stream",
    "schemas": {
        "Event": {"fields": {"g": {"type": "string"}, "ts": {"type": "datetime"},
                             "event": {"type": "string"}, "v": {"type": "int"}}},
        "SeqMatch": {"key": "group", "fields": {
            "group": {"type": "string"}, "seq": {"type": "int"},
            "first_ts": {"type": "datetime"}, "last_ts": {"type": "datetime"}}},
    },
    "sources": {"events": {"connector": {"type": "file", "path": w + "/in.jsonl"},
                           "schema": "Event", "key": ["g"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"seq": {
        "kind": "sequence", "input": "events", "within": "5s", "late": "drop", "maxActive": 2,
        "steps": [
            {"where": [{"field": "event", "op": "eq", "value": "A"}], "capture": ["v"]},
            {"where": [{"field": "event", "op": "eq", "value": "B"}], "capture": ["v"]},
        ],
        "emits": {"schema": "SeqMatch"},
    }},
    "steps": [{"id": "matches", "rule": "seq"}],
    "results": {"matches": {"schema": "SeqMatch", "key": "group",
                            "store": [{"type": "topic", "name": "seq-flow.matches"}]}},
    "execution": {"state": {"topic": "seq-flow.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = copy.deepcopy(flow)
bad["rules"]["seq"]["steps"][0]["where"][0]["op"] = "bogus"
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "1: flow plan failed"; }
grep -q "std.sequence" "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: plan lacks std.sequence"; }
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "1: flow apply failed"; }
"$EXE" flow run --name seq-flow --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -20 "$WORK/run.log" >&2; fail "1: flow run failed"; }
"$EXE" consume --topic seq-flow.matches --data-dir "$WORK/d" --from 0 > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { cat "$WORK/err.txt" >&2; fail "1: consume failed"; }
python3 - "$WORK/out.txt" <<'PY' || fail "1: sequence result is wrong"
import json, sys
rows = []
for line in open(sys.argv[1]):
    if not line.strip():
        continue
    p = line.rstrip("\n").split("\t", 3)
    if len(p) < 4:
        continue
    rows.append((p[2], json.loads(p[3])))
assert len(rows) == 1, rows
key, v = rows[0]
assert key == "g1", rows
assert v["schema"] == "moonflux.sequence.match.v1", v
assert v["group"] == "g1" and v["seq"] == 1, v
assert [s["fields"]["v"] for s in v["steps"]] == [1, 2], v
PY
pass "1. FlowSpec sequence matched g1 A->B and ignored the incomplete g2 attempt"

if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "2: invalid sequence predicate was accepted at plan"
fi
grep -q "op must be" "$WORK/bad.out" || { cat "$WORK/bad.out" >&2; fail "2: refusal does not name the predicate op"; }
pass "2. invalid sequence predicate op refused at plan"

echo "E2E-P193-FLOW-SEQUENCE: $PASS/2 passed"
