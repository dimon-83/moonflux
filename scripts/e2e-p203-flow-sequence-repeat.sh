#!/bin/bash
# E2E-P203-FLOW-SEQUENCE-REPEAT: FlowSpec sequence step repeat quantifier.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p203.XXXXXX)"
PASS=0
fail() { echo "E2E-P203-FLOW-SEQUENCE-REPEAT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P203-FLOW-SEQUENCE-REPEAT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/ops.log" 2>&1 ||
  { tail -20 "$WORK/ops.log" >&2; fail "could not build operator modules"; }
cat > "$WORK/in.jsonl" <<'JSON'
{"g":"g1","ts":1000,"event":"A"}
{"g":"g1","ts":1100,"event":"B"}
JSON
python3 - "$WORK" <<'PY'
import copy, json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "seq-repeat", "mode": "stream",
    "schemas": {
        "Event": {"fields": {"g": {"type": "string"}, "ts": {"type": "datetime"}, "event": {"type": "string"}}},
        "SeqMatch": {"key": "group", "fields": {"group": {"type": "string"}, "seq": {"type": "int"}, "first_ts": {"type": "datetime"}, "last_ts": {"type": "datetime"}}},
    },
    "sources": {"events": {"connector": {"type": "file", "path": w + "/in.jsonl"}, "schema": "Event", "key": ["g"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"seq": {
        "kind": "sequence", "input": "events", "within": "5s", "late": "drop",
        "steps": [
            {"where": [{"field": "event", "op": "eq", "value": "A"}], "repeat": {"min": 1, "max": 2}},
            {"where": [{"field": "event", "op": "eq", "value": "B"}]},
        ],
        "emits": {"schema": "SeqMatch"},
    }},
    "steps": [{"id": "matches", "rule": "seq"}],
    "results": {"matches": {"schema": "SeqMatch", "key": "group", "store": [{"type": "topic", "name": "seq-repeat.matches"}]}},
    "execution": {"state": {"topic": "seq-repeat.state"}},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = copy.deepcopy(flow)
bad["rules"]["seq"]["steps"][0]["repeat"] = {"min": 0, "max": 2}
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "1: flow apply failed"; }
"$EXE" flow run --name seq-repeat --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -20 "$WORK/run.log" >&2; fail "1: flow run failed"; }
"$EXE" consume --topic seq-repeat.matches --data-dir "$WORK/d" --from 0 > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { cat "$WORK/err.txt" >&2; fail "1: consume failed"; }
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "1" ] ||
  { cat "$WORK/out.txt" >&2; fail "1: expected one A->B match"; }
grep -q '"pattern":0' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "1: repeat expansion pattern 0 missing"; }
grep -q '"seq":1' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "1: seq 1 missing"; }
pass "1. A->B matched the min=1 repeat alternative (pattern 0)"

if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "2: repeat min=0 was accepted"
fi
grep -q "must be a positive integer" "$WORK/bad.out" || { cat "$WORK/bad.out" >&2; fail "2: refusal does not name repeat bounds"; }
pass "2. repeat min=0 refused at plan"

echo "E2E-P203-FLOW-SEQUENCE-REPEAT: $PASS/2 passed"
