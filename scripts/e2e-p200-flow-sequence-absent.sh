#!/bin/bash
# E2E-P200-FLOW-SEQUENCE-ABSENT: FlowSpec sequence rule with a terminal
# negative (absent) step. A->(no B within within_ms) emits one match at the
# EOF finish watermark; an A followed by B does not.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p200.XXXXXX)"
PASS=0
fail() { echo "E2E-P200-FLOW-SEQUENCE-ABSENT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P200-FLOW-SEQUENCE-ABSENT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/ops.log" 2>&1 ||
  { tail -20 "$WORK/ops.log" >&2; fail "could not build operator modules"; }

cat > "$WORK/in.jsonl" <<'JSON'
{"g":"g1","ts":1000,"event":"A","v":1}
{"g":"g2","ts":1000,"event":"A","v":2}
{"g":"g2","ts":1200,"event":"B","v":3}
JSON

python3 - "$WORK" <<'PY'
import copy, json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "seq-absent", "mode": "stream",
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
        "kind": "sequence", "input": "events", "within": "5s", "late": "drop",
        "steps": [
            {"where": [{"field": "event", "op": "eq", "value": "A"}], "capture": ["v"]},
            {"where": [{"field": "event", "op": "eq", "value": "B"}], "absent": True},
        ],
        "emits": {"schema": "SeqMatch"},
    }},
    "steps": [{"id": "matches", "rule": "seq"}],
    "results": {"matches": {"schema": "SeqMatch", "key": "group",
                            "store": [{"type": "topic", "name": "seq-absent.matches"}]}},
    "execution": {"state": {"topic": "seq-absent.state"}},
    "watermark": {"eof_flush": True},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
bad = copy.deepcopy(flow)
bad["rules"]["seq"]["steps"][0]["absent"] = True
json.dump(bad, open(w + "/bad.json", "w"), indent=2)
PY

"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "1: flow apply failed"; }
"$EXE" flow run --name seq-absent --data-dir "$WORK/d" --cli "$EXE" > "$WORK/run.log" 2>&1 ||
  { tail -20 "$WORK/run.log" >&2; fail "1: flow run failed"; }
"$EXE" consume --topic seq-absent.matches --data-dir "$WORK/d" --from 0 > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { cat "$WORK/err.txt" >&2; fail "1: consume failed"; }
python3 - "$WORK/out.txt" <<'PY' || fail "1: absent result is wrong"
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
assert v["steps"][0]["fields"]["v"] == 1, v
assert v["absent"] == {"step": 1, "deadline": 6000, "at": 6000}, v
PY
pass "1. A with no B emitted one absent match for g1 at the EOF (finish) deadline; A followed by B emitted nothing for g2"

if "$EXE" flow plan --file "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "2: absent on a non-terminal step was accepted"
fi
grep -q "absent is only allowed on the last step" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "2: refusal does not name the absent placement"; }
pass "2. absent on a non-terminal step refused at plan"

echo "E2E-P200-FLOW-SEQUENCE-ABSENT: $PASS/2 passed"
