#!/bin/bash
# E2E-P190-FLOW-ABSENT: FlowSpec absent rule (std.timeout builtin) and
# FlowSpec watermark exposure.
#  1. flow plan shows the native std.timeout operator
#  2. eof_flush closes open silence periods at EOF: one TIMEOUT per key
#  3. without watermark.eof_flush no TIMEOUT is emitted at EOF
#  4. invalid absent timeout is refused at plan time
#  5. invalid FlowSpec watermark is refused at plan time
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p190.XXXXXX)"
PASS=0

fail() { echo "E2E-P190-FLOW-ABSENT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P190-FLOW-ABSENT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in.jsonl" <<'JSON'
{"dev":"p1","ts":1000}
{"dev":"p2","ts":1500}
JSON

python3 - "$WORK" <<'PY'
import copy, json, sys
w = sys.argv[1]
flow = {
    "version": 1, "id": "flow-timeout", "mode": "stream",
    "schemas": {
        "Telemetry": {"fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"}}},
        "TimeoutEvent": {"key": "group", "fields": {
            "group": {"type": "string"}, "status": {"type": "string"},
        }},
    },
    "sources": {"devices": {"connector": {"type": "file", "path": w + "/in.jsonl"},
                            "schema": "Telemetry", "key": ["dev"],
                            "eventTime": "ts", "timeFormat": "epoch_ms"}},
    "rules": {"silent": {
        "kind": "absent", "input": "devices", "timeout": "30s", "late": "drop",
        "emits": {"schema": "TimeoutEvent"},
    }},
    "steps": [{"id": "timeouts", "rule": "silent"}],
    "results": {"timeouts": {"schema": "TimeoutEvent", "key": "group",
                              "store": [{"type": "topic", "name": "flow-timeout.results"}]}},
    "execution": {"state": {"topic": "flow-timeout.state"}},
    "watermark": {"idle_ms": 1000, "eof_flush": True},
}
json.dump(flow, open(w + "/flow.json", "w"), indent=2)
no_flush = copy.deepcopy(flow)
no_flush["watermark"] = {"idle_ms": 100000}
no_flush["id"] = "flow-noflush"
no_flush["results"]["timeouts"]["store"][0]["name"] = "flow-noflush.results"
no_flush["execution"]["state"]["topic"] = "flow-noflush.state"
json.dump(no_flush, open(w + "/noflush.json", "w"), indent=2)
bad_timeout = copy.deepcopy(flow)
bad_timeout["rules"]["silent"]["timeout"] = "0s"
json.dump(bad_timeout, open(w + "/bad-timeout.json", "w"), indent=2)
bad_wm = copy.deepcopy(flow)
bad_wm["watermark"] = {"idle_ms": 0}
json.dump(bad_wm, open(w + "/bad-wm.json", "w"), indent=2)
PY

EXE_ABS="$EXE"

# ---- 1. plan shows the native timeout operator ----
"$EXE" flow plan --file "$WORK/flow.json" > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "1: flow plan failed"; }
grep -q "std.timeout" "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: plan lacks std.timeout"; }
grep -q "std.keyfield" "$WORK/plan.out" || { cat "$WORK/plan.out" >&2; fail "1: plan lacks std.keyfield"; }
pass "1. flow plan shows std.keyfield + std.timeout"

# ---- 2. apply/run with eof_flush: one TIMEOUT per key ----
"$EXE" flow apply --file "$WORK/flow.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: flow apply failed"; }
"$EXE" flow run --name flow-timeout --data-dir "$WORK/d" --cli "$EXE_ABS" > "$WORK/run.log" 2>&1 ||
  { tail -20 "$WORK/run.log" >&2; fail "2: flow run failed"; }
"$EXE" consume --topic flow-timeout.results --data-dir "$WORK/d" --from 0 > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { tail -5 "$WORK/err.txt" >&2; fail "2: consume result failed"; }
python3 - "$WORK/out.txt" <<'PY' || fail "2: timeout result is wrong"
import json, sys
rows = []
for line in open(sys.argv[1]):
    parts = line.rstrip("\n").split("\t", 3)
    if len(parts) < 4:
        continue
    rows.append((parts[2], json.loads(parts[3])))
assert len(rows) == 2, rows
assert [(k, v["status"]) for k, v in rows] == [("p1", "TIMEOUT"), ("p2", "TIMEOUT")], rows
assert [v["deadline"] for _, v in rows] == [31000, 31500], rows
assert all(v["trigger"] == "finish" for _, v in rows), rows
assert all(v["schema"] == "moonflux.timeout.v1" for _, v in rows), rows
PY
pass "2. eof_flush emitted one TIMEOUT per key at EOF (deadline = last_ts + timeout_ms)"

# ---- 3. no eof_flush and a long idle window: EOF emits nothing ----
"$EXE" flow apply --file "$WORK/noflush.json" --data-dir "$WORK/d2" > "$WORK/apply2.out" 2>&1 ||
  { cat "$WORK/apply2.out" >&2; fail "3: flow apply failed"; }
"$EXE" flow run --name flow-noflush --data-dir "$WORK/d2" --cli "$EXE_ABS" > "$WORK/run2.log" 2>&1 ||
  { tail -20 "$WORK/run2.log" >&2; fail "3: flow run failed"; }
"$EXE" consume --topic flow-noflush.results --data-dir "$WORK/d2" --from 0 > "$WORK/out2.txt" 2> "$WORK/err2.txt" || true
[ ! -s "$WORK/out2.txt" ] || { cat "$WORK/out2.txt" >&2; fail "3: unexpected output without eof_flush"; }
pass "3. without eof_flush EOF does not fabricate a timeout"

# ---- 4. bad absent timeout refused at plan ----
if "$EXE" flow plan --file "$WORK/bad-timeout.json" > "$WORK/badt.out" 2>&1; then
  cat "$WORK/badt.out" >&2
  fail "4: timeout 0s must be refused"
fi
pass "4. invalid absent timeout refused at plan time"

# ---- 5. bad FlowSpec watermark refused at plan ----
if "$EXE" flow plan --file "$WORK/bad-wm.json" > "$WORK/badw.out" 2>&1; then
  cat "$WORK/badw.out" >&2
  fail "5: watermark idle_ms 0 must be refused"
fi
pass "5. invalid FlowSpec watermark refused at plan time"

echo "E2E-P190-FLOW-ABSENT: $PASS/5 passed"
