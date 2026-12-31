#!/bin/bash
# E2E-P63-ANALYTIC: std.analytic (cross-event analytic functions over keyed
# state) — the eKuiper analytic-function shape in moonflux terms:
#
#   keyed event stream -> keyfield -> analytic(lag/latest/changed_col/
#   had_changed/acc_*) -> appended columns
#
# The operator emits one record per input event and keeps per-key state across
# batches/runs. Covered:
#   1. all nine analytic functions over two interleaved keys; null/ignore_null
#      behaviour for LAG and CHANGED_COL; original fields preserved
#   2. state persists across separate pipeline runs (lag history + accumulators)
#   3. a state value written under a different configuration is refused by name
#   4. non-numeric accumulator input is refused by name, with no output
#   5. the operator resolves through the embedded catalog
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p63.XXXXXX)"
PASS=0

fail() { echo "E2E-P63-ANALYTIC FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P63-ANALYTIC PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
ANALYTIC="$ROOT/_build/wasm/debug/build/apps/operator-analytic/operator-analytic.wasm"

cat > "$WORK/columns.json" <<'EOF'
{"columns":[
  {"op":"lag","field":"temperature","offset":1,"ignore_null":true,"as":"prev_temp"},
  {"op":"lag","field":"temperature","offset":1,"ignore_null":false,"as":"prev_temp_raw"},
  {"op":"latest","field":"temperature","as":"latest_temp"},
  {"op":"changed_col","field":"temperature","ignore_null":true,"as":"changed_temp"},
  {"op":"had_changed","fields":["temperature"],"ignore_null":true,"as":"temp_changed"},
  {"op":"acc_sum","field":"amount","as":"total"},
  {"op":"acc_count","field":"amount","as":"n"},
  {"op":"acc_avg","field":"amount","as":"avg"},
  {"op":"acc_max","field":"amount","as":"high"},
  {"op":"acc_min","field":"amount","as":"low"}
]}
EOF

cat > "$WORK/columns-bad.json" <<'EOF'
{"columns":[
  {"op":"lag","field":"temperature","offset":1,"ignore_null":true,"as":"prev_temp"}
]}
EOF

cat > "$WORK/data.jsonl" <<'EOF'
{"point":"a","ts":1,"temperature":20,"amount":10}
{"point":"b","ts":2,"temperature":100,"amount":1}
{"point":"a","ts":3,"temperature":20,"amount":20}
{"point":"a","ts":4,"temperature":25,"amount":30}
{"point":"a","ts":5,"temperature":null,"amount":40}
{"point":"a","ts":6,"temperature":30,"amount":50}
{"point":"b","ts":7,"temperature":100,"amount":2}
EOF

cat > "$WORK/data-persist-1.jsonl" <<'EOF'
{"point":"a","temperature":20,"amount":10}
{"point":"a","temperature":25,"amount":20}
EOF

cat > "$WORK/data-persist-2.jsonl" <<'EOF'
{"point":"a","temperature":30,"amount":30}
EOF

cat > "$WORK/data-nonnumeric.jsonl" <<'EOF'
{"point":"a","temperature":20,"amount":"ten"}
EOF

# write_spec <out> <name> <data> <state topic> <columns file>
write_spec() {
  local out="$1" name="$2" data="$3" state="$4" cols="$5"
  python3 - "$out" "$name" "$data" "$state" "$cols" "$ROOT" "$KEYFIELD" "$ANALYTIC" <<'PY'
import json, sys
out, name, data, state, cols, root, keyfield, analytic = sys.argv[1:]
config = json.load(open(cols, encoding="utf-8"))
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": data},
        "topic": {"name": name + "-in"},
        "state": {"topic": state},
        "transforms": [
            {"type": "wasm", "module": keyfield, "config": {"field": "point"}},
            {"type": "wasm", "module": analytic, "config": config},
        ],
        "sink": {"type": "stdout"},
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
PY
}

# ---- 1. all nine analytic functions, two interleaved keys ----
write_spec "$WORK/spec1.json" "p63-all" "$WORK/data.jsonl" "p63-all-state" "$WORK/columns.json"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec1.json" > "$WORK/out1.txt" 2> "$WORK/err1.txt" ||
  { tail -5 "$WORK/err1.txt" >&2; fail "1: analytic pipeline failed"; }
python3 - "$WORK/out1.txt" <<'PY' || fail "1: analytic results are wrong"
import json, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]

def rec(point, ts, temp, amount, prev, prev_raw, latest, changed, changed_bool,
        total, n, avg, high, low):
    return {
        "point": point, "ts": ts, "temperature": temp, "amount": amount,
        "prev_temp": prev, "prev_temp_raw": prev_raw, "latest_temp": latest,
        "changed_temp": changed, "temp_changed": changed_bool,
        "total": total, "n": n, "avg": avg, "high": high, "low": low,
    }

expected = [
    rec("a", 1, 20, 10, None, None, 20, 20, True, 10, 1, 10, 10, 10),
    rec("b", 2, 100, 1, None, None, 100, 100, True, 1, 1, 1, 1, 1),
    rec("a", 3, 20, 20, 20, 20, 20, None, False, 30, 2, 15, 20, 10),
    rec("a", 4, 25, 30, 20, 20, 25, 25, True, 60, 3, 20, 30, 10),
    rec("a", 5, None, 40, 25, 25, 25, None, False, 100, 4, 25, 40, 10),
    rec("a", 6, 30, 50, 25, None, 30, 30, True, 150, 5, 30, 50, 10),
    rec("b", 7, 100, 2, 100, 100, 100, None, False, 3, 2, 1.5, 2, 1),
]
assert rows == expected, "\n".join(
    f"row {i}: got {row!r}\n          want {want!r}"
    for i, (row, want) in enumerate(zip(rows, expected)) if row != want
) or f"got {len(rows)} rows, want {len(expected)}"
PY
pass "1. lag/latest/changed_col/had_changed/acc_sum/max/min/count/avg over interleaved keys; null policies and originals are correct"

# ---- 2. state persists across separate pipeline runs ----
write_spec "$WORK/spec2a.json" "p63-persist-1" "$WORK/data-persist-1.jsonl" "p63-persist-state" "$WORK/columns.json"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec2a.json" > "$WORK/out2a.txt" 2> "$WORK/err2a.txt" ||
  { tail -5 "$WORK/err2a.txt" >&2; fail "2: first persistent run failed"; }
write_spec "$WORK/spec2b.json" "p63-persist-1" "$WORK/data-persist-2.jsonl" "p63-persist-state" "$WORK/columns.json"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec2b.json" > "$WORK/out2b.txt" 2> "$WORK/err2b.txt" ||
  { tail -5 "$WORK/err2b.txt" >&2; fail "2: second persistent run failed"; }
python3 - "$WORK/out2b.txt" <<'PY' || fail "2: persisted analytic state is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
r = rows[0]
want = {"point": "a", "temperature": 30, "amount": 30,
        "prev_temp": 25, "prev_temp_raw": 25, "latest_temp": 30,
        "changed_temp": 30, "temp_changed": True,
        "total": 60, "n": 3, "avg": 20, "high": 30, "low": 10}
assert r == want, f"got {r!r}, want {want!r}"
PY
pass "2. state persisted across separate runs: lag history and accumulators continued (total 60, n 3, avg 20)"

# ---- 3. a different configuration cannot reinterpret existing state ----
write_spec "$WORK/spec2c.json" "p63-persist-1" "$WORK/data-persist-1.jsonl" "p63-persist-state" "$WORK/columns-bad.json"
if "$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec2c.json" > "$WORK/out2c.txt" 2> "$WORK/err2c.txt"; then
  fail "3: state written under another configuration was accepted"
fi
grep -q "analytic state was written for a different configuration" "$WORK/err2c.txt" ||
  { tail -5 "$WORK/err2c.txt" >&2; fail "3: refusal does not name the state/config mismatch"; }
[ ! -s "$WORK/out2c.txt" ] || fail "3: a mismatched state batch still emitted records"
pass "3. state value written under another analytic config is refused by name, with no output"

# ---- 4. non-numeric accumulator input is refused by name, no output ----
write_spec "$WORK/spec4.json" "p63-nonnumeric" "$WORK/data-nonnumeric.jsonl" "p63-nonnumeric-state" "$WORK/columns.json"
if "$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec4.json" > "$WORK/out4.txt" 2> "$WORK/err4.txt"; then
  fail "4: non-numeric accumulator input was accepted"
fi
grep -q "must be numeric or null" "$WORK/err4.txt" ||
  { tail -5 "$WORK/err4.txt" >&2; fail "4: refusal does not name the numeric field constraint"; }
[ ! -s "$WORK/out4.txt" ] || fail "4: failing analytic batch still emitted records"
pass "4. non-numeric accumulator input refused by name; the failed batch emitted nothing"

# ---- 5. catalog/operator surface ----
"$EXE" operator list > "$WORK/oplist.txt" 2>&1 || fail "5: operator list failed"
grep -q "operator-analytic	builtin	std.analytic@1.0.0	stateful	builtin" "$WORK/oplist.txt" ||
  { cat "$WORK/oplist.txt" >&2; fail "5: std.analytic missing from operator list/catalog"; }
pass "5. operator list resolves std.analytic@1.0.0 as a compiled-in builtin"

echo "E2E-P63-ANALYTIC: $PASS passed"
