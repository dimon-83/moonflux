#!/bin/bash
# E2E-P62-AGGREGATE: std.aggregate (event-time tumbling window) — the eKuiper
# Getting Started shape in moonflux terms:
#
#   sensor stream -> keyfield -> aggregate(count, avg(temp), max(humidity))
#   -> HAVING avg_temp > 30 (ordinal operator-predicate) -> stdout
#
# The operator emits one record per closed window; the active window closes only
# when a row for a later window arrives (no clock / no idle timer). Covered:
#   1. window 0..5000: 3 rows -> count=3, avg_temp=32, max_hum=90; HAVING passes
#   2. without HAVING: window 0 and window 5000 both emit, the last partial
#      window is not emitted (data-driven close)
#   3. per-key state: two groups close independently
#   4. late row (older window) is refused by name, not counted
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p62.XXXXXX)"
PASS=0

fail() { echo "E2E-P62-AGGREGATE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P62-AGGREGATE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
AGG="$ROOT/_build/wasm/debug/build/apps/operator-aggregate/operator-aggregate.wasm"
PRED="$ROOT/_build/wasm/debug/build/apps/operator-predicate/operator-predicate.wasm"

cat > "$WORK/data.jsonl" <<'EOF'
{"point":"demo","temperature":30,"humidity":80,"ts":0}
{"point":"demo","temperature":32,"humidity":90,"ts":1000}
{"point":"demo","temperature":34,"humidity":70,"ts":2000}
{"point":"demo","temperature":20,"humidity":60,"ts":5000}
{"point":"demo","temperature":22,"humidity":65,"ts":6000}
{"point":"demo","temperature":24,"humidity":70,"ts":7000}
{"point":"demo","temperature":10,"humidity":10,"ts":10000}
EOF

cat > "$WORK/data-multi.jsonl" <<'EOF'
{"point":"a","temperature":30,"humidity":80,"ts":0}
{"point":"b","temperature":40,"humidity":60,"ts":1000}
{"point":"a","temperature":32,"humidity":90,"ts":1000}
{"point":"b","temperature":42,"humidity":70,"ts":2000}
{"point":"a","temperature":50,"humidity":50,"ts":5000}
{"point":"b","temperature":60,"humidity":40,"ts":6000}
EOF

cat > "$WORK/data-late.jsonl" <<'EOF'
{"point":"demo","temperature":30,"humidity":80,"ts":6000}
{"point":"demo","temperature":31,"humidity":81,"ts":1000}
EOF

# make_spec <name> <data> <state topic> <with_having 0|1>
make_spec() {
  local name="$1" data="$2" state="$3" having="$4"
  local pred=""
  if [ "$having" = "1" ]; then
    pred=",
      {\"type\": \"wasm\", \"module\": \"$PRED\", \"config\": {\"field\": \"avg_temp\", \"op\": \"gt\", \"value\": 30, \"missing\": \"drop\"}}"
  fi
  cat > "$WORK/$name.json" <<EOF
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "$name"},
  "spec": {
    "source": {"type": "file", "path": "$data"},
    "topic": {"name": "$name-in"},
    "state": {"topic": "$state"},
    "transforms": [
      {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "point"}},
      {"type": "wasm", "module": "$AGG", "config": {
        "time_field": "ts", "time_format": "epoch_ms", "window_ms": 5000, "late": "reject",
        "aggregates": [
          {"op": "count", "as": "count"},
          {"op": "avg", "field": "temperature", "as": "avg_temp"},
          {"op": "max", "field": "humidity", "as": "max_hum"}
        ]
      }}$pred
    ],
    "sink": {"type": "stdout"}
  }
}
EOF
}

# ---- 1. eKuiper Getting Started shape: window aggregate + HAVING ----
make_spec "p62-having" "$WORK/data.jsonl" "p62-having-state" 1
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/p62-having.json" > "$WORK/out1.txt" 2> "$WORK/err1.txt" ||
  { tail -5 "$WORK/err1.txt" >&2; fail "1: having pipeline failed"; }
python3 - "$WORK/out1.txt" <<'PY' || fail "1: HAVING result is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, f"expected exactly 1 window above HAVING, got {len(rows)}: {rows}"
r = rows[0]
assert r["window_start"] == 0 and r["window_end"] == 5000 and r["group"] == "demo", r
assert r["count"] == 3 and r["avg_temp"] == 32 and r["max_hum"] == 90, r
PY
pass "1. tumbling window aggregate (count/avg/max) + HAVING avg_temp > 30 emitted exactly the hot window"

# ---- 2. without HAVING both complete windows emit; the trailing partial window does not ----
make_spec "p62-all" "$WORK/data.jsonl" "p62-all-state" 0
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/p62-all.json" > "$WORK/out2.txt" 2> "$WORK/err2.txt" ||
  { tail -5 "$WORK/err2.txt" >&2; fail "2: full aggregate pipeline failed"; }
python3 - "$WORK/out2.txt" <<'PY' || fail "2: aggregate windows are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 2, f"expected 2 closed windows, got {len(rows)}: {rows}"
a, b = rows
assert (a["window_start"], a["window_end"], a["group"], a["count"], a["avg_temp"], a["max_hum"]) == (0, 5000, "demo", 3, 32, 90), a
assert (b["window_start"], b["window_end"], b["group"], b["count"], b["avg_temp"], b["max_hum"]) == (5000, 10000, "demo", 3, 22, 70), b
PY
pass "2. data-driven close emitted both completed windows, and the unclosed trailing window emitted nothing"

# ---- 3. per-key windows close independently ----
make_spec "p62-multi" "$WORK/data-multi.jsonl" "p62-multi-state" 0
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/p62-multi.json" > "$WORK/out3.txt" 2> "$WORK/err3.txt" ||
  { tail -5 "$WORK/err3.txt" >&2; fail "3: multi-group aggregate failed"; }
python3 - "$WORK/out3.txt" <<'PY' || fail "3: multi-group aggregate results are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
by_group = {r["group"]: r for r in rows}
assert set(by_group) == {"a", "b"}, rows
assert by_group["a"]["count"] == 2 and by_group["a"]["avg_temp"] == 31 and by_group["a"]["max_hum"] == 90, by_group["a"]
assert by_group["b"]["count"] == 2 and by_group["b"]["avg_temp"] == 41 and by_group["b"]["max_hum"] == 70, by_group["b"]
PY
pass "3. per-key state: groups a and b closed their own windows with independent aggregates"

# ---- 4. late row is refused by name ----
make_spec "p62-late" "$WORK/data-late.jsonl" "p62-late-state" 0
if "$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/p62-late.json" > "$WORK/out4.txt" 2> "$WORK/err4.txt"; then
  fail "4: late row was accepted"
fi
grep -q "late record" "$WORK/err4.txt" || { tail -5 "$WORK/err4.txt" >&2; fail "4: refusal does not name late record"; }
[ ! -s "$WORK/out4.txt" ] || fail "4: a late batch emitted a window"
pass "4. row older than the active window refused by name (late=reject); no window emitted"

# ---- 5. catalog/operator surface ----
"$EXE" operator list > "$WORK/oplist.txt" 2>&1 || fail "5: operator list failed"
grep -q "operator-aggregate	ok	std.aggregate@1.0.0	stateful" "$WORK/oplist.txt" ||
  { cat "$WORK/oplist.txt" >&2; fail "5: std.aggregate missing from operator list/catalog"; }
pass "5. operator list resolves std.aggregate@1.0.0 through the embedded catalog"

echo "E2E-P62-AGGREGATE: $PASS passed"
