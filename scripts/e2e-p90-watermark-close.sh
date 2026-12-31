#!/bin/bash
# E2E-P90-WATERMARK-CLOSE:
#   1. explicit end-of-input flush (`watermark.eof_flush:true`) closes the
#      trailing tumbling window when a finite file source is exhausted.
#   2. default (no watermark policy) keeps the old data-driven behavior: the
#      trailing window stays open.
#   3. host idle policy (`watermark.idle_ms:300`) emits an explicit watermark
#      after the stream goes quiet and closes the window on a live topic source.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p90.XXXXXX)"
PASS=0
RUN_PID=""
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() { echo "E2E-P90-WATERMARK-CLOSE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P90-WATERMARK-CLOSE PASS: $*"; PASS=$((PASS + 1)); }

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

make_file_spec() { # out, name, watermark-json-or-empty
  local out="$1" name="$2" wm="$3"
  local wm_part=""
  if [ -n "$wm" ]; then wm_part=", \"watermark\": $wm"; fi
  cat > "$out" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "$name"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "$name-in"},
    "state": {"topic": "$name-state"},
    "transforms": [
      {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "id"}},
      {"type": "wasm", "module": "$AGG", "config": {
        "window": "tumbling", "time_field": "ts", "time_format": "epoch_ms",
        "window_ms": 1000, "late": "reject",
        "aggregates": [{"op": "count", "as": "cnt"}, {"op": "avg", "field": "value", "as": "avg"}]
      }}
    ],
    "sink": {"type": "stdout"}$wm_part
  }
}
JSON
}

# ---- 1. EOF flush ----
make_file_spec "$WORK/eof.json" "p90-eof" '{"eof_flush":true}'
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/eof.json" > "$WORK/out1.txt" 2> "$WORK/err1.txt" ||
  { tail -10 "$WORK/err1.txt" >&2; fail "1: eof_flush pipeline failed"; }
python3 - "$WORK/out1.txt" <<'PY' || fail "1: eof_flush result is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 2, rows
assert (rows[0]["window_start"], rows[0]["window_end"], rows[0]["cnt"], rows[0]["avg"]) == (0, 1000, 2, 20), rows
assert (rows[1]["window_start"], rows[1]["window_end"], rows[1]["cnt"], rows[1]["avg"]) == (1000, 2000, 1, 50), rows
PY
pass "1. watermark.eof_flush closed the trailing window 1000..2000 on file EOF"

# ---- 2. default: no EOF flush ----
make_file_spec "$WORK/noeof.json" "p90-noeof" ""
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/noeof.json" > "$WORK/out2.txt" 2> "$WORK/err2.txt" ||
  { tail -10 "$WORK/err2.txt" >&2; fail "2: default pipeline failed"; }
python3 - "$WORK/out2.txt" <<'PY' || fail "2: default behavior unexpectedly flushed the trailing window"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1 and rows[0]["window_start"] == 0 and rows[0]["window_end"] == 1000, rows
PY
pass "2. without a watermark policy the trailing window stays open (old data-driven behavior)"

# ---- 3. host idle watermark on a streaming topic source ----
printf '{"id":"a","value":10,"ts":0}\n{"id":"a","value":30,"ts":500}\n' > "$WORK/in3.jsonl"
"$EXE" produce --topic p90-in --file "$WORK/in3.jsonl" --data-dir "$WORK/d3" > /dev/null 2>&1 ||
  fail "3: produce p90-in failed"
make_file_spec "$WORK/idle.json" "p90-idle" '{"idle_ms":300}'
# Retarget the spec at the live topic source.
python3 - "$WORK/idle.json" "$WORK" <<'PY'
import json, sys
p = sys.argv[1]
f = json.load(open(p))
f["spec"]["source"] = {"type": "topic", "name": "p90-in", "from": "beginning"}
f["spec"]["topic"]["name"] = "p90-in"
json.dump(f, open(p, "w"), indent=2)
PY
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/idle.json" > "$WORK/out3.txt" 2> "$WORK/err3.txt" &
RUN_PID=$!
OUT=""
for i in $(seq 1 160); do
  OUT="$(grep -m1 '"window_end":1000' "$WORK/out3.txt" 2>/dev/null || true)"
  [ -n "$OUT" ] && break
  sleep 0.1
done
if [ -z "$OUT" ]; then
  kill -TERM "$RUN_PID" 2>/dev/null || true
  tail -15 "$WORK/err3.txt" >&2
  fail "3: idle watermark did not close the open window"
fi
kill -TERM "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
python3 - "$WORK/out3.txt" <<'PY' || fail "3: idle watermark result is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows, rows
r = rows[0]
assert (r["window_start"], r["window_end"], r["cnt"], r["avg"]) == (0, 1000, 2, 20), r
PY
pass "3. host idle watermark closed the open window on the live topic stream (count 2, avg 20)"

echo "E2E-P90-WATERMARK-CLOSE: $PASS passed"
