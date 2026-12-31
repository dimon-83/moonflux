#!/bin/bash
# E2E-P64-WINDOWS: std.aggregate window family — hopping, session, count in
# addition to the tumbling window covered by e2e-p62.
#
#   keyed event stream -> keyfield -> aggregate(window=hopping|session|count)
#
# Covered:
#   1. hopping: overlapping [S, S+window_ms) windows, S = k*hop_ms; a window
#      closes when the watermark reaches its end; trailing window not emitted
#   2. hopping state survives across separate pipeline runs (same state topic)
#   3. hopping late record (belongs to a closed window) refused by name
#   4. session: gap-based close at last_ts+gap_ms and max-duration close at
#      start+max_ms; the closing row starts the next session
#   5. session late record refused by name
#   6. count: tumbling (interval == size) and sliding (interval < size) windows
#      over row sequence numbers; no time field involved
#   7. state written under a different aggregate configuration is refused
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p64.XXXXXX)"
PASS=0

fail() { echo "E2E-P64-WINDOWS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P64-WINDOWS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
AGG="$ROOT/_build/wasm/debug/build/apps/operator-aggregate/operator-aggregate.wasm"

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]

def write(name, rows):
    with open(f"{w}/{name}.jsonl", "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")

# hopping: hop_ms=2500, window_ms=5000; values v = ts//1000 + 1
hop_ts = [0, 1000, 2000, 3000, 4000, 5000, 6000, 7000, 7500, 10000, 12500]
write("hop", [{"point": "h", "ts": ts, "v": ts // 1000 + 1} for ts in hop_ts])

# session: gap_ms=2000, max_ms=6000; values v = ts//1000 + 1
sess_ts = [0, 1000, 5000, 6000, 9000, 12000, 12100, 18500, 20000, 21000, 25000]
write("sess", [{"point": "s", "ts": ts, "v": ts // 1000 + 1} for ts in sess_ts])

# count: five rows, v 1..5
write("cnt", [{"point": "c", "v": v} for v in [1, 2, 3, 4, 5]])

# late rows for hopping and session
write("hop-late", [{"point": "h", "ts": ts, "v": 1} for ts in [0, 5000, 6000, 1000]])
write("sess-late", [{"point": "s", "ts": ts, "v": 1} for ts in [0, 5000, 1000]])
PY

# write_spec <out> <name> <data> <state topic> <config json>
write_spec() {
  local out="$1" name="$2" data="$3" state="$4" config="$5"
  python3 - "$out" "$name" "$data" "$state" "$config" "$KEYFIELD" "$AGG" "$ROOT" <<'PY'
import json, sys
out, name, data, state, config, keyfield, agg, root = sys.argv[1:]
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
            {"type": "wasm", "module": agg, "config": json.loads(config)},
        ],
        "sink": {"type": "stdout"},
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
PY
}

AGGS='[{"op":"count","as":"count"},{"op":"sum","field":"v","as":"sum"},{"op":"avg","field":"v","as":"avg"},{"op":"max","field":"v","as":"max"},{"op":"min","field":"v","as":"min"}]'

# ---- 1. hopping overlapping windows ----
HOP_CFG="{\"window\":\"hopping\",\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"window_ms\":5000,\"hop_ms\":2500,\"late\":\"reject\",\"aggregates\":$AGGS}"
write_spec "$WORK/spec-hop.json" "p64-hop" "$WORK/hop.jsonl" "p64-hop-state" "$HOP_CFG"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec-hop.json" > "$WORK/out-hop.txt" 2> "$WORK/err-hop.txt" ||
  { tail -5 "$WORK/err-hop.txt" >&2; fail "1: hopping pipeline failed"; }
python3 - "$WORK/out-hop.txt" <<'PY' || fail "1: hopping windows are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"window_start": 0, "window_end": 5000, "group": "h", "count": 5, "sum": 15, "avg": 3, "max": 5, "min": 1},
    {"window_start": 2500, "window_end": 7500, "group": "h", "count": 5, "sum": 30, "avg": 6, "max": 8, "min": 4},
    {"window_start": 5000, "window_end": 10000, "group": "h", "count": 4, "sum": 29, "avg": 7.25, "max": 8, "min": 6},
    {"window_start": 7500, "window_end": 12500, "group": "h", "count": 2, "sum": 19, "avg": 9.5, "max": 11, "min": 8},
]
assert rows == want, f"\ngot  {rows!r}\nwant {want!r}"
PY
pass "1. hopping emitted overlapping windows 0/2500/5000/7500 with correct aggregates; trailing window 10000 stayed open"

# ---- 2. hopping state survives across separate pipeline runs ----
head -n 7 "$WORK/hop.jsonl" > "$WORK/hop-part1.jsonl"
tail -n +8 "$WORK/hop.jsonl" > "$WORK/hop-part2.jsonl"
write_spec "$WORK/spec-hop1.json" "p64-hop-split" "$WORK/hop-part1.jsonl" "p64-hop-split-state" "$HOP_CFG"
write_spec "$WORK/spec-hop2.json" "p64-hop-split" "$WORK/hop-part2.jsonl" "p64-hop-split-state" "$HOP_CFG"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec-hop1.json" > "$WORK/out-hop1.txt" 2> "$WORK/err-hop1.txt" ||
  { tail -5 "$WORK/err-hop1.txt" >&2; fail "2: hopping first run failed"; }
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec-hop2.json" > "$WORK/out-hop2.txt" 2> "$WORK/err-hop2.txt" ||
  { tail -5 "$WORK/err-hop2.txt" >&2; fail "2: hopping second run failed"; }
python3 - "$WORK/out-hop.txt" "$WORK/out-hop1.txt" "$WORK/out-hop2.txt" <<'PY' || fail "2: split hopping runs differ from one run"
import json, sys
def rows(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
whole, p1, p2 = rows(sys.argv[1]), rows(sys.argv[2]), rows(sys.argv[3])
assert p1 + p2 == whole, f"split runs {p1 + p2!r} != whole {whole!r}"
PY
pass "2. hopping state survived across two runs; split output equals the single-run output"

# ---- 3. hopping late row refused by name ----
write_spec "$WORK/spec-hop-late.json" "p64-hop-late" "$WORK/hop-late.jsonl" "p64-hop-late-state" "$HOP_CFG"
if "$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-hop-late.json" > "$WORK/out-hop-late.txt" 2> "$WORK/err-hop-late.txt"; then
  fail "3: hopping accepted a row belonging to a closed window"
fi
grep -q "late record" "$WORK/err-hop-late.txt" ||
  { tail -5 "$WORK/err-hop-late.txt" >&2; fail "3: hopping late refusal is not named"; }
[ ! -s "$WORK/out-hop-late.txt" ] || fail "3: hopping late batch still emitted windows"
pass "3. hopping row belonging to a closed window refused by name, with no output"

# ---- 4. session windows: gap and max-duration closes ----
SESS_CFG="{\"window\":\"session\",\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"gap_ms\":2000,\"max_ms\":6000,\"late\":\"reject\",\"aggregates\":$AGGS}"
write_spec "$WORK/spec-sess.json" "p64-sess" "$WORK/sess.jsonl" "p64-sess-state" "$SESS_CFG"
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec-sess.json" > "$WORK/out-sess.txt" 2> "$WORK/err-sess.txt" ||
  { tail -5 "$WORK/err-sess.txt" >&2; fail "4: session pipeline failed"; }
python3 - "$WORK/out-sess.txt" <<'PY' || fail "4: session windows are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"window_start": 0, "window_end": 3000, "group": "s", "count": 2, "sum": 3, "avg": 1.5, "max": 2, "min": 1},
    {"window_start": 5000, "window_end": 8000, "group": "s", "count": 2, "sum": 13, "avg": 6.5, "max": 7, "min": 6},
    {"window_start": 9000, "window_end": 11000, "group": "s", "count": 1, "sum": 10, "avg": 10, "max": 10, "min": 10},
    {"window_start": 12000, "window_end": 18000, "group": "s", "count": 2, "sum": 26, "avg": 13, "max": 13, "min": 13},
    {"window_start": 18500, "window_end": 24500, "group": "s", "count": 3, "sum": 62, "avg": 20.666666666666668, "max": 22, "min": 19},
]
assert rows == want, f"\ngot  {rows!r}\nwant {want!r}"
PY
pass "4. session closed on gap (end=last+gap_ms) and on max duration (end=start+max_ms); the closing row started the next session"

# ---- 5. session late row refused by name ----
write_spec "$WORK/spec-sess-late.json" "p64-sess-late" "$WORK/sess-late.jsonl" "p64-sess-late-state" "$SESS_CFG"
if "$EXE" pipeline run --data-dir "$WORK/d5" --spec "$WORK/spec-sess-late.json" > "$WORK/out-sess-late.txt" 2> "$WORK/err-sess-late.txt"; then
  fail "5: session accepted an out-of-order row"
fi
grep -q "late record" "$WORK/err-sess-late.txt" ||
  { tail -5 "$WORK/err-sess-late.txt" >&2; fail "5: session late refusal is not named"; }
[ ! -s "$WORK/out-sess-late.txt" ] || fail "5: session late batch still emitted windows"
pass "5. session out-of-order row refused by name, with no output"

# ---- 6. count windows: tumbling and sliding ----
CNT_TUMBLE_CFG="{\"window\":\"count\",\"count_size\":2,\"count_interval\":2,\"aggregates\":$AGGS}"
write_spec "$WORK/spec-cnt-tumble.json" "p64-cnt-tumble" "$WORK/cnt.jsonl" "p64-cnt-tumble-state" "$CNT_TUMBLE_CFG"
"$EXE" pipeline run --data-dir "$WORK/d6" --spec "$WORK/spec-cnt-tumble.json" > "$WORK/out-cnt-tumble.txt" 2> "$WORK/err-cnt-tumble.txt" ||
  { tail -5 "$WORK/err-cnt-tumble.txt" >&2; fail "6: tumbling count pipeline failed"; }
CNT_SLIDE_CFG="{\"window\":\"count\",\"count_size\":3,\"count_interval\":1,\"aggregates\":$AGGS}"
write_spec "$WORK/spec-cnt-slide.json" "p64-cnt-slide" "$WORK/cnt.jsonl" "p64-cnt-slide-state" "$CNT_SLIDE_CFG"
"$EXE" pipeline run --data-dir "$WORK/d6" --spec "$WORK/spec-cnt-slide.json" > "$WORK/out-cnt-slide.txt" 2> "$WORK/err-cnt-slide.txt" ||
  { tail -5 "$WORK/err-cnt-slide.txt" >&2; fail "6: sliding count pipeline failed"; }
python3 - "$WORK/out-cnt-tumble.txt" "$WORK/out-cnt-slide.txt" <<'PY' || fail "6: count windows are wrong"
import json, sys
def rows(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
def win(start, end, count, sum_, avg, mx, mn):
    return {"window_start": start, "window_end": end, "group": "c", "count": count, "sum": sum_, "avg": avg, "max": mx, "min": mn}
tumble = rows(sys.argv[1])
want_tumble = [win(0, 2, 2, 3, 1.5, 2, 1), win(2, 4, 2, 7, 3.5, 4, 3)]
assert tumble == want_tumble, f"tumbling: got {tumble!r}, want {want_tumble!r}"
slide = rows(sys.argv[2])
want_slide = [win(0, 3, 3, 6, 2, 3, 1), win(1, 4, 3, 9, 3, 4, 2), win(2, 5, 3, 12, 4, 5, 3)]
assert slide == want_slide, f"sliding: got {slide!r}, want {want_slide!r}"
PY
pass "6. count windows: tumbling [0,2),[2,4) and sliding [0,3),[1,4),[2,5) over row sequence numbers"

# ---- 7. state under a different aggregate config is refused by name ----
HOP_CFG_OTHER="{\"window\":\"hopping\",\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"window_ms\":5000,\"hop_ms\":1000,\"late\":\"reject\",\"aggregates\":$AGGS}"
write_spec "$WORK/spec-hop-other.json" "p64-hop" "$WORK/hop.jsonl" "p64-hop-state" "$HOP_CFG_OTHER"
if "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec-hop-other.json" > "$WORK/out-hop-other.txt" 2> "$WORK/err-hop-other.txt"; then
  fail "7: state written under another hopping config was accepted"
fi
grep -q "aggregate state was written for a different configuration" "$WORK/err-hop-other.txt" ||
  { tail -5 "$WORK/err-hop-other.txt" >&2; fail "7: config-mismatch refusal is not named"; }
[ ! -s "$WORK/out-hop-other.txt" ] || fail "7: mismatched state batch still emitted windows"
pass "7. state written under another window configuration refused by name, with no output"

echo "E2E-P64-WINDOWS: $PASS passed"
