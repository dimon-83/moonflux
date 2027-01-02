#!/bin/bash
# E2E-P186-AGGREGATE-ROLLING: std.aggregate native scalar rolling primitives.
#
# The benchmark's factor stage built 60-row collect arrays and then ran mbel
# higher-order expressions over them. P1 adds per-output `span` plus
# mad/mse/slope/argmax/argmin/lag so count/sliding windows can emit scalars:
#
#   1. count window: builtin and wasm produce identical output and state-topic
#      records (MOONFLUX_OP_BATCH_RECORDS=2), with known values for span,
#      lag, mad/mse/slope, argmax/argmin, collect and old scalar ops
#   2. split-run recovery: a 4-row run followed by a 4-row run on the same
#      state dir matches a single 8-row run, byte for byte
#   3. sliding window: per-row rolling columns respect span over retained rows
#   4. invalid rolling configs are refused by name (rolling op on tumbling,
#      span > count_size, offset on non-lag, span 0), and the wasm guest
#      refuses a rolling config on tumbling too
#   5. white-box aggregate config/value tests pass
#
# Runs after scripts/build-operators.sh (wasm guest must be built).
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
VECTOR="$ROOT/scripts/testdata/aggregate-rolling-vectors.jsonl"
[ -f "$VECTOR" ] || { echo "missing fixture $VECTOR" >&2; exit 1; }
WASM="$ROOT/_build/wasm/debug/build/apps/operator-aggregate/operator-aggregate.wasm"
[ -f "$WASM" ] || { echo "missing $WASM (run scripts/build-operators.sh)" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p186.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0
fail() { echo "E2E-P186-AGGREGATE-ROLLING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P186-AGGREGATE-ROLLING PASS: $*"; PASS=$((PASS + 1)); }

run_spec() { # spec data-dir out-file [batch]
  local batch="${4:-2}"
  env MOONFLUX_OP_BATCH_RECORDS="$batch" "$EXE" pipeline run \
    --spec "$1" --data-dir "$2" > "$3" 2> "$3.err"
}
state_of() {
  "$EXE" consume --topic st --from 0 --data-dir "$1" 2>/dev/null | cut -f1,3,4
}

# ---- specs and fixtures --------------------------------------------------
python3 - "$WORK" "$VECTOR" "$WASM" <<'PY'
import json, sys

work, vector, wasm = sys.argv[1], sys.argv[2], sys.argv[3]
lines = [l.strip() for l in open(vector, encoding="utf-8") if l.strip()]
assert len(lines) == 8, len(lines)
open(f"{work}/part1.jsonl", "w", encoding="utf-8").write("\n".join(lines[:4]) + "\n")
open(f"{work}/part2.jsonl", "w", encoding="utf-8").write("\n".join(lines[4:]) + "\n")

KEY = {"type": "mbel-record", "key": "\"a\""}
cfg = {
    "window": "count",
    "count_size": 5,
    "count_interval": 1,
    "aggregates": [
        {"op": "count", "as": "rows"},
        {"op": "count", "field": "x", "as": "nx"},
        {"op": "avg", "field": "x", "as": "avg2", "span": 2},
        {"op": "sum", "field": "x", "as": "sum3", "span": 3},
        {"op": "min", "field": "x", "as": "min2", "span": 2},
        {"op": "max", "field": "x", "as": "max2", "span": 2},
        {"op": "lag", "field": "x", "as": "lag0", "offset": 0},
        {"op": "lag", "field": "x", "as": "lag1", "offset": 1},
        {"op": "mad", "field": "x", "as": "mad3", "span": 3},
        {"op": "mse", "field": "x", "as": "mse3", "span": 3},
        {"op": "slope", "field": "x", "as": "slope3", "span": 3},
        {"op": "argmax", "field": "x", "as": "amax3", "span": 3},
        {"op": "argmin", "field": "x", "as": "amin3", "span": 3},
        {"op": "last_value", "field": "x", "as": "last"},
        {"op": "collect", "field": "x", "as": "coll2", "span": 2},
    ],
}
slide_cfg = {
    "window": "sliding",
    "time_field": "ts",
    "time_format": "epoch_ms",
    "window_ms": 250,
    "aggregates": [
        {"op": "count", "as": "rows"},
        {"op": "avg", "field": "x", "as": "avg2", "span": 2},
        {"op": "mad", "field": "x", "as": "mad3", "span": 3},
        {"op": "sum", "field": "x", "as": "sum3", "span": 3},
        {"op": "lag", "field": "x", "as": "lag1", "offset": 1},
    ],
}

def pipeline(name, source, state, mode, config):
    op = (
        {"type": "wasm", "module": wasm, "config": config}
        if mode == "wasm"
        else {"type": "builtin", "operator": "std.aggregate@1.0.0", "config": config}
    )
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": source},
            "topic": {"name": name + "-in"},
            "state": {"topic": "st"},
            "transforms": [KEY, op],
            "sink": {"type": "stdout"},
        },
    }

def write(name, obj):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)

# Same pipeline name for builtin/wasm/single/split so state keys match.
write("builtin.json", pipeline("roll-gate", vector, "st", "builtin", cfg))
write("wasm.json", pipeline("roll-gate", vector, "st", "wasm", cfg))
write("part1.json", pipeline("roll-gate", f"{work}/part1.jsonl", "st", "builtin", cfg))
write("part2.json", pipeline("roll-gate", f"{work}/part2.jsonl", "st", "builtin", cfg))
write("slide.json", pipeline("roll-gate", vector, "st", "builtin", slide_cfg))

bad_cases = {
    "tumbling": (
        {
            "window": "tumbling",
            "time_field": "ts",
            "time_format": "epoch_ms",
            "window_ms": 5000,
            "aggregates": [{"op": "mad", "field": "x", "as": "m"}],
        },
        "require window count or sliding",
    ),
    "spanbig": (
        {
            "window": "count",
            "count_size": 5,
            "count_interval": 1,
            "aggregates": [{"op": "avg", "field": "x", "as": "a", "span": 6}],
        },
        "span must be at most count_size (5)",
    ),
    "offsetavg": (
        {
            "window": "count",
            "count_size": 5,
            "count_interval": 1,
            "aggregates": [{"op": "avg", "field": "x", "as": "a", "offset": 2}],
        },
        "offset is only allowed for lag",
    ),
    "span0": (
        {
            "window": "count",
            "count_size": 5,
            "count_interval": 1,
            "aggregates": [{"op": "avg", "field": "x", "as": "a", "span": 0}],
        },
        "span must be an integer between 1 and 1024",
    ),
}
for name, (bcfg, _needle) in bad_cases.items():
    write(f"bad-{name}.json", pipeline("bad-" + name, vector, "st", "builtin", bcfg))
write(
    "bad-wasm.json",
    pipeline(
        "bad-wasm",
        vector,
        "st",
        "wasm",
        bad_cases["tumbling"][0],
    ),
)
PY

# ---- 1. count window: builtin vs wasm, output + state + known values ----
run_spec "$WORK/builtin.json" "$WORK/dan-b" "$WORK/b.out" 2 ||
  { cat "$WORK/b.out.err" >&2; fail "1: builtin rolling count run failed"; }
run_spec "$WORK/wasm.json" "$WORK/dan-w" "$WORK/w.out" 2 ||
  { cat "$WORK/w.out.err" >&2; fail "1: wasm rolling count run failed"; }
[ "$(wc -l < "$WORK/b.out" | tr -d ' ')" = "4" ] ||
  fail "1: count_size=5 over 8 rows should emit 4 windows"
diff -u "$WORK/w.out" "$WORK/b.out" || fail "1: builtin rolling output differs from wasm"
state_of "$WORK/dan-b" > "$WORK/b.state"
state_of "$WORK/dan-w" > "$WORK/w.state"
diff -u "$WORK/w.state" "$WORK/b.state" || fail "1: builtin rolling state differs from wasm"
python3 - "$WORK/b.out" "$WORK/b.state" <<'PY' || fail "1: rolling count values or state signature are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 4, rows
assert rows[0]["window_start"] == 0 and rows[0]["window_end"] == 5, rows[0]
r = rows[0]
assert (r["rows"], r["nx"], r["avg2"], r["sum3"], r["min2"], r["max2"]) == (5, 5, 4.5, 12, 4, 5), r
assert (r["lag0"], r["lag1"], r["slope3"], r["amax3"], r["amin3"], r["last"]) == (5, 4, 1, 2, 0, 5), r
assert math.isclose(r["mad3"], 2.0 / 3.0, abs_tol=1e-12), r
assert math.isclose(r["mse3"], 2.0 / 3.0, abs_tol=1e-12), r
assert r["coll2"] == [4, 5], r
r = rows[3]
assert (r["rows"], r["nx"], r["avg2"], r["sum3"], r["min2"], r["max2"]) == (5, 5, 7.5, 21, 7, 8), r
assert (r["lag0"], r["lag1"], r["slope3"], r["amax3"], r["amin3"], r["last"]) == (8, 7, 1, 2, 0, 8), r
assert math.isclose(r["mad3"], 2.0 / 3.0, abs_tol=1e-12), r
assert r["coll2"] == [7, 8], r

state_lines = [l for l in open(sys.argv[2], encoding="utf-8") if l.strip()]
assert len(state_lines) >= 2, state_lines
parts = state_lines[-1].rstrip("\n").split("\t")
assert len(parts) == 3, parts
value = json.loads(parts[2])
# Decision 310 raised the aggregate state to v6 (adds last_ts for event-time
# key TTL); count windows still carry no TTL policy, so the version is the
# only expected change. v5 was stale here since that decision.
assert value["v"] == 6 and value["mode"] == "count", value
sig = value["sig"]
for needle in [
    "|ext|count::rows",
    "avg:x:avg2:span:2",
    "lag:x:lag1:offset:1",
    "mad:x:mad3:span:3",
    "argmax:x:amax3:span:3",
    "collect:x:coll2:span:2",
]:
    assert needle in sig, (needle, sig)
assert value["events"][-1] == [8], value
PY
pass "1. builtin and wasm rolling count windows emit identical output/state with known values"

# ---- 2. split-run state recovery -----------------------------------------
run_spec "$WORK/builtin.json" "$WORK/d-single" "$WORK/single.out" 2 ||
  { cat "$WORK/single.out.err" >&2; fail "2: single rolling run failed"; }
run_spec "$WORK/part1.json" "$WORK/d-split" "$WORK/split1.out" 2 ||
  { cat "$WORK/split1.out.err" >&2; fail "2: first split run failed"; }
[ ! -s "$WORK/split1.out" ] || fail "2: first 4 rows must not emit a 5-row window"
run_spec "$WORK/part2.json" "$WORK/d-split" "$WORK/split2.out" 2 ||
  { cat "$WORK/split2.out.err" >&2; fail "2: second split run failed"; }
diff -u "$WORK/single.out" "$WORK/split2.out" ||
  fail "2: split-run rolling output differs from the single run"
state_of "$WORK/d-single" > "$WORK/single.state"
state_of "$WORK/d-split" > "$WORK/split2.state"
diff -u "$WORK/single.state" "$WORK/split2.state" ||
  fail "2: split-run final rolling state differs from the single run"
pass "2. rolling count state survives a run boundary and resumes byte-identically"

# ---- 3. sliding rolling window over retained rows ------------------------
run_spec "$WORK/slide.json" "$WORK/d-slide" "$WORK/slide.out" 2 ||
  { cat "$WORK/slide.out.err" >&2; fail "3: rolling sliding run failed"; }
python3 - "$WORK/slide.out" <<'PY' || fail "3: rolling sliding values are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 8, len(rows)
first = rows[0]
assert (first["window_start"], first["window_end"], first["rows"]) == (0, 0, 1), first
assert first["avg2"] == 1 and first["lag1"] is None, first
last = rows[-1]
assert (last["window_start"], last["window_end"], last["rows"]) == (450, 700, 3), last
assert (last["avg2"], last["sum3"], last["lag1"]) == (7.5, 21, 7), last
assert math.isclose(last["mad3"], 2.0 / 3.0, abs_tol=1e-12), last
PY
pass "3. sliding window applies per-output span over retained rows and emits scalars"

# ---- 4. invalid rolling configs refused ----------------------------------
for name in tumbling spanbig offsetavg span0; do
  if run_spec "$WORK/bad-$name.json" "$WORK/d-bad-$name" "$WORK/bad-$name.out" 2; then
    fail "4: invalid rolling config '$name' was accepted"
  fi
  [ ! -s "$WORK/bad-$name.out" ] || fail "4: invalid rolling config '$name' emitted output"
  case "$name" in
    tumbling) needle="require window count or sliding" ;;
    spanbig) needle="span must be at most count_size (5)" ;;
    offsetavg) needle="offset is only allowed for lag" ;;
    span0) needle="span must be an integer between 1 and 1024" ;;
  esac
  grep -q "$needle" "$WORK/bad-$name.out.err" ||
    { tail -5 "$WORK/bad-$name.out.err" >&2; fail "4: '$name' refusal lacks: $needle"; }
done
if run_spec "$WORK/bad-wasm.json" "$WORK/d-bad-wasm" "$WORK/bad-wasm.out" 2; then
  fail "4: wasm guest accepted a rolling op on tumbling"
fi
[ ! -s "$WORK/bad-wasm.out" ] || fail "4: wasm invalid rolling config emitted output"
grep -q "rejected its config" "$WORK/bad-wasm.out.err" ||
  { tail -5 "$WORK/bad-wasm.out.err" >&2; fail "4: wasm refusal does not name its config"; }
pass "4. rolling configs are refused by name on both native and wasm surfaces"

# ---- 5. white-box config/value tests -------------------------------------
moon test --target native apps/operator-aggregate-logic > "$WORK/unit.log" 2>&1 ||
  { tail -30 "$WORK/unit.log" >&2; fail "5: aggregate white-box tests failed"; }
grep -q "failed: 0" "$WORK/unit.log" ||
  { tail -10 "$WORK/unit.log" >&2; fail "5: aggregate tests did not report zero failures"; }
pass "5. aggregate config/value white-box tests pass"

echo "E2E-P186-AGGREGATE-ROLLING: $PASS passed"
