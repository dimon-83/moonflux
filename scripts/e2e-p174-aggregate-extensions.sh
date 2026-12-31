#!/bin/bash
# E2E-P174-AGGREGATE-EXTENSIONS: the A-slice std.aggregate extensions:
#
#   1. tumbling window over a known dataset: var (population variance),
#      stddevs (sample standard deviation), percentile at p=0/50/95/100
#      (nearest-rank), and last_value over rows with null/missing values.
#      One-value and no-value windows pin the null/0 edges.
#   2. count window with two keys: per-key retained events rebuild the new
#      aggregates (including last_value and sorted percentile input).
#   3. state recovery across separate pipeline runs: the v5 state persists
#      collected percentile input and last_value; the signature gains the
#      extended section and carries the percentile p.
#   4. compatibility: an old config keeps its old signature, a v4 state
#      written for that config still loads, and changing the percentile p
#      changes the signature so the old state is refused by name.
#   5. invalid configs are refused by the operator: p out of range, p on a
#      non-percentile op, unknown op, missing p and fractional p.
#
# No external services; everything runs through `pipeline run` with a local
# data dir and the wasm operator built by scripts/build-operators.sh.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p174.XXXXXX)"
PASS=0

fail() { echo "E2E-P174-AGGREGATE-EXTENSIONS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P174-AGGREGATE-EXTENSIONS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
AGG="$ROOT/_build/wasm/debug/build/apps/operator-aggregate/operator-aggregate.wasm"
[ -f "$AGG" ] || fail "the aggregate wasm artifact was not built"

# ---- fixtures and specs ---------------------------------------------------
python3 - "$WORK" "$KEYFIELD" "$AGG" <<'PY'
import json, sys

work, keyfield, agg = sys.argv[1], sys.argv[2], sys.argv[3]

def write_jsonl(name, rows):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")

def pipeline(name, data, state, config):
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": data},
            "topic": {"name": name + "-in"},
            "state": {"topic": state},
            "transforms": [
                {"type": "wasm", "module": keyfield, "config": {"field": "point"}},
                {"type": "wasm", "module": agg, "config": config},
            ],
            "sink": {"type": "stdout"},
        },
    }

def write_spec(name, obj):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)

# Leg 1: 20 numeric values (a permutation of 1..20) plus null and missing
# rows, then a 1-value window and an all-null window. Each later window's
# first row closes the previous one (data-driven close, no EOF flush).
values = [5, 1, 12, 3, 20, 8, 17, 2, 19, 7, 14, 4, 11, 6, 18, 9, 16, 13, 15, 10]
ext_rows = [
    {"point": "demo", "x": v, "ts": i * 200} for i, v in enumerate(values)
]
ext_rows += [
    {"point": "demo", "x": None, "ts": 4000},
    {"point": "demo", "ts": 4200},
    {"point": "demo", "x": 7, "ts": 5000},
    {"point": "demo", "x": None, "ts": 6000},
    {"point": "demo", "ts": 7000},
    {"point": "demo", "x": None, "ts": 10000},
    {"point": "demo", "ts": 12000},
    {"point": "demo", "x": 99, "ts": 15000},
]
write_jsonl("ext.jsonl", ext_rows)

ext_cfg = {
    "time_field": "ts",
    "time_format": "epoch_ms",
    "window_ms": 5000,
    "late": "reject",
    "aggregates": [
        {"op": "count", "as": "rows"},
        {"op": "count", "field": "x", "as": "n"},
        {"op": "sum", "field": "x", "as": "sum"},
        {"op": "avg", "field": "x", "as": "avg"},
        {"op": "min", "field": "x", "as": "min"},
        {"op": "max", "field": "x", "as": "max"},
        {"op": "stddev", "field": "x", "as": "sd"},
        {"op": "var", "field": "x", "as": "var"},
        {"op": "stddevs", "field": "x", "as": "sds"},
        {"op": "percentile", "field": "x", "p": 0, "as": "p0"},
        {"op": "percentile", "field": "x", "p": 50, "as": "p50"},
        {"op": "percentile", "field": "x", "p": 95, "as": "p95"},
        {"op": "percentile", "field": "x", "p": 100, "as": "p100"},
        {"op": "last_value", "field": "x", "as": "last"},
    ],
}
write_spec("spec-ext.json", pipeline("p174-ext", f"{work}/ext.jsonl", "p174-ext-state", ext_cfg))

# Leg 2: count window (size 3, interval 1) with two keys. Retained events are
# replayed into the stats on every emit, which must rebuild percentile input
# and last_value in arrival order per key.
count_rows = [
    {"point": "a", "x": 1},
    {"point": "a", "x": 2},
    {"point": "a", "x": 3},
    {"point": "a", "x": 4},
    {"point": "b", "x": 10},
    {"point": "b", "x": 20},
    {"point": "b", "x": 30},
]
write_jsonl("count.jsonl", count_rows)

count_cfg = {
    "window": "count",
    "count_size": 3,
    "count_interval": 1,
    "aggregates": [
        {"op": "count", "as": "rows"},
        {"op": "var", "field": "x", "as": "var"},
        {"op": "stddevs", "field": "x", "as": "sds"},
        {"op": "percentile", "field": "x", "p": 0, "as": "p0"},
        {"op": "percentile", "field": "x", "p": 50, "as": "p50"},
        {"op": "percentile", "field": "x", "p": 95, "as": "p95"},
        {"op": "percentile", "field": "x", "p": 100, "as": "p100"},
        {"op": "last_value", "field": "x", "as": "last"},
    ],
}
write_spec("spec-count.json", pipeline("p174-count", f"{work}/count.jsonl", "p174-count-state", count_cfg))

# Leg 3: split one tumbling window across two runs so the open window's
# collected vals and last_value must survive in the state topic.
split1 = [
    {"point": "demo", "x": 5, "ts": 0},
    {"point": "demo", "x": 1, "ts": 1000},
    {"point": "demo", "x": 9, "ts": 2000},
]
split2 = [
    {"point": "demo", "x": 3, "ts": 3000},
    {"point": "demo", "x": 7, "ts": 4000},
    {"point": "demo", "x": None, "ts": 4100},
    {"point": "demo", "ts": 4200},
    {"point": "demo", "x": 2, "ts": 5000},
]
write_jsonl("split1.jsonl", split1)
write_jsonl("split2.jsonl", split2)

split_cfg = {
    "time_field": "ts",
    "time_format": "epoch_ms",
    "window_ms": 5000,
    "late": "reject",
    "aggregates": [
        {"op": "count", "as": "rows"},
        {"op": "count", "field": "x", "as": "n"},
        {"op": "var", "field": "x", "as": "var"},
        {"op": "stddevs", "field": "x", "as": "sds"},
        {"op": "percentile", "field": "x", "p": 50, "as": "p50"},
        {"op": "percentile", "field": "x", "p": 95, "as": "p95"},
        {"op": "last_value", "field": "x", "as": "last"},
    ],
}
write_spec("spec-split1.json", pipeline("p174-recover", f"{work}/split1.jsonl", "p174-recover-state", split_cfg))
write_spec("spec-split2.json", pipeline("p174-recover", f"{work}/split2.jsonl", "p174-recover-state", split_cfg))

# Same pipeline/config except the percentile p changed: the state signature
# must include p, so the old state is refused rather than reinterpreted.
stale_cfg = json.loads(json.dumps(split_cfg))
for a in stale_cfg["aggregates"]:
    if a.get("op") == "percentile" and a.get("p") == 95:
        a["p"] = 90
write_spec("spec-split-p90.json", pipeline("p174-recover", f"{work}/split2.jsonl", "p174-recover-state", stale_cfg))

# Leg 4: old config without new ops -> unchanged (non-extended) signature.
old1 = [{"point": "demo", "x": 10, "ts": 0}, {"point": "demo", "x": 20, "ts": 1000}]
old2 = [{"point": "demo", "x": 30, "ts": 2000}, {"point": "demo", "x": 40, "ts": 5000}]
write_jsonl("old1.jsonl", old1)
write_jsonl("old2.jsonl", old2)
old_cfg = {
    "time_field": "ts",
    "time_format": "epoch_ms",
    "window_ms": 5000,
    "late": "reject",
    "aggregates": [{"op": "count", "as": "cnt"}, {"op": "avg", "field": "x", "as": "avg"}],
}
write_spec("spec-old1.json", pipeline("p174-old", f"{work}/old1.jsonl", "p174-old-state", old_cfg))
write_spec("spec-old2.json", pipeline("p174-old", f"{work}/old2.jsonl", "p174-old-state", old_cfg))

# Leg 5: invalid configs. Each is rejected by the aggregate operator's
# mf_op_init before any record is processed.
write_jsonl("bad.jsonl", [{"point": "demo", "x": 1, "ts": 0}])
bad_cases = {
    "p101": [{"op": "percentile", "field": "x", "p": 101, "as": "p"}],
    "pneg": [{"op": "percentile", "field": "x", "p": -1, "as": "p"}],
    "pfloat": [{"op": "percentile", "field": "x", "p": 50.5, "as": "p"}],
    "pmissing": [{"op": "percentile", "field": "x", "as": "p"}],
    "ponavg": [{"op": "avg", "field": "x", "p": 50, "as": "a"}],
    "badop": [{"op": "median", "field": "x", "as": "m"}],
}
for name, aggregates in bad_cases.items():
    cfg = {
        "time_field": "ts",
        "time_format": "epoch_ms",
        "window_ms": 5000,
        "late": "reject",
        "aggregates": aggregates,
    }
    write_spec(
        f"spec-bad-{name}.json",
        pipeline(f"p174-bad-{name}", f"{work}/bad.jsonl", f"p174-bad-{name}-state", cfg),
    )
PY

# ---- 1. known dataset: var/stddevs/percentiles/last_value ---------------
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec-ext.json" > "$WORK/ext.out" 2> "$WORK/ext.err" ||
  { tail -10 "$WORK/ext.err" >&2; fail "1: extended aggregate pipeline failed"; }
python3 - "$WORK/ext.out" <<'PY' || fail "1: extended aggregate values are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 3, rows
a, b, c = rows

assert (a["window_start"], a["window_end"], a["group"]) == (0, 5000, "demo"), a
assert a["rows"] == 22 and a["n"] == 20, a
assert a["sum"] == 210 and a["avg"] == 10.5 and a["min"] == 1 and a["max"] == 20, a
assert math.isclose(a["sd"], math.sqrt(33.25), abs_tol=1e-9), a
assert math.isclose(a["var"], 33.25, abs_tol=1e-9), a
assert math.isclose(a["sds"], math.sqrt(35.0), abs_tol=1e-9), a
assert (a["p0"], a["p50"], a["p95"], a["p100"]) == (1, 10, 19, 20), a
assert a["last"] == 10, a

# One numeric value: var is 0, sample stddev is null, percentiles all 7,
# and the null/missing rows after it do not replace last_value.
assert (b["window_start"], b["window_end"]) == (5000, 10000), b
assert b["rows"] == 3 and b["n"] == 1 and b["sum"] == 7 and b["avg"] == 7, b
assert b["min"] == 7 and b["max"] == 7 and b["sd"] == 0 and b["var"] == 0, b
assert b["sds"] is None, b
assert (b["p0"], b["p50"], b["p95"], b["p100"]) == (7, 7, 7, 7), b
assert b["last"] == 7, b

# No numeric values: every new aggregate is null (count still counts rows).
assert (c["window_start"], c["window_end"]) == (10000, 15000), c
assert c["rows"] == 2 and c["n"] == 0, c
for key in (
    "sum", "avg", "min", "max", "sd", "var", "sds",
    "p0", "p50", "p95", "p100", "last",
):
    assert c[key] is None, (key, c)
PY
pass "1. tumbling window emitted var/stddevs/percentile(0/50/95/100)/last_value with null and missing values skipped"

# ---- 2. count window with two keys ---------------------------------------
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec-count.json" > "$WORK/count.out" 2> "$WORK/count.err" ||
  { tail -10 "$WORK/count.err" >&2; fail "2: count-window pipeline failed"; }
python3 - "$WORK/count.out" <<'PY' || fail "2: count-window aggregate values are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 3, rows

def check(row, start, end, group, var, sds, p0, p50, p95, p100, last):
    assert (row["window_start"], row["window_end"], row["group"]) == (start, end, group), row
    assert row["rows"] == 3, row
    assert math.isclose(row["var"], var, abs_tol=1e-9), row
    assert math.isclose(row["sds"], sds, abs_tol=1e-9), row
    assert (row["p0"], row["p50"], row["p95"], row["p100"]) == (p0, p50, p95, p100), row
    assert row["last"] == last, row

check(rows[0], 0, 3, "a", 2.0 / 3.0, 1.0, 1, 2, 3, 3, 3)
check(rows[1], 1, 4, "a", 2.0 / 3.0, 1.0, 2, 3, 4, 4, 4)
check(rows[2], 0, 3, "b", 200.0 / 3.0, 10.0, 10, 20, 30, 30, 30)
PY
pass "2. count-window leg kept keyed state separate and rebuilt percentile input/last_value from retained events"

# ---- 3. state recovery across runs + v5 state and extended signature ------
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-split1.json" > "$WORK/split1.out" 2> "$WORK/split1.err" ||
  { tail -10 "$WORK/split1.err" >&2; fail "3: first split run failed"; }
[ ! -s "$WORK/split1.out" ] || fail "3: first split run emitted an unclosed window"
"$EXE" consume --topic p174-recover-state --data-dir "$WORK/d3" --from 0 2>/dev/null > "$WORK/split1.state" ||
  fail "3: could not read the state topic after the first split run"
python3 - "$WORK/split1.state" <<'PY' || fail "3: v5 state or extended signature is wrong"
import json, sys

lines = [l for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(lines) == 1, lines
key, value = lines[0].rstrip("\n").split("\t")[2:4]
obj = json.loads(value)
assert obj["v"] == 5, obj
expected_sig = (
    "tumbling|5000|5000|0|0|0|0|ts|epoch_ms|x|ext|count::rows|count:x:n|"
    "var:x:var|stddevs:x:sds|percentile:x:p50:50|percentile:x:p95:95|"
    "last_value:x:last"
)
assert obj["sig"] == expected_sig, obj["sig"]
stats = obj["wins"][0]["stats"][0]
assert stats["vals"] == [5, 1, 9], stats
assert stats["last"] == 9, stats
PY
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-split2.json" > "$WORK/split2.out" 2> "$WORK/split2.err" ||
  { tail -10 "$WORK/split2.err" >&2; fail "3: second split run failed"; }
python3 - "$WORK/split2.out" <<'PY' || fail "3: recovered window is wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
r = rows[0]
assert (r["window_start"], r["window_end"], r["group"]) == (0, 5000, "demo"), r
assert r["rows"] == 7 and r["n"] == 5, r
assert math.isclose(r["var"], 8.0, abs_tol=1e-9), r
assert math.isclose(r["sds"], math.sqrt(10.0), abs_tol=1e-9), r
assert (r["p50"], r["p95"]) == (5, 9), r
assert r["last"] == 7, r
PY
"$EXE" consume --topic p174-recover-state --data-dir "$WORK/d3" --from 0 2>/dev/null > "$WORK/split2.state" ||
  fail "3: could not read the state topic after recovery"
python3 - "$WORK/split2.state" <<'PY' || fail "3: state after recovery is not v5"
import json, sys

lines = [l for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
obj = json.loads(lines[-1].rstrip("\n").split("\t")[3])
assert obj["v"] == 5, obj
PY
pass "3. v5 state carried vals+last across runs; the recovered window matched a single run and the extended signature includes percentile p"

# ---- 4a. percentile p is part of the signature ---------------------------
if "$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-split-p90.json" > "$WORK/stale.out" 2> "$WORK/stale.err"; then
  fail "4a: state written with p=95 was accepted by a p=90 config"
fi
grep -q "aggregate state was written for a different configuration" "$WORK/stale.err" ||
  { tail -5 "$WORK/stale.err" >&2; fail "4a: percentile p mismatch is not named"; }
[ ! -s "$WORK/stale.out" ] || fail "4a: mismatched state emitted output"

# ---- 4b. old config keeps old signature; old v4 state still loads --------
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec-old1.json" > "$WORK/old1.out" 2> "$WORK/old1.err" ||
  { tail -10 "$WORK/old1.err" >&2; fail "4b: old-config first run failed"; }
[ ! -s "$WORK/old1.out" ] || fail "4b: old-config first run emitted an unclosed window"
"$EXE" consume --topic p174-old-state --data-dir "$WORK/d4" --from 0 2>/dev/null > "$WORK/old1.state" ||
  fail "4b: could not read the old-config state topic"
python3 - "$WORK" <<'PY' || fail "4b: old config signature changed or v5 writer shape is wrong"
import json, sys

work = sys.argv[1]
lines = [l for l in open(f"{work}/old1.state", encoding="utf-8") if l.strip()]
assert len(lines) == 1, lines
parts = lines[0].rstrip("\n").split("\t")
key, value = parts[2], parts[3]
obj = json.loads(value)
assert obj["v"] == 5, obj
assert obj["sig"] == "tumbling|5000|5000|0|0|0|0|ts|epoch_ms|x", obj["sig"]
stats = obj["wins"][0]["stats"][0]
assert stats["vals"] == [], stats
assert "last" in stats, stats
# Rewrite the state as the previous writer's v4 envelope (no last member)
# and append it under the same state key; replay keeps the latest value.
obj["v"] = 4
for win in obj["wins"]:
    for st in win["stats"]:
        st.pop("last", None)
with open(f"{work}/old.v4.json", "w", encoding="utf-8") as f:
    f.write(json.dumps(obj, separators=(",", ":")))
with open(f"{work}/old.key", "w", encoding="utf-8") as f:
    f.write(key)
PY
"$EXE" produce --topic p174-old-state --key "$(cat "$WORK/old.key")" \
  --file "$WORK/old.v4.json" --data-dir "$WORK/d4" > "$WORK/produce.log" 2>&1 ||
  { cat "$WORK/produce.log" >&2; fail "4b: could not inject the v4 state record"; }
"$EXE" consume --topic p174-old-state --data-dir "$WORK/d4" --from 0 2>/dev/null > "$WORK/old2.state" ||
  fail "4b: could not re-read the state topic after the v4 injection"
python3 - "$WORK" <<'PY' || fail "4b: the v4 state record was not appended"
import json, sys

work = sys.argv[1]
lines = [l for l in open(f"{work}/old2.state", encoding="utf-8") if l.strip()]
key = open(f"{work}/old.key", encoding="utf-8").read()
records = [l.rstrip("\n").split("\t") for l in lines if l.rstrip("\n").split("\t")[2] == key]
assert len(records) >= 2, records
obj = json.loads(records[-1][3])
assert obj["v"] == 4, obj
assert "last" not in obj["wins"][0]["stats"][0], obj
PY
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec-old2.json" > "$WORK/old2.out" 2> "$WORK/old2.err" ||
  { tail -10 "$WORK/old2.err" >&2; fail "4b: old v4 state was not accepted"; }
python3 - "$WORK/old2.out" <<'PY' || fail "4b: continuation from v4 state is wrong"
import json, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
r = rows[0]
assert (r["window_start"], r["window_end"]) == (0, 5000), r
assert r["cnt"] == 3 and r["avg"] == 20, r
PY
pass "4. old configs keep their signature, old v4 state loads for them, and percentile p changes the signature (p=90 refused against p=95 state)"

# ---- 5. invalid configs refused ------------------------------------------
for name in p101 pneg pfloat pmissing ponavg badop; do
  if "$EXE" pipeline run --data-dir "$WORK/d5" --spec "$WORK/spec-bad-$name.json" > "$WORK/bad-$name.out" 2> "$WORK/bad-$name.err"; then
    fail "5: invalid config '$name' was accepted"
  fi
  [ ! -s "$WORK/bad-$name.out" ] || fail "5: invalid config '$name' emitted output"
  grep -q "operator rejected its config" "$WORK/bad-$name.err" ||
    { tail -5 "$WORK/bad-$name.err" >&2; fail "5: invalid config '$name' refusal does not name a rejected config"; }
  case "$name" in
    p101) needle='"p":101' ;;
    pneg) needle='"p":-1' ;;
    pfloat) needle='"p":50.5' ;;
    pmissing) needle='"op":"percentile"' ;;
    ponavg) needle='"op":"avg"' ;;
    badop) needle='"op":"median"' ;;
  esac
  grep -q "$needle" "$WORK/bad-$name.err" ||
    { tail -5 "$WORK/bad-$name.err" >&2; fail "5: invalid config '$name' refusal does not show the offending config"; }
done
pass "5. invalid configs refused at init: p=101/-1/50.5, missing p, p on avg, and unknown op median"

# ---- 6. white-box config/value tests (clear config error messages) --------
moon test --target native apps/operator-aggregate apps/operator-aggregate-logic \
  > "$WORK/unit.log" 2>&1 ||
  { tail -25 "$WORK/unit.log" >&2; fail "6: aggregate unit tests failed"; }
grep -q "failed: 0" "$WORK/unit.log" ||
  { tail -10 "$WORK/unit.log" >&2; fail "6: aggregate unit tests did not report a clean run"; }
pass "6. white-box tests pin the config error messages, signature compatibility and aggregate math"

echo "E2E-P174-AGGREGATE-EXTENSIONS: $PASS passed"
