#!/bin/bash
# E2E-P190-COLLECT-ARRAY: columnar collect arrays, array/higher-order mbel
# expressions, and the explicit `pipeline batch --stages` merge path.
#
# This is the P4-3 counterpart to p187 (offline batch) and p188 (streaming
# columnar): it proves the old collect-style factor chain is executed by the
# typed columnar kernels without emitting the 8 MB intermediate JSON and
# without changing bytes. It covers:
#
#   1. collect + array expressions parity and known values: a 12-row chain
#      with count-window collect/last_value/count and a final projection using
#      let, slices, indexing, mean/sum/max/min/abs/sqrt, map/filter/count,
#      findIndex and a ternary nil — row vs auto vs explicit columnar, plus
#      offline batch, all byte-identical; direct array columns also serialize
#      identically
#   2. MOONFLUX_OP_BATCH_RECORDS=2 and 50 keep output and state identical
#   3. collect state survives a run boundary: two file-source runs continue
#      exactly where the first stopped
#   4. `pipeline batch --stages` merges stage specs into one process and one
#      pass; its output matches running the stages in sequence with the row
#      engine, and path mismatches/flag conflicts are refused by name
#   5. unsupported array expressions (median) fall back to row on auto with
#      identical output/state, are refused by explicit columnar, and are
#      refused by offline batch with no output
#
# Timings are report-only (P17); benchmark numbers live in the design doc.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p190.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0
fail() { echo "E2E-P190-COLLECT-ARRAY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P190-COLLECT-ARRAY PASS: $*"; PASS=$((PASS + 1)); }

# ---- fixtures and specs ---------------------------------------------------
python3 - "$WORK" <<'PY'
import copy, json, sys

work = sys.argv[1]
rows = []
for i in range(12):
    rows.append([20240101 + i, 10.0 + i, 10.5 + i, 9.5 + i, 100.0 + i * 10.0])
raw = {"data": {"rows": rows}}
with open(f"{work}/raw.json", "w", encoding="utf-8") as f:
    json.dump(raw, f)
with open(f"{work}/raw-a.json", "w", encoding="utf-8") as f:
    json.dump({"data": {"rows": rows[:6]}}, f)
with open(f"{work}/raw-b.json", "w", encoding="utf-8") as f:
    json.dump({"data": {"rows": rows[6:]}}, f)

P = "payload."
prelude = {
    "type": "mbel-record",
    "unnest": "payload.data.rows",
    "key": "\"k1\"",
    "project": {
        "date_num": "float(item[0])",
        "close": "float(item[1])",
        "high": "float(item[2])",
        "low": "float(item[3])",
        "volume": "float(item[4])",
    },
}
carry = {
    "type": "mbel-record",
    "project": {k: P + k for k in ["date_num", "close", "high", "low", "volume"]},
}
aggs = [
    {"op": "collect", "field": "close", "as": "closes"},
    {"op": "collect", "field": "high", "as": "highs"},
    {"op": "collect", "field": "low", "as": "lows"},
    {"op": "collect", "field": "volume", "as": "volumes"},
    {"op": "collect", "field": "date_num", "as": "dates"},
    {"op": "last_value", "field": "date_num", "as": "date_num_now"},
    {"op": "last_value", "field": "close", "as": "close_now"},
    {"op": "count", "as": "rows"},
]
agg = {
    "type": "builtin",
    "operator": "std.aggregate@1.0.0",
    "config": {"window": "count", "count_size": 5, "count_interval": 1, "aggregates": aggs},
}
final = {
    "type": "mbel-record",
    "project": {
        "date_num": P + "date_num_now",
        "rows": P + "rows",
        "close": P + "close_now",
        "mean_close": "mean(payload.closes)",
        "mean5": "mean(payload.closes[0:5])",
        "first_price": "payload.closes[0]",
        "last_price": "payload.closes[4]",
        "max_high": "max(payload.highs)",
        "min_low": "min(payload.lows)",
        "range": "max(payload.highs) - min(payload.lows)",
        "idx_high": "let h = payload.highs; findIndex(h, # == max(h))",
        "cnt_gt12": "count(payload.closes, # > 12.0)",
        "sum_vol": "sum(payload.volumes)",
        "slice_sum": "sum(payload.closes[2:5])",
        "mad5": "let c = payload.closes; let m = mean(c); mean(map(c, abs(# - m)))",
        "var5": "let c = payload.closes; let m = mean(c); mean(map(c, (# - m) * (# - m)))",
        "std5": "let c = payload.closes; let m = mean(c); sqrt(mean(map(c, (# - m) * (# - m))))",
        "weighted": "let v = payload.volumes; v[0] + 2.0 * v[4]",
        "slope_like": "let c = payload.closes; let m = mean(c); ((-2.0)*(c[0]-m) + (-1.0)*(c[1]-m) + (1.0)*(c[3]-m) + (2.0)*(c[4]-m)) / 10.0",
        "cond": P + "close_now > 0.0 ? mean(payload.closes) : nil",
        "filt_mean": "let c = payload.closes; mean(filter(c, # > 12.0))",
    },
}
transforms = [prelude, carry, agg, final]
array_transforms = [prelude, carry, agg]
keynode = {"type": "mbel-record", "key": "\"k1\""}

def make_spec(name, source, sink, state=None, transforms=None):
    s = {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": source},
            "topic": {"name": name + "-in"},
            "transforms": copy.deepcopy(transforms if transforms is not None else transforms_global),
            "sink": {"type": "file", "path": sink},
        },
    }
    if state:
        s["spec"]["state"] = {"topic": state}
    return s

transforms_global = transforms

def write(name, obj):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)

# Single run: same pipeline name/state topic across engines (separate data dirs).
for eng in ["row", "auto", "col"]:
    write(f"run-{eng}.json", make_spec("cs-collect", f"{work}/raw.json", f"{work}/run-{eng}.jsonl", "cs-collect-state"))
write("batch.json", make_spec("cs-collect", f"{work}/raw.json", f"{work}/batch.jsonl"))

# Direct array output (aggregate is the last transform).
for eng in ["row", "auto", "col"]:
    write(f"arr-{eng}.json", make_spec("cs-arrays", f"{work}/raw.json", f"{work}/arr-{eng}.jsonl", "cs-arrays-state", array_transforms))
write("arr-batch.json", make_spec("cs-arrays", f"{work}/raw.json", f"{work}/arr-batch.jsonl", None, array_transforms))

# Split runs: same pipeline name/state across both halves.
for eng in ["row", "auto"]:
    write(f"split1-{eng}.json", make_spec("cs-split", f"{work}/raw-a.json", f"{work}/split1-{eng}.jsonl", "cs-split-state"))
    write(f"split2-{eng}.json", make_spec("cs-split", f"{work}/raw-b.json", f"{work}/split2-{eng}.jsonl", "cs-split-state"))

# Stage merge: stage1 = prelude+carry, stage2 = key + aggregate + final.
write("stage1.json", make_spec("cs-stages", f"{work}/raw.json", f"{work}/stage1.jsonl", None, [prelude, carry]))
write("stage2.json", make_spec("cs-stages", f"{work}/stage1.jsonl", f"{work}/stages-seq.jsonl", "cs-stage2-state", [keynode, agg, final]))
write("stage2b.json", make_spec("cs-stages", f"{work}/stage1.jsonl", f"{work}/stages-batch.jsonl", None, [keynode, agg, final]))
write("stage2-mismatch.json", make_spec("cs-stages", f"{work}/other.jsonl", f"{work}/stages-mismatch.jsonl", None, [keynode, agg, final]))

# Unsupported array expression: mbel has median, the columnar array evaluator does not.
median_final = {"type": "mbel-record", "project": {"v": "median(payload.closes)"}}
median_transforms = [prelude, carry, agg, median_final]
for eng in ["row", "auto", "col"]:
    write(f"median-{eng}.json", make_spec("cs-median", f"{work}/raw.json", f"{work}/median-{eng}.jsonl", "cs-median-state", median_transforms))
write("median-batch.json", make_spec("cs-median", f"{work}/raw.json", f"{work}/median-batch.jsonl", None, median_transforms))
PY

run() { # run <spec> <log> <data-dir> [extra args...]
  local spec="$1" log="$2" dd="$3"; shift 3
  "$EXE" pipeline run --spec "$spec" --data-dir "$dd" "$@" > "$log.out" 2> "$log.err"
}

state_of() { # state_of <data-dir> <topic> -> offset,key,value
  "$EXE" consume --topic "$2" --from 0 --data-dir "$1" 2>/dev/null | cut -f1,3,4
}

final_state_of() { # last value per key
  state_of "$1" "$2" | awk -F'\t' '{ last[$2] = $2 "\t" $3 } END { for (k in last) print last[k] }' | sort -t $'\t' -k1
}

# ---- 1. collect/array parity and known values -----------------------------
for eng in row auto col; do
  flag="$eng"
  [ "$eng" = col ] && flag=columnar
  rm -rf "$WORK/d-run-$eng" "$WORK/run-$eng.jsonl"
  run "$WORK/run-$eng.json" "$WORK/run-$eng" "$WORK/d-run-$eng" --engine "$flag" \
    || fail "1: $eng run failed: $(tail -5 "$WORK/run-$eng.err")"
done
cmp -s "$WORK/run-auto.jsonl" "$WORK/run-row.jsonl" || fail "1: auto output differs from row"
cmp -s "$WORK/run-col.jsonl" "$WORK/run-row.jsonl" || fail "1: columnar output differs from row"
state_of "$WORK/d-run-row" cs-collect-state > "$WORK/run-row.state"
state_of "$WORK/d-run-auto" cs-collect-state > "$WORK/run-auto.state"
state_of "$WORK/d-run-col" cs-collect-state > "$WORK/run-col.state"
diff -u "$WORK/run-row.state" "$WORK/run-auto.state" || fail "1: auto state differs from row"
diff -u "$WORK/run-row.state" "$WORK/run-col.state" || fail "1: columnar state differs from row"
rm -rf "$WORK/d-batch"; rm -f "$WORK/batch.jsonl"
"$EXE" pipeline batch --spec "$WORK/batch.json" > "$WORK/batch.out" 2> "$WORK/batch.err" \
  || fail "1: offline batch failed: $(tail -5 "$WORK/batch.err")"
cmp -s "$WORK/batch.jsonl" "$WORK/run-row.jsonl" || fail "1: offline batch output differs from row"
python3 - "$WORK/run-row.jsonl" <<'PY' || fail "1: known array-expression values are wrong"
import json, math, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 8, len(rows)
first = rows[0]
expected = {
    "date_num": 20240105, "rows": 5, "close": 14,
    "mean_close": 12, "mean5": 12, "first_price": 10, "last_price": 14,
    "max_high": 14.5, "min_low": 9.5, "range": 5,
    "idx_high": 4, "cnt_gt12": 2, "sum_vol": 600, "slice_sum": 39,
    "mad5": 1.2, "var5": 2, "std5": math.sqrt(2),
    "weighted": 380, "slope_like": 1, "cond": 12, "filt_mean": 13.5,
}
for k, v in expected.items():
    assert first[k] == v, (k, first[k], v)
assert rows[-1]["date_num"] == 20240112 and rows[-1]["close"] == 21
PY
pass "1. collect/array chain is byte-identical across row/auto/columnar/batch and matches known values"

# Direct array columns serialize the same way in all three paths.
for eng in row auto col; do
  flag="$eng"
  [ "$eng" = col ] && flag=columnar
  rm -rf "$WORK/d-arr-$eng" "$WORK/arr-$eng.jsonl"
  run "$WORK/arr-$eng.json" "$WORK/arr-$eng" "$WORK/d-arr-$eng" --engine "$flag" \
    || fail "1b: array-output $eng run failed: $(tail -5 "$WORK/arr-$eng.err")"
done
rm -rf "$WORK/d-arr-batch"; rm -f "$WORK/arr-batch.jsonl"
"$EXE" pipeline batch --spec "$WORK/arr-batch.json" > "$WORK/arr-batch.out" 2> "$WORK/arr-batch.err" \
  || fail "1b: array-output batch failed: $(tail -5 "$WORK/arr-batch.err")"
cmp -s "$WORK/arr-auto.jsonl" "$WORK/arr-row.jsonl" || fail "1b: array-output auto differs from row"
cmp -s "$WORK/arr-col.jsonl" "$WORK/arr-row.jsonl" || fail "1b: array-output columnar differs from row"
cmp -s "$WORK/arr-batch.jsonl" "$WORK/arr-row.jsonl" || fail "1b: array-output batch differs from row"
python3 - "$WORK/arr-row.jsonl" <<'PY' || fail "1b: direct collect array shape is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 8, len(rows)
r = rows[0]
assert r["closes"] == [10, 11, 12, 13, 14], r["closes"]
assert r["highs"] == [10.5, 11.5, 12.5, 13.5, 14.5], r["highs"]
assert r["lows"] == [9.5, 10.5, 11.5, 12.5, 13.5], r["lows"]
assert r["volumes"] == [100, 110, 120, 130, 140], r["volumes"]
assert r["dates"] == [20240101, 20240102, 20240103, 20240104, 20240105], r["dates"]
PY
pass "1b. direct std.aggregate collect output serializes identically (arrays, last_value, count)"

# ---- 2. batch size parity ------------------------------------------------
for batch in 2 50; do
  for eng in row auto; do
    rm -rf "$WORK/d-b$batch-$eng" "$WORK/run-$eng.jsonl"
    MOONFLUX_OP_BATCH_RECORDS="$batch" run "$WORK/run-$eng.json" "$WORK/b$batch-$eng" "$WORK/d-b$batch-$eng" --engine "$eng" \
      || fail "2: batch=$batch $eng run failed: $(tail -5 "$WORK/b$batch-$eng.err")"
    cp "$WORK/run-$eng.jsonl" "$WORK/b$batch-$eng.jsonl"
  done
  cmp -s "$WORK/b$batch-auto.jsonl" "$WORK/b$batch-row.jsonl" || fail "2: batch=$batch output differs"
  cmp -s "$WORK/b$batch-row.jsonl" "$WORK/run-row.jsonl" || fail "2: batch=$batch output differs from baseline"
  state_of "$WORK/d-b$batch-auto" cs-collect-state > "$WORK/b$batch-auto.state"
  state_of "$WORK/d-b$batch-row" cs-collect-state > "$WORK/b$batch-row.state"
  diff -u "$WORK/b$batch-row.state" "$WORK/b$batch-auto.state" || fail "2: batch=$batch state differs"
done
pass "2. MOONFLUX_OP_BATCH_RECORDS=2 and 50 keep collect output and state identical"

# ---- 3. collect state survives a run boundary ----------------------------
for eng in auto row; do
  rm -rf "$WORK/d-split-$eng" "$WORK/split1-$eng.jsonl" "$WORK/split2-$eng.jsonl"
  run "$WORK/split1-$eng.json" "$WORK/split1-$eng" "$WORK/d-split-$eng" --engine "$eng" \
    || fail "3: $eng split run 1 failed: $(tail -5 "$WORK/split1-$eng.err")"
  run "$WORK/split2-$eng.json" "$WORK/split2-$eng" "$WORK/d-split-$eng" --engine "$eng" \
    || fail "3: $eng split run 2 failed: $(tail -5 "$WORK/split2-$eng.err")"
  : > "$WORK/split-$eng.jsonl"
  for half in split1 split2; do
    if [ -f "$WORK/$half-$eng.jsonl" ]; then
      cat "$WORK/$half-$eng.jsonl" >> "$WORK/split-$eng.jsonl"
    fi
  done
  cmp -s "$WORK/split-$eng.jsonl" "$WORK/run-row.jsonl" || fail "3: $eng split output differs from single run"
  final_state_of "$WORK/d-split-$eng" cs-split-state > "$WORK/split-$eng.final"
done
diff -u "$WORK/split-row.final" "$WORK/split-auto.final" || fail "3: split auto final state differs from row"
[ -s "$WORK/split-auto.final" ] || fail "3: split final state is empty"
pass "3. collect state resumes across a run boundary; output and final state match"

# ---- 4. merged stages ----------------------------------------------------
rm -rf "$WORK/d-stage1" "$WORK/d-stage2"
rm -f "$WORK/stage1.jsonl" "$WORK/stages-seq.jsonl" "$WORK/stages-batch.jsonl"
run "$WORK/stage1.json" "$WORK/stage1-run" "$WORK/d-stage1" \
  || fail "4: stage1 row run failed: $(tail -5 "$WORK/stage1-run.err")"
run "$WORK/stage2.json" "$WORK/stage2-run" "$WORK/d-stage2" \
  || fail "4: stage2 row run failed: $(tail -5 "$WORK/stage2-run.err")"
"$EXE" pipeline batch --stages "$WORK/stage1.json,$WORK/stage2b.json" > "$WORK/stages-batch.out" 2> "$WORK/stages-batch.err" \
  || fail "4: merged --stages failed: $(tail -5 "$WORK/stages-batch.err")"
cmp -s "$WORK/stages-seq.jsonl" "$WORK/stages-batch.jsonl" || fail "4: merged stages output differs from sequential row stages"
cmp -s "$WORK/stages-batch.jsonl" "$WORK/run-row.jsonl" || fail "4: merged stages output differs from the single-run reference"
# --no-fsync changes only durability, never bytes.
rm -f "$WORK/stages-nofsync.jsonl"
cp "$WORK/stage2b.json" "$WORK/stage2c.json"
python3 - "$WORK/stage2c.json" <<'PY'
import json, sys
p = sys.argv[1]
s = json.load(open(p))
s["spec"]["sink"]["path"] = s["spec"]["sink"]["path"].replace("stages-batch", "stages-nofsync")
json.dump(s, open(p, "w"))
PY
"$EXE" pipeline batch --stages "$WORK/stage1.json,$WORK/stage2c.json" --no-fsync > "$WORK/stages-nofsync.out" 2> "$WORK/stages-nofsync.err" \
  || fail "4: merged --stages --no-fsync failed: $(tail -5 "$WORK/stages-nofsync.err")"
cmp -s "$WORK/stages-nofsync.jsonl" "$WORK/stages-batch.jsonl" || fail "4: merged --no-fsync output differs"
# Refusals: --spec + --stages, path mismatch, no output on refusal.
if "$EXE" pipeline batch --stages "$WORK/stage1.json,$WORK/stage2b.json" --spec "$WORK/batch.json" > "$WORK/merge-conflict.out" 2> "$WORK/merge-conflict.err"; then
  fail "4: --stages with --spec was accepted"
fi
grep -q "mutually exclusive" "$WORK/merge-conflict.err" || fail "4: --stages/--spec conflict error missing"
if "$EXE" pipeline batch --stages "$WORK/stage1.json,$WORK/stage2-mismatch.json" > "$WORK/merge-mismatch.out" 2> "$WORK/merge-mismatch.err"; then
  fail "4: mismatched stage paths were accepted"
fi
[ ! -e "$WORK/stages-mismatch.jsonl" ] || fail "4: refused merged stages wrote output"
grep -q "must equal" "$WORK/merge-mismatch.err" || fail "4: stage path mismatch error missing: $(tail -3 "$WORK/merge-mismatch.err")"
pass "4. pipeline batch --stages merges stages into one pass (sequential/output parity, no-fsync, refusals)"

# ---- 5. unsupported array expression fallback ----------------------------
for eng in row auto; do
  rm -rf "$WORK/d-med-$eng" "$WORK/median-$eng.jsonl"
  run "$WORK/median-$eng.json" "$WORK/median-$eng" "$WORK/d-med-$eng" --engine "$eng" \
    || fail "5: median $eng run failed: $(tail -5 "$WORK/median-$eng.err")"
done
cmp -s "$WORK/median-auto.jsonl" "$WORK/median-row.jsonl" || fail "5: median auto output differs from row"
state_of "$WORK/d-med-auto" cs-median-state > "$WORK/median-auto.state"
state_of "$WORK/d-med-row" cs-median-state > "$WORK/median-row.state"
diff -u "$WORK/median-row.state" "$WORK/median-auto.state" || fail "5: median auto state differs from row"
rm -rf "$WORK/d-med-batch"; rm -f "$WORK/median-batch.jsonl"
if "$EXE" pipeline batch --spec "$WORK/median-batch.json" > "$WORK/median-batch.out" 2> "$WORK/median-batch.err"; then
  fail "5: offline batch accepted the unsupported median expression"
fi
[ ! -e "$WORK/median-batch.jsonl" ] || fail "5: refused median batch wrote output"
grep -q "median" "$WORK/median-batch.err" || fail "5: median batch refusal lacks the function name"
rm -rf "$WORK/d-med-col"; rm -f "$WORK/median-col.jsonl"
if "$EXE" pipeline run --spec "$WORK/median-col.json" --data-dir "$WORK/d-med-col" --engine columnar > "$WORK/median-col.out" 2> "$WORK/median-col.err"; then
  fail "5: explicit columnar accepted the unsupported median expression"
fi
[ ! -e "$WORK/median-col.jsonl" ] || fail "5: refused median columnar run wrote output"
grep -q "engine columnar:" "$WORK/median-col.err" || fail "5: explicit columnar refusal lacks the engine name"
pass "5. unsupported array expressions fall back to row in auto, and are refused by batch/explicit columnar"

echo "E2E-P190-COLLECT-ARRAY: $PASS passed"
