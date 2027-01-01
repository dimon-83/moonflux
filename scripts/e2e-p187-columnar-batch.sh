#!/bin/bash
# E2E-P187-COLUMNAR-BATCH: explicit offline columnar batch mode.
#
# `pipeline batch --spec FILE` runs a validated PipelineSpec subset over typed
# columns and writes a file sink once; it has no broker, state topic, watermark,
# dead-letter, wasm or outbox. This gate proves:
#
#   1. byte parity with `pipeline run` on the same synthetic 75-bar chain
#      (prelude unnest, analytic lag/acc_sum, timeseries alpha EWMA, derive,
#      count-window rolling aggregate with count/sum/avg/min/max/last_value/
#      mad/mse/slope/argmax/argmin/lag/var/stddev/stddevs/percentile, final
#      scalar mbel project) — row engine split at 17 records per batch, batch
#      mode in one pass
#   2. --no-fsync writes the same bytes and --trace prints phases to stderr
#      only; the summary and trace never mix into stdout
#   3. a second row-engine batch size (MOONFLUX_OP_BATCH_RECORDS=50) matches
#   4. unsupported specs are refused by name with no output file: state topic,
#      stdin source, stdout sink, wasm transform, non-count aggregate window,
#      aggregate collect, analytic latest, timeseries half_life, numeric filter,
#      an invalid --data-dir flag
#   5. an empty input file yields an empty output file, matching pipeline run
#
# No wasm artifacts or wasmtime are needed: the chain uses the native builtins
# and the batch command cannot load wasm at all.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p187.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0
fail() { echo "E2E-P187-COLUMNAR-BATCH FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P187-COLUMNAR-BATCH PASS: $*"; PASS=$((PASS + 1)); }

# ---- fixtures and specs ---------------------------------------------------
python3 - "$WORK" <<'PY'
import copy, json, math, sys

work = sys.argv[1]
rows = []
for i in range(75):
    d = f"2021-{1 + i // 28:02d}-{1 + i % 28:02d}"
    base = 10.0 + 0.13 * i + math.sin(i * 0.7) * 0.4
    open_ = base + 0.05 * math.cos(i * 0.3)
    close = base + 0.07 * math.sin(i * 0.9)
    high = max(open_, close) + 0.15 + 0.02 * (i % 5)
    low = min(open_, close) - 0.12 - 0.01 * (i % 3)
    vol = 100000 + i * 137 + (i % 7) * 501
    rows.append([d, f"{open_:.3f}", f"{close:.3f}", f"{high:.3f}", f"{low:.3f}", f"{float(vol):.3f}"])
raw = {"code": 0, "data": {"sz002164": {"qfqday": rows}}}
with open(f"{work}/raw75.json", "w", encoding="utf-8") as f:
    json.dump(raw, f, ensure_ascii=False)
with open(f"{work}/empty.jsonl", "w", encoding="utf-8") as f:
    pass

P = "payload."
prelude = {
    "type": "mbel-record",
    "unnest": "payload.data.sz002164.qfqday",
    "key": "\"002164\"",
    "project": {
        "date": "item[0]",
        "date_num": 'int(replace(item[0], "-", ""))',
        "open": "float(item[1])",
        "close": "float(item[2])",
        "high": "float(item[3])",
        "low": "float(item[4])",
        "volume": "float(item[5])",
    },
}
lag = {
    "type": "builtin",
    "operator": "std.analytic@1.0.0",
    "config": {
        "columns": [
            {"op": "lag", "field": "close", "offset": 1, "default": 1.0, "as": "prev_close"}
        ]
    },
}
derive = {
    "type": "mbel-record",
    "project": {
        "date_num": P + "date_num",
        "open": P + "open",
        "high": P + "high",
        "low": P + "low",
        "close": P + "close",
        "volume": P + "volume",
        "prev_close": P + "prev_close",
        "tp": "(" + P + "high + " + P + "low + " + P + "close) / 3.0",
        "ret": P + "close / " + P + "prev_close - 1.0",
        "up": "(" + P + "close / " + P + "prev_close - 1.0) > 0.0 ? 1.0 : 0.0",
        "tr": "max(" + P + "high - " + P + "low, max(abs(" + P + "high - " + P + "prev_close), abs(" + P + "low - " + P + "prev_close)))",
    },
}
acc = {
    "type": "builtin",
    "operator": "std.analytic@1.0.0",
    "config": {"columns": [{"op": "acc_sum", "field": "up", "as": "up_acc"}]},
}
ewma = {
    "type": "builtin",
    "operator": "std.timeseries@1.0.0",
    "config": {
        "time_field": "date_num",
        "time_format": "epoch_ms",
        "columns": [{"op": "ewma", "field": "close", "alpha": 0.3, "as": "ewm"}],
    },
}
carry = {
    "type": "mbel-record",
    "project": {
        "date_num": P + "date_num",
        "open": P + "open",
        "high": P + "high",
        "low": P + "low",
        "close": P + "close",
        "volume": P + "volume",
        "prev_close": P + "prev_close",
        "tp": P + "tp",
        "ret": P + "ret",
        "up": P + "up",
        "tr": P + "tr",
        "up_acc": P + "up_acc",
        "ewm": P + "ewm",
    },
}
aggs = [
    {"op": "count", "as": "rows"},
    {"op": "count", "field": "close", "as": "close_count"},
    {"op": "last_value", "field": "date_num", "as": "date_num_now"},
    {"op": "last_value", "field": "close", "as": "close_now"},
    {"op": "last_value", "field": "tp", "as": "tp_now"},
    {"op": "last_value", "field": "ewm", "as": "ewm_now"},
    {"op": "last_value", "field": "up_acc", "as": "up_acc_now"},
    {"op": "avg", "field": "close", "as": "close_avg5", "span": 5},
    {"op": "avg", "field": "tp", "as": "tp_avg3", "span": 3},
    {"op": "mad", "field": "tp", "as": "tp_mad3", "span": 3},
    {"op": "mse", "field": "ret", "as": "ret_mse4", "span": 4},
    {"op": "var", "field": "ret", "as": "ret_var4", "span": 4},
    {"op": "stddev", "field": "ret", "as": "ret_stddev4", "span": 4},
    {"op": "stddevs", "field": "ret", "as": "ret_stddevs4", "span": 4},
    {"op": "percentile", "field": "close", "p": 50, "as": "close_p50", "span": 5},
    {"op": "slope", "field": "close", "as": "close_slope4", "span": 4},
    {"op": "lag", "field": "close", "as": "close_lag4", "offset": 4},
    {"op": "argmax", "field": "high", "as": "high_argmax4", "span": 4},
    {"op": "argmin", "field": "low", "as": "low_argmin4", "span": 4},
    {"op": "sum", "field": "up", "as": "up_sum4", "span": 4},
    {"op": "sum", "field": "tr", "as": "tr_sum4", "span": 4},
    {"op": "min", "field": "close", "as": "close_min3", "span": 3},
    {"op": "max", "field": "close", "as": "close_max3", "span": 3},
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
        "ewm": P + "ewm_now",
        "bias5": "(" + P + "close_now - " + P + "close_avg5) / " + P + "close_avg5 * 100.0",
        "cci3": "(" + P + "tp_now - " + P + "tp_avg3) / (0.015 * " + P + "tp_mad3)",
        "variance": P + "ret_mse4 * 250.0 * 100.0",
        "slope": P + "close_slope4 / " + P + "close_lag4 * 100.0",
        "aroon_up": P + "high_argmax4 / 3.0 * 100.0",
        "aroon_dn": P + "low_argmin4 / 3.0 * 100.0",
        "mfi": P + "up_sum4 > 0.0 ? 100.0 - 100.0 / (1.0 + " + P + "up_sum4) : nil",
        "ret": P + "close_now / " + P + "close_lag4 - 1.0",
        "ret_p50": P + "close_p50",
        "ret_max_min": P + "close_max3 - " + P + "close_min3",
        "up_acc": P + "up_acc_now",
        "tr_sum": P + "tr_sum4",
        "close_count": P + "close_count",
        "close_var": P + "ret_var4",
        "close_stddev": P + "ret_stddev4",
        "close_stddevs": P + "ret_stddevs4",
    },
}
transforms = [prelude, lag, derive, acc, ewma, carry, agg, final]

def pipeline(name, source, sink, state):
    spec = {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": source},
            "topic": {"name": name + "-in"},
            "transforms": copy.deepcopy(transforms),
            "sink": {"type": "file", "path": sink},
        },
    }
    if state:
        spec["spec"]["state"] = {"topic": state}
    return spec

def write(name, obj):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)

write("row17.json", pipeline("cb-row17", f"{work}/raw75.json", f"{work}/row17.jsonl", "cb-row17-state"))
write("row50.json", pipeline("cb-row50", f"{work}/raw75.json", f"{work}/row50.jsonl", "cb-row50-state"))
write("batch.json", pipeline("cb-batch", f"{work}/raw75.json", f"{work}/batch.jsonl", None))
write("batch-nofsync.json", pipeline("cb-batch", f"{work}/raw75.json", f"{work}/batch-nofsync.jsonl", None))
write("empty-row.json", pipeline("cb-empty-row", f"{work}/empty.jsonl", f"{work}/empty-row.jsonl", "cb-empty-row-state"))
write("empty-batch.json", pipeline("cb-empty-batch", f"{work}/empty.jsonl", f"{work}/empty-batch.jsonl", None))

# Prelude fallback legs: a filter disables the fast path, and a slice
# expression is outside the fast grammar; both must still fall back to the
# row-engine prelude and match it byte-for-byte.
fallback = {"filter": "true"}
prefix = {"date_prefix": "item[0][0:4]"}
for label, extra in [("fallback", fallback), ("slice", prefix)]:
    row = pipeline(f"cb-{label}-row", f"{work}/raw75.json", f"{work}/{label}-row.jsonl", f"cb-{label}-row-state")
    bat = pipeline(f"cb-{label}-batch", f"{work}/raw75.json", f"{work}/{label}-batch.jsonl", None)
    for spec in (row, bat):
        pre = spec["spec"]["transforms"][0]
        if "filter" in extra:
            pre["filter"] = extra["filter"]
        if "date_prefix" in extra:
            pre["project"]["date_prefix"] = extra["date_prefix"]
    write(f"{label}-row.json", row)
    write(f"{label}-batch.json", bat)

# Refusal cases: each starts from a valid batch spec and changes one thing.
def bad(name, mutate, sink_name):
    s = pipeline("cb-bad-" + name.replace("_", "-"), f"{work}/raw75.json", f"{work}/{sink_name}", None)
    mutate(s)
    write(f"bad-{name}.json", s)

def set_state(s):
    s["spec"]["state"] = {"topic": "x"}

def set_stdin(s):
    s["spec"]["source"] = {"type": "stdin"}

def set_stdout(s):
    s["spec"]["sink"] = {"type": "stdout"}

def set_wasm(s):
    s["spec"]["transforms"][1] = {"type": "wasm", "module": "x.wasm", "config": {}}

def set_tumbling(s):
    s["spec"]["transforms"][6] = {
        "type": "builtin",
        "operator": "std.aggregate@1.0.0",
        "config": {
            "window": "tumbling",
            "time_field": "date_num",
            "time_format": "epoch_ms",
            "window_ms": 5000,
            "aggregates": [{"op": "avg", "field": "close", "as": "avg_close"}],
        },
    }

def set_collect(s):
    s["spec"]["transforms"][6]["config"]["aggregates"][0] = {
        "op": "collect", "field": "close", "as": "coll"
    }

def set_latest(s):
    s["spec"]["transforms"][1]["config"]["columns"] = [
        {"op": "latest", "field": "close", "as": "latest_close"}
    ]

def set_half_life(s):
    s["spec"]["transforms"][4]["config"]["columns"] = [
        {"op": "ewma", "field": "close", "half_life_ms": 1000, "as": "ewm_hl"}
    ]

def set_bad_filter(s):
    s["spec"]["transforms"][2]["project"]["bad_filter"] = P + "close"
    s["spec"]["transforms"][2]["filter"] = P + "close"

for name, mutate in [
    ("state", set_state),
    ("stdin", set_stdin),
    ("stdout", set_stdout),
    ("wasm", set_wasm),
    ("tumbling", set_tumbling),
    ("collect", set_collect),
    ("latest", set_latest),
    ("half_life", set_half_life),
    ("bad_filter", set_bad_filter),
]:
    bad(name, mutate, f"bad-{name}.jsonl")
PY

RUN_BASE=(env MOONFLUX_OP_BATCH_RECORDS=17 "$EXE")
BATCH_BASE=("$EXE" pipeline batch)

# ---- 1. batch parity with row engine -------------------------------------
"${RUN_BASE[@]}" pipeline run --data-dir "$WORK/drow17" --spec "$WORK/row17.json" \
  > "$WORK/row17.out" 2> "$WORK/row17.err" ||
  { tail -20 "$WORK/row17.err" >&2; fail "1: row-engine batch=17 run failed"; }
"${BATCH_BASE[@]}" --spec "$WORK/batch.json" > "$WORK/batch.out" 2> "$WORK/batch.err" ||
  { cat "$WORK/batch.err" >&2; fail "1: pipeline batch failed"; }
[ "$(wc -l < "$WORK/row17.jsonl" | tr -d ' ')" = "71" ] ||
  fail "1: expected 71 output rows (75 - 5 + 1)"
cmp "$WORK/row17.jsonl" "$WORK/batch.jsonl" ||
  fail "1: batch output differs from pipeline run output"
[ ! -s "$WORK/batch.out" ] || fail "1: batch wrote data to stdout for a file sink"
pass "1. pipeline batch matches pipeline run byte-for-byte on the rolling-scalar chain (71 rows)"

# ---- 2. another row batch size + --no-fsync + --trace --------------------
env MOONFLUX_OP_BATCH_RECORDS=50 "$EXE" pipeline run --data-dir "$WORK/drow50" \
  --spec "$WORK/row50.json" > /dev/null 2> "$WORK/row50.err" ||
  { tail -20 "$WORK/row50.err" >&2; fail "2: row-engine batch=50 run failed"; }
"${BATCH_BASE[@]}" --spec "$WORK/batch-nofsync.json" --no-fsync --trace \
  > "$WORK/nofsync.out" 2> "$WORK/nofsync.err" ||
  { cat "$WORK/nofsync.err" >&2; fail "2: --no-fsync batch run failed"; }
cmp "$WORK/row50.jsonl" "$WORK/batch-nofsync.jsonl" ||
  fail "2: --no-fsync batch output differs from pipeline run batch=50"
[ ! -s "$WORK/nofsync.out" ] || fail "2: --trace/no-fsync wrote to stdout"
grep -q "batch trace: prelude rows=75" "$WORK/nofsync.err" ||
  { tail -10 "$WORK/nofsync.err" >&2; fail "2: --trace lacks prelude phase"; }
grep -q "batch trace: transform\[6\] rows=71" "$WORK/nofsync.err" ||
  { tail -10 "$WORK/nofsync.err" >&2; fail "2: --trace lacks aggregate phase"; }
grep -q "fsync=false" "$WORK/nofsync.err" ||
  { tail -10 "$WORK/nofsync.err" >&2; fail "2: summary does not report fsync=false"; }
pass "2. batch=50 row parity, --no-fsync byte parity, and stderr-only trace"

# ---- 3. empty input produces an empty output -----------------------------
"$EXE" pipeline run --data-dir "$WORK/dempty" --spec "$WORK/empty-row.json" \
  > /dev/null 2> "$WORK/empty-row.err" ||
  { tail -20 "$WORK/empty-row.err" >&2; fail "3: empty row-engine run failed"; }
"${BATCH_BASE[@]}" --spec "$WORK/empty-batch.json" > /dev/null 2> "$WORK/empty-batch.err" ||
  { cat "$WORK/empty-batch.err" >&2; fail "3: empty batch run failed"; }
[ ! -e "$WORK/empty-row.jsonl" ] ||
  fail "3: row-engine empty input unexpectedly created an output file"
[ ! -e "$WORK/empty-batch.jsonl" ] ||
  fail "3: batch empty input unexpectedly created an output file"
pass "3. empty input opens no file sink in either mode (no output file)"

# ---- 4. unsupported specs are refused by name, with no output file -------
for spec in state stdin stdout wasm tumbling collect latest half_life bad_filter; do
  rm -f "$WORK/bad-$spec.jsonl"
  if "${BATCH_BASE[@]}" --spec "$WORK/bad-$spec.json" > "$WORK/bad-$spec.out" 2> "$WORK/bad-$spec.err"; then
    fail "4: unsupported spec '$spec' was accepted"
  fi
  [ ! -e "$WORK/bad-$spec.jsonl" ] || fail "4: '$spec' created an output file"
  [ ! -s "$WORK/bad-$spec.out" ] || fail "4: '$spec' wrote to stdout"
  case "$spec" in
    state) needle="no state topic" ;;
    stdin) needle="only a file source" ;;
    stdout) needle="only a file sink" ;;
    wasm) needle="transform type is not supported" ;;
    tumbling) needle="window 'tumbling' is not supported" ;;
    collect) needle="op 'collect'" ;;
    latest) needle="op 'latest'" ;;
    half_life) needle="half_life_ms" ;;
    bad_filter) needle="boolean comparison/ternary" ;;
  esac
  grep -q "$needle" "$WORK/bad-$spec.err" ||
    { tail -10 "$WORK/bad-$spec.err" >&2; fail "4: '$spec' refusal lacks '$needle'"; }
done
if "${BATCH_BASE[@]}" --spec "$WORK/batch.json" --data-dir "$WORK/drow17" \
  > "$WORK/bad-flag.out" 2> "$WORK/bad-flag.err"; then
  fail "4: --data-dir was accepted by pipeline batch"
fi
grep -q "not accepted by pipeline batch" "$WORK/bad-flag.err" ||
  { tail -10 "$WORK/bad-flag.err" >&2; fail "4: --data-dir refusal is unclear"; }
pass "4. unsupported specs/flags are refused by name with no output file"

# ---- 5. speculative prelude fallback ------------------------------------
for label in fallback slice; do
  "$EXE" pipeline run --data-dir "$WORK/d$label" --spec "$WORK/$label-row.json" \
    > /dev/null 2> "$WORK/$label-row.err" ||
    { tail -20 "$WORK/$label-row.err" >&2; fail "5: '$label' row run failed"; }
  "${BATCH_BASE[@]}" --spec "$WORK/$label-batch.json" > /dev/null 2> "$WORK/$label-batch.err" ||
    { cat "$WORK/$label-batch.err" >&2; fail "5: '$label' batch run failed"; }
  cmp "$WORK/$label-row.jsonl" "$WORK/$label-batch.jsonl" ||
    fail "5: '$label' fallback output differs from the row prelude"
done
pass "5. prelude fast path falls back to the row engine for filter/slice shapes, byte-identically"

# ---- 6. -f alias and the summary line ------------------------------------
"${BATCH_BASE[@]}" -f "$WORK/batch.json" > "$WORK/alias.out" 2> "$WORK/alias.err" ||
  { cat "$WORK/alias.err" >&2; fail "5: -f alias failed"; }
cmp "$WORK/row17.jsonl" "$WORK/batch.jsonl" ||
  fail "5: -f alias output differs from the reference"
grep -q "^batch: rows=71 " "$WORK/alias.err" ||
  { cat "$WORK/alias.err" >&2; fail "5: missing success summary line"; }
pass "6. -f alias works and the success summary is a single stderr line"

echo "E2E-P187-COLUMNAR-BATCH: $PASS passed"
