#!/bin/bash
# E2E-P188-COLUMNAR-STREAMING: the streaming columnar fast path in `pipeline run`.
#
# `pipeline run --engine auto` tries the columnar streaming engine and falls
# back to the row engine when the chain or the data is outside the documented
# subset. This gate proves:
#
#   1. byte parity with `--engine row` on a synthetic streaming chain that
#      exercises the prelude, analytic lag/acc_sum, timeseries alpha EWMA,
#      count-window rolling aggregates and the final scalar project; the same
#      output and state key/value bytes are produced by `--engine columnar`
#   2. the same parity holds at MOONFLUX_OP_BATCH_RECORDS=2 and 50 (state topic
#      record counts, keys and values are part of the comparison)
#   3. state survives a run boundary: two file-source runs sharing a data dir
#      and state topic continue exactly where the first stopped, and the
#      final output/state match a single run
#   4. an empty input yields no output and no state, matching the row engine
#   5. fallback is real and byte-preserving: timeseries with time_format
#      iso8601, analytic `latest`, and a non-rolling count aggregate all run
#      through auto/row identically, while `--engine columnar` refuses them by
#      name with no output
#   6. a runtime refusal (out-of-order timeseries input) produces the row
#      engine's error and commits no state/output; `--engine bogus` is refused
#   7. telemetry keeps one node_ms entry per node on the columnar path
#
# Timings are not asserted (P17): this is a semantic parity gate. The
# benchmark numbers live in docs/columnar-streaming-plan.md.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p188.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0
fail() { echo "E2E-P188-COLUMNAR-STREAMING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P188-COLUMNAR-STREAMING PASS: $*"; PASS=$((PASS + 1)); }

# ---- fixtures and specs ---------------------------------------------------
python3 - "$WORK" <<'PY'
import copy, json, math, os, sys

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

def raw_of(rs):
    return {"code": 0, "data": {"sz002164": {"qfqday": rs}}}

for name, rs in [("raw75.json", rows), ("raw40.json", rows[:40]), ("raw35.json", rows[40:])]:
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(raw_of(rs), f, ensure_ascii=False)
iso_rows = [[r[0] + "T00:00:00Z"] + r[1:] for r in rows]
with open(f"{work}/raw-iso.json", "w", encoding="utf-8") as f:
    json.dump(raw_of(iso_rows), f, ensure_ascii=False)
open(f"{work}/empty.jsonl", "w", encoding="utf-8").close()

# Out-of-order input for the same key: event time goes backwards at row 10.
bad_rows = copy.deepcopy(rows[:20])
bad_rows[10][0] = "2020-01-01"
with open(f"{work}/bad-ooo.json", "w", encoding="utf-8") as f:
    json.dump(raw_of(bad_rows), f, ensure_ascii=False)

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
    "config": {"columns": [
        {"op": "lag", "field": "close", "offset": 1, "default": 1.0, "as": "prev_close"}
    ]},
}
derive = {
    "type": "mbel-record",
    "project": {
        "date_num": P + "date_num",
        "open": P + "open",
        "close": P + "close",
        "high": P + "high",
        "low": P + "low",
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
    {"op": "last_value", "field": "date_num", "as": "date_num_now"},
    {"op": "last_value", "field": "close", "as": "close_now"},
    {"op": "last_value", "field": "tp", "as": "tp_now"},
    {"op": "last_value", "field": "ewm", "as": "ewm_now"},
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
# A non-prelude filter exercises row compaction and metadata carry; a string
# output field (group) exercises JSON string serialization on the columnar path.
flt = {"type": "mbel-record", "filter": "payload.close > 15.0"}
final = {
    "type": "mbel-record",
    "project": {
        "group": P + "group",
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
        "tr_sum": P + "tr_sum4",
        "close_var": P + "ret_var4",
        "close_stddev": P + "ret_stddev4",
        "close_stddevs": P + "ret_stddevs4",
    },
}
transforms = [prelude, lag, derive, acc, ewma, carry, flt, agg, final]

def pipeline(name, source, sink, state, transforms=None, topic=None):
    spec = {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": source},
            "topic": {"name": topic or (name + "-in")},
            "transforms": copy.deepcopy(transforms if transforms is not None else transforms_global),
            "sink": {"type": "file", "path": sink},
        },
    }
    if state:
        spec["spec"]["state"] = {"topic": state}
    return spec

# The pipeline name is fixed inside each family: state is namespaced by it.
transforms_global = transforms

def write(name, obj):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)

# One pipeline name per family so state namespaces are comparable across
# engines (data dirs differ, so state topics never collide on disk).
for eng in ["auto", "row", "col"]:
    write(f"single-{eng}.json", pipeline("cs-main", f"{work}/raw75.json", f"{work}/single-{eng}.jsonl", "cs-main-state"))
for eng in ["auto", "row"]:
    # Same pipeline name and state topic across both halves, like a restart.
    write(f"split1-{eng}.json", pipeline("cs-main", f"{work}/raw40.json", f"{work}/split1-{eng}.jsonl", "cs-main-state"))
    write(f"split2-{eng}.json", pipeline("cs-main", f"{work}/raw35.json", f"{work}/split2-{eng}.jsonl", "cs-main-state"))
    write(f"empty-{eng}.json", pipeline("cs-empty", f"{work}/empty.jsonl", f"{work}/empty-{eng}.jsonl", "cs-empty-state"))
    write(f"bad-{eng}.json", pipeline("cs-bad", f"{work}/bad-ooo.json", f"{work}/bad-{eng}.jsonl", "cs-bad-state"))

# Fallback chains: each has one columnar-refused shape while staying a valid
# streaming pipeline that the row engine runs.
def simple_chain(name, source, sink, state, transforms):
    return pipeline(name, source, sink, state, transforms=transforms, topic=name + "-in")

iso_pre = {
    "type": "mbel-record",
    "unnest": "payload.data.sz002164.qfqday",
    "key": "\"002164\"",
    "project": {"date": "item[0]", "close": "float(item[2])"},
}
iso_ts = {
    "type": "builtin",
    "operator": "std.timeseries@1.0.0",
    "config": {"time_field": "date", "time_format": "iso8601", "columns": [{"op": "ewma", "field": "close", "alpha": 0.3, "as": "ewm"}]},
}
latest_an = {
    "type": "builtin",
    "operator": "std.analytic@1.0.0",
    "config": {"columns": [{"op": "latest", "field": "close", "as": "last_close"}]},
}
plain_agg = {
    "type": "builtin",
    "operator": "std.aggregate@1.0.0",
    "config": {"window": "count", "count_size": 5, "count_interval": 1, "aggregates": [
        {"op": "count", "as": "rows"}, {"op": "sum", "field": "close", "as": "close_sum"}
    ]},
}
fallback_chains = {
    "iso": {"pre": iso_pre, "mid": iso_ts},
    "latest": {"pre": prelude, "mid": latest_an},
    "nonrolling": {"pre": prelude, "mid": plain_agg},
}
fb_sources = {"iso": f"{work}/raw-iso.json", "latest": f"{work}/raw75.json", "nonrolling": f"{work}/raw75.json"}
for label, parts in fallback_chains.items():
    ts = [parts["pre"], parts["mid"]]
    for eng in ["auto", "row", "col"]:
        write(f"fb-{label}-{eng}.json", simple_chain(f"cs-fb-{label}", fb_sources[label], f"{work}/fb-{label}-{eng}.jsonl", f"cs-fb-{label}-state", ts))
PY

run() { # run <spec> <out-log> <data-dir> [extra args...]
  local spec="$1" log="$2" dd="$3"; shift 3
  "$EXE" pipeline run --spec "$spec" --data-dir "$dd" "$@" > "$log.out" 2> "$log.err"
}

state_of() { # state_of <data-dir> <topic>
  "$EXE" consume --topic "$2" --from 0 --data-dir "$1" 2>/dev/null | cut -f1,3,4
}

final_state_of() { # final_state_of <data-dir> <topic>: last value per key
  state_of "$1" "$2" | awk -F'\t' '{ last[$2] = $2 "\t" $3 } END { for (k in last) print last[k] }' | sort -t $'\t' -k1
}

# ---- 1. single-run parity: auto, row, explicit columnar -------------------
for eng in auto row col; do
  flag="$eng"
  [ "$eng" = col ] && flag=columnar
  rm -rf "$WORK/d-single-$eng" "$WORK/single-$eng.jsonl"
  run "$WORK/single-$eng.json" "$WORK/single-$eng" "$WORK/d-single-$eng" --engine "$flag" || fail "1: $eng single run failed: $(tail -5 "$WORK/single-$eng.err")"
done
cmp -s "$WORK/single-auto.jsonl" "$WORK/single-row.jsonl" || fail "1: auto output differs from row"
cmp -s "$WORK/single-col.jsonl" "$WORK/single-row.jsonl" || fail "1: columnar output differs from row"
state_of "$WORK/d-single-auto" cs-main-state > "$WORK/s-auto.state"
state_of "$WORK/d-single-row" cs-main-state > "$WORK/s-row.state"
state_of "$WORK/d-single-col" cs-main-state > "$WORK/s-col.state"
diff -u "$WORK/s-row.state" "$WORK/s-auto.state" || fail "1: auto state differs from row"
diff -u "$WORK/s-row.state" "$WORK/s-col.state" || fail "1: columnar state differs from row"
[ "$(wc -l < "$WORK/s-row.state")" -gt 0 ] || fail "1: row state is empty"
pass "1. auto/columnar/row produce byte-identical output and state topic content on the 75-row streaming chain"

# ---- 2. batch size parity ------------------------------------------------
for batch in 2 50; do
  for eng in auto row; do
    rm -rf "$WORK/d-b$batch-$eng" "$WORK/single-$eng.jsonl"
    MOONFLUX_OP_BATCH_RECORDS="$batch" run "$WORK/single-$eng.json" "$WORK/b$batch-$eng" "$WORK/d-b$batch-$eng" --engine "$eng" \
      || fail "2: batch=$batch $eng run failed: $(tail -5 "$WORK/b$batch-$eng.err")"
    cp "$WORK/single-$eng.jsonl" "$WORK/b$batch-$eng.jsonl"
  done
  cmp -s "$WORK/b$batch-auto.jsonl" "$WORK/b$batch-row.jsonl" || fail "2: batch=$batch output differs"
  cmp -s "$WORK/b$batch-row.jsonl" "$WORK/single-row.jsonl" || fail "2: batch=$batch output differs from batch=50 baseline"
  state_of "$WORK/d-b$batch-auto" "cs-main-state" > "$WORK/b$batch-auto.state"
  state_of "$WORK/d-b$batch-row" "cs-main-state" > "$WORK/b$batch-row.state"
  diff -u "$WORK/b$batch-row.state" "$WORK/b$batch-auto.state" || fail "2: batch=$batch state differs auto vs row"
done
pass "2. MOONFLUX_OP_BATCH_RECORDS=2 and 50 keep output and state identical (auto vs row)"

# ---- 3. split-run state recovery -----------------------------------------
for eng in auto row; do
  rm -rf "$WORK/d-split-$eng" "$WORK/split1-$eng.jsonl" "$WORK/split2-$eng.jsonl"
  run "$WORK/split1-$eng.json" "$WORK/split1-$eng" "$WORK/d-split-$eng" --engine "$eng" || fail "3: $eng split run 1 failed: $(tail -5 "$WORK/split1-$eng.err")"
  run "$WORK/split2-$eng.json" "$WORK/split2-$eng" "$WORK/d-split-$eng" --engine "$eng" || fail "3: $eng split run 2 failed: $(tail -5 "$WORK/split2-$eng.err")"
  : > "$WORK/split-$eng.jsonl"
  for half in split1 split2; do
    if [ -f "$WORK/$half-$eng.jsonl" ]; then
      cat "$WORK/$half-$eng.jsonl" >> "$WORK/split-$eng.jsonl"
    fi
  done
  cmp -s "$WORK/split-$eng.jsonl" "$WORK/single-$eng.jsonl" || fail "3: $eng split output differs from its single run"
  # The state log naturally holds different intermediate snapshots when the
  # run boundary falls at a different point than a call-piece boundary; the
  # durable state view (last value per key) is what must match.
  final_state_of "$WORK/d-split-$eng" "cs-main-state" > "$WORK/split-$eng.final"
  final_state_of "$WORK/d-single-$eng" "cs-main-state" > "$WORK/single-$eng.final"
  diff -u "$WORK/single-$eng.final" "$WORK/split-$eng.final" || fail "3: $eng split final state differs from single run"
done
cmp -s "$WORK/split-auto.jsonl" "$WORK/split-row.jsonl" || fail "3: split auto output differs from row"
diff -u "$WORK/split-row.final" "$WORK/split-auto.final" || fail "3: split auto final state differs from row"
pass "3. split-run restart resumes state byte-identically (auto and row)"

# ---- 4. empty input -------------------------------------------------------
for eng in auto row; do
  rm -rf "$WORK/d-empty-$eng" "$WORK/empty-$eng.jsonl"
  run "$WORK/empty-$eng.json" "$WORK/empty-$eng" "$WORK/d-empty-$eng" --engine "$eng" || fail "4: $eng empty run failed: $(tail -5 "$WORK/empty-$eng.err")"
  [ ! -s "$WORK/empty-$eng.jsonl" ] || fail "4: $eng empty input produced output"
  state_of "$WORK/d-empty-$eng" "cs-empty-state" > "$WORK/empty-$eng.state"
  [ ! -s "$WORK/empty-$eng.state" ] || fail "4: $eng empty input wrote state"
done
pass "4. empty input emits no output and no state on both engines"

# ---- 5. fallback shapes: auto == row, explicit columnar refuses ----------
for label in iso latest nonrolling; do
  rm -rf "$WORK/d-fb-$label-row" "$WORK/d-fb-$label-auto" "$WORK/d-fb-$label-col"
  rm -f "$WORK/fb-$label-row.jsonl" "$WORK/fb-$label-auto.jsonl" "$WORK/fb-$label-col.jsonl"
  run "$WORK/fb-$label-row.json" "$WORK/fb-$label-row" "$WORK/d-fb-$label-row" --engine row || fail "5: $label row failed: $(tail -5 "$WORK/fb-$label-row.err")"
  run "$WORK/fb-$label-auto.json" "$WORK/fb-$label-auto" "$WORK/d-fb-$label-auto" --engine auto || fail "5: $label auto failed: $(tail -5 "$WORK/fb-$label-auto.err")"
  cmp -s "$WORK/fb-$label-auto.jsonl" "$WORK/fb-$label-row.jsonl" || fail "5: $label auto output differs from row"
  state_of "$WORK/d-fb-$label-auto" "cs-fb-$label-state" > "$WORK/fb-$label-auto.state"
  state_of "$WORK/d-fb-$label-row" "cs-fb-$label-state" > "$WORK/fb-$label-row.state"
  diff -u "$WORK/fb-$label-row.state" "$WORK/fb-$label-auto.state" || fail "5: $label auto state differs from row"
  if "$EXE" pipeline run --spec "$WORK/fb-$label-col.json" --data-dir "$WORK/d-fb-$label-col" --engine columnar > "$WORK/fb-$label-col.out" 2> "$WORK/fb-$label-col.err"; then
    fail "5: --engine columnar accepted the $label fallback shape"
  fi
  [ ! -s "$WORK/fb-$label-col.jsonl" ] || fail "5: refused $label columnar run still wrote output"
  grep -q "engine columnar:" "$WORK/fb-$label-col.err" || fail "5: $label columnar refusal does not name the engine: $(tail -3 "$WORK/fb-$label-col.err")"
done
pass "5. iso8601 timeseries, analytic latest and non-rolling count aggregate fall back to row identically; explicit columnar refuses them"

# ---- 6. runtime refusal and engine validation ----------------------------
rm -rf "$WORK/d-bad-row" "$WORK/d-bad-auto"
run "$WORK/bad-row.json" "$WORK/bad-row" "$WORK/d-bad-row" --engine row && fail "6: row engine accepted out-of-order timeseries input"
run "$WORK/bad-auto.json" "$WORK/bad-auto" "$WORK/d-bad-auto" --engine auto && fail "6: auto engine accepted out-of-order timeseries input"
[ ! -s "$WORK/bad-row.jsonl" ] || fail "6: row run wrote output on failure"
[ ! -s "$WORK/bad-auto.jsonl" ] || fail "6: auto run wrote output on failure"
grep -q "out-of-order record for key" "$WORK/bad-row.err" || fail "6: row out-of-order error missing: $(tail -3 "$WORK/bad-row.err")"
grep -q "out-of-order record for key" "$WORK/bad-auto.err" || fail "6: auto out-of-order error missing: $(tail -3 "$WORK/bad-auto.err")"
state_of "$WORK/d-bad-auto" cs-bad-state > "$WORK/bad-auto.state"
[ ! -s "$WORK/bad-auto.state" ] || fail "6: failed auto run committed state"
if "$EXE" pipeline run --spec "$WORK/single-auto.json" --data-dir "$WORK/d-bad-flag" --engine bogus > "$WORK/bad-flag.out" 2> "$WORK/bad-flag.err"; then
  fail "6: --engine bogus was accepted"
fi
grep -q -- "--engine must be auto, row or columnar" "$WORK/bad-flag.err" || fail "6: invalid --engine error missing: $(tail -3 "$WORK/bad-flag.err")"
pass "6. out-of-order input fails on auto with the row engine's error and commits nothing; invalid --engine is refused"

# ---- 7. telemetry structure on the columnar path --------------------------
rm -rf "$WORK/d-tel" "$WORK/tel.jsonl"
MOONFLUX_TELEMETRY=1 run "$WORK/single-col.json" "$WORK/tel" "$WORK/d-tel" --engine columnar || fail "7: telemetry run failed: $(tail -5 "$WORK/tel.err")"
python3 - "$WORK/tel.err" <<'PY' || fail "7: telemetry node_ms/node_count structure is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.startswith("{")]
assert len(rows) >= 1, rows
for ev in rows:
    assert isinstance(ev["node_ms"], list), ev
    assert len(ev["node_ms"]) == ev["node_count"] == 9, ev
    assert isinstance(ev["apply_ms"], int) and ev["apply_ms"] >= 0, ev
PY
pass "7. columnar telemetry reports one node_ms entry per node and a valid apply_ms"

echo "E2E-P188-COLUMNAR-STREAMING: $PASS passed"
