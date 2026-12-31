#!/bin/bash
# E2E-P182-NATIVE-SERIES: native std.analytic and std.timeseries parity.
#
# The analytic/timeseries operators used to be wasm-only: every stage paid a
# wasmtime instance and a fuel meter, and a 1250-record stage needed ~25
# wasm calls because a call can only spend 50M instructions. They now have
# the same native builtin runtime as aggregate/threshold-run (shared logic
# package + thin wasm wrapper). This gate proves the builtin and wasm
# wrappers still agree exactly, that state records are interchangeable, and
# that the builtin path needs no wasm artifact or libwasmtime:
#
#   1. analytic (lag/acc_sum/acc_avg/changed_col): builtin vs wasm output and
#      state-topic records are byte-identical (two call-sized pieces)
#   2. timeseries (rate/ewma): same
#   3. mixed runtime state: a wasm run continuing from native state matches
#      a wasm-only data dir run twice
#   4. builtin-only analytic+timeseries run in a clean cwd with no operators
#      directory and an impossible wasmtime library path
#   5. operator list/describe report both as builtin
#
# Runs after scripts/build-operators.sh (wasm guests must be built and
# import-free); standalone, build them first.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
VECTOR="$ROOT/scripts/testdata/native-series-vectors.jsonl"
[ -f "$VECTOR" ] || { echo "missing fixture $VECTOR" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p182.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0
fail() { echo "E2E-P182-NATIVE-SERIES FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P182-NATIVE-SERIES PASS: $*"; PASS=$((PASS + 1)); }

op_wasm() {
  local f="$ROOT/_build/wasm/debug/build/apps/$1/$1.wasm"
  [ -f "$f" ] || f="$ROOT/_build/wasm/release/build/apps/$1/$1.wasm"
  [ -f "$f" ] || fail "missing wasm artifact for $1 (run scripts/build-operators.sh)"
  echo "$f"
}

# spec <out> <transform-json...>; state topic is always "st"
spec() {
  local out="$1"; shift
  local joins=""
  local t
  for t in "$@"; do
    if [ -n "$joins" ]; then joins="$joins,"; fi
    joins="$joins$t"
  done
  cat > "$out" <<SPEC
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "native-series" },
  "spec": {
    "source": { "type": "file", "path": "$VECTOR" },
    "transforms": [ $joins ],
    "topic": { "name": "native-series-in" },
    "state": { "topic": "st" },
    "sink": { "type": "stdout" }
  }
}
SPEC
}

run_spec() { # $1 = spec, $2 = data dir, $3 = stdout file
  env MOONFLUX_OP_BATCH_RECORDS=2 "$EXE" pipeline run --spec "$1" --data-dir "$2" > "$3" 2> "$3.err"
}

state_of() {
  "$EXE" consume --topic st --from 0 --data-dir "$1" 2>/dev/null | cut -f1,3,4
}

KEY='{"type":"mbel-record","key":"\"a\""}'

# ---- 1. analytic: builtin vs wasm --------------------------------------
AN_CFG='{"columns":[{"op":"lag","field":"v","offset":1,"default":0,"as":"prev"},{"op":"acc_sum","field":"amount","as":"total"},{"op":"acc_avg","field":"amount","as":"avg"},{"op":"changed_col","field":"v","as":"changed"}]}'
ANW="$(op_wasm operator-analytic)"
spec "$WORK/an-b.json" "$KEY" "{\"type\":\"builtin\",\"operator\":\"std.analytic@1.0.0\",\"config\":$AN_CFG}"
spec "$WORK/an-w.json" "$KEY" "{\"type\":\"wasm\",\"module\":\"$ANW\",\"config\":$AN_CFG}"
run_spec "$WORK/an-b.json" "$WORK/dan-b" "$WORK/an-b.out" || { cat "$WORK/an-b.out.err"; fail "1: builtin analytic failed"; }
run_spec "$WORK/an-w.json" "$WORK/dan-w" "$WORK/an-w.out" || { cat "$WORK/an-w.out.err"; fail "1: wasm analytic failed"; }
[ "$(wc -l < "$WORK/an-b.out" | tr -d ' ')" = "8" ] || fail "1: analytic should emit one row per input record"
diff -u "$WORK/an-w.out" "$WORK/an-b.out" || fail "1: builtin analytic output differs from wasm"
state_of "$WORK/dan-b" > "$WORK/an-b.state"
state_of "$WORK/dan-w" > "$WORK/dan-w.state"
diff -u "$WORK/dan-w.state" "$WORK/an-b.state" || fail "1: builtin analytic state differs from wasm"
grep -q '"total":' "$WORK/an-b.out" && grep -q '"changed":' "$WORK/an-b.out" || fail "1: analytic columns missing from output"
pass "1. builtin and wasm analytic emit identical output and state-topic records"

# ---- 2. timeseries: builtin vs wasm ------------------------------------
TS_CFG='{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"rate","field":"v","as":"rate_v"},{"op":"ewma","field":"v","alpha":0.3,"as":"ewm_v"}]}'
TSW="$(op_wasm operator-timeseries)"
spec "$WORK/ts-b.json" "$KEY" "{\"type\":\"builtin\",\"operator\":\"std.timeseries@1.0.0\",\"config\":$TS_CFG}"
spec "$WORK/ts-w.json" "$KEY" "{\"type\":\"wasm\",\"module\":\"$TSW\",\"config\":$TS_CFG}"
run_spec "$WORK/ts-b.json" "$WORK/dts-b" "$WORK/ts-b.out" || { cat "$WORK/ts-b.out.err"; fail "2: builtin timeseries failed"; }
run_spec "$WORK/ts-w.json" "$WORK/dts-w" "$WORK/ts-w.out" || { cat "$WORK/ts-w.out.err"; fail "2: wasm timeseries failed"; }
[ "$(wc -l < "$WORK/ts-b.out" | tr -d ' ')" = "8" ] || fail "2: timeseries should emit one row per input record"
diff -u "$WORK/ts-w.out" "$WORK/ts-b.out" || fail "2: builtin timeseries output differs from wasm"
state_of "$WORK/dts-b" > "$WORK/ts-b.state"
state_of "$WORK/dts-w" > "$WORK/ts-w.state"
diff -u "$WORK/ts-w.state" "$WORK/ts-b.state" || fail "2: builtin timeseries state differs from wasm"
pass "2. builtin and wasm timeseries emit identical output and state-topic records"

# ---- 3. mixed runtime: wasm continuing from native state ---------------
run_spec "$WORK/an-b.json" "$WORK/mix" "$WORK/mix1" || { cat "$WORK/mix1.err"; fail "3: native first analytic run failed"; }
run_spec "$WORK/an-w.json" "$WORK/mix" "$WORK/mix2" || { cat "$WORK/mix2.err"; fail "3: wasm analytic after native failed"; }
run_spec "$WORK/an-w.json" "$WORK/ww" "$WORK/ww1" || { cat "$WORK/ww1.err"; fail "3: wasm analytic first run failed"; }
run_spec "$WORK/an-w.json" "$WORK/ww" "$WORK/ww2" || { cat "$WORK/ww2.err"; fail "3: wasm analytic second run failed"; }
diff -u "$WORK/ww1" "$WORK/mix1" || fail "3: first runs differ"
diff -u "$WORK/ww2" "$WORK/mix2" || fail "3: wasm continuing from native state differs from wasm continuing from wasm state"
state_of "$WORK/mix" > "$WORK/mix.state"
state_of "$WORK/ww" > "$WORK/ww.state"
diff -u "$WORK/ww.state" "$WORK/mix.state" || fail "3: final state differs between mixed and wasm-only runs"
pass "3. wasm analytic continues from native state exactly as from wasm state"

# ---- 4. builtin-only: no operators dir, no libwasmtime ------------------
mkdir -p "$WORK/empty-ops" "$WORK/clean"
(
  cd "$WORK/clean" &&
    env -u MOONFLUX_OPERATORS_DIR \
      MOONFLUX_OPERATORS_DIR="$WORK/empty-ops" \
      MOONFLUX_WASMTIME_LIB="$WORK/no-such-libwasmtime.dylib" \
      MOONFLUX_OP_BATCH_RECORDS=2 \
      "$EXE" pipeline run --spec "$WORK/ts-b.json" --data-dir "$WORK/d-clean" \
      > "$WORK/clean.out" 2> "$WORK/clean.err"
) || { cat "$WORK/clean.err"; fail "4: builtin analytic/timeseries run needed wasm or wasmtime"; }
diff -u "$WORK/ts-w.out" "$WORK/clean.out" || fail "4: clean-cwd builtin timeseries output differs from the wasm reference"
pass "4. builtin analytic/timeseries run in a clean cwd with no wasm artifacts and no libwasmtime"

# ---- 5. operator list/describe report both as builtin -------------------
"$EXE" operator list > "$WORK/list.out" 2>&1 || { cat "$WORK/list.out"; fail "5: operator list failed"; }
grep -q "operator-analytic	builtin	std.analytic@1.0.0	stateful	builtin" "$WORK/list.out" \
  || { cat "$WORK/list.out"; fail "5: analytic not listed as builtin"; }
grep -q "operator-timeseries	builtin	std.timeseries@1.0.0	temporal	builtin" "$WORK/list.out" \
  || { cat "$WORK/list.out"; fail "5: timeseries not listed as builtin"; }
"$EXE" operator describe --operator std.timeseries@1.0.0 > "$WORK/desc.out" 2>&1 || { cat "$WORK/desc.out"; fail "5: describe failed"; }
grep -q "module      builtin" "$WORK/desc.out" || { cat "$WORK/desc.out"; fail "5: describe does not say builtin"; }
pass "5. operator list/describe report analytic and timeseries as builtin"

echo "E2E-P182-NATIVE-SERIES: $PASS passed"
