#!/bin/bash
# E2E-P179-NATIVE-STATEFUL-OPERATORS: the stateful half of the native
# builtin runtime (dedupe + counter, the first stateful slice).
#
# What this proves:
#   1. builtin keyfield+dedupe and wasm keyfield+dedupe produce byte-
#      identical output AND byte-identical state-topic records
#   2. builtin counter output/state match the wasm counter exactly, and
#      the values are the running per-key totals (an anchored fixture)
#   3. the same parity holds when a pull is split into call-sized pieces
#      (MOONFLUX_OP_BATCH_RECORDS=2)
#   4. state is interchangeable: a data dir that ran builtin counter once
#      continues correctly on the wasm counter (and matches a wasm-only
#      data dir run twice)
#   5. a stateful builtin without a state topic is refused by name
#   6. a stateful builtin refuses config keys it does not implement
#   7. builtin-only stateful run works from a clean cwd with no operators
#      directory and an impossible wasmtime library path
#
# Runs after scripts/build-operators.sh (the wasm guests must be built and
# import-free); standalone, build them first.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
VECTOR="$ROOT/scripts/testdata/native-stateful-vectors.jsonl"
[ -f "$VECTOR" ] || { echo "missing fixture $VECTOR" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p179.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0

fail() { echo "E2E-P179-NATIVE-STATEFUL-OPERATORS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P179-NATIVE-STATEFUL-OPERATORS PASS: $*"; PASS=$((PASS + 1)); }

op_wasm() {
  local f="$ROOT/_build/wasm/debug/build/apps/$1/$1.wasm"
  [ -f "$f" ] || f="$ROOT/_build/wasm/release/build/apps/$1/$1.wasm"
  [ -f "$f" ] || fail "missing wasm artifact for $1 (run scripts/build-operators.sh)"
  echo "$f"
}

# spec <out> <transform-json...> ; state topic is always "st"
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
  "metadata": { "name": "native-stateful" },
  "spec": {
    "source": { "type": "file", "path": "$VECTOR" },
    "transforms": [ $joins ],
    "topic": { "name": "native-stateful-in" },
    "state": { "topic": "st" },
    "sink": { "type": "stdout" }
  }
}
SPEC
}

run_spec() { # $1 = spec, $2 = data dir, $3 = stdout file
  "$EXE" pipeline run --spec "$1" --data-dir "$2" > "$3" 2> "$3.err"
}

state_of() { # $1 = data dir -> offset,key,value lines of topic "st"
  "$EXE" consume --topic st --from 0 --data-dir "$1" 2>/dev/null | cut -f1,3,4
}

KEY_WASM="$(op_wasm operator-keyfield)"
DEDUPE_WASM="$(op_wasm operator-dedupe)"
COUNTER_WASM="$(op_wasm operator-counter)"
K_B='{"type":"builtin","operator":"std.keyfield@1.0.0","config":{"field":"event_name"}}'
K_W="{\"type\":\"wasm\",\"module\":\"$KEY_WASM\",\"config\":{\"field\":\"event_name\"}}"

# ---- 1. dedupe parity: output and state --------------------------------
spec "$WORK/dedupe-b.json" "$K_B" '{"type":"builtin","operator":"std.dedupe@1.0.0"}'
spec "$WORK/dedupe-w.json" "$K_W" "{\"type\":\"wasm\",\"module\":\"$DEDUPE_WASM\",\"config\":{}}"
run_spec "$WORK/dedupe-b.json" "$WORK/dd-b" "$WORK/dedupe-b.out" || { cat "$WORK/dedupe-b.out.err"; fail "1: builtin dedupe run failed"; }
run_spec "$WORK/dedupe-w.json" "$WORK/dd-w" "$WORK/dedupe-w.out" || { cat "$WORK/dedupe-w.out.err"; fail "1: wasm dedupe run failed"; }
[ "$(wc -l < "$WORK/dedupe-b.out" | tr -d ' ')" = "3" ] || fail "1: dedupe should pass 3 first-per-key records"
diff -u "$WORK/dedupe-w.out" "$WORK/dedupe-b.out" || fail "1: builtin dedupe output differs from wasm"
state_of "$WORK/dd-b" > "$WORK/dedupe-b.state"
state_of "$WORK/dd-w" > "$WORK/dedupe-w.state"
diff -u "$WORK/dedupe-w.state" "$WORK/dedupe-b.state" || fail "1: builtin dedupe state differs from wasm"
grep -q "alpha" "$WORK/dedupe-b.state" && grep -q "beta" "$WORK/dedupe-b.state" && grep -q "gamma" "$WORK/dedupe-b.state" \
  || { cat "$WORK/dedupe-b.state"; fail "1: dedupe state lacks the three fixture keys"; }
pass "1. builtin and wasm dedupe produce identical output and identical state-topic records"

# ---- 2. counter parity + anchored values --------------------------------
printf '1\n1\n2\n1\n2\n' > "$WORK/counter.expected"
spec "$WORK/counter-b.json" "$K_B" '{"type":"builtin","operator":"std.counter@1.0.0"}'
spec "$WORK/counter-w.json" "$K_W" "{\"type\":\"wasm\",\"module\":\"$COUNTER_WASM\",\"config\":{}}"
run_spec "$WORK/counter-b.json" "$WORK/dc-b" "$WORK/counter-b.out" || { cat "$WORK/counter-b.out.err"; fail "2: builtin counter run failed"; }
run_spec "$WORK/counter-w.json" "$WORK/dc-w" "$WORK/counter-w.out" || { cat "$WORK/counter-w.out.err"; fail "2: wasm counter run failed"; }
diff -u "$WORK/counter.expected" "$WORK/counter-b.out" || fail "2: builtin counter values are not the running totals"
diff -u "$WORK/counter-w.out" "$WORK/counter-b.out" || fail "2: builtin counter output differs from wasm"
state_of "$WORK/dc-b" > "$WORK/counter-b.state"
state_of "$WORK/dc-w" > "$WORK/counter-w.state"
diff -u "$WORK/counter-w.state" "$WORK/counter-b.state" || fail "2: builtin counter state differs from wasm"
pass "2. builtin and wasm counter produce identical output/state and the anchored running totals"

# ---- 3. parity survives call-sized pieces -------------------------------
# The host splits a pull into calls when the wasm budget demands it; the
# native path uses the same splitter, so both must still agree exactly.
spec "$WORK/split-b.json" "$K_B" '{"type":"builtin","operator":"std.counter@1.0.0"}'
spec "$WORK/split-w.json" "$K_W" "{\"type\":\"wasm\",\"module\":\"$COUNTER_WASM\",\"config\":{}}"
MOONFLUX_OP_BATCH_RECORDS=2 run_spec "$WORK/split-b.json" "$WORK/ds-b" "$WORK/split-b.out" \
  || { cat "$WORK/split-b.out.err"; fail "3: builtin split counter failed"; }
MOONFLUX_OP_BATCH_RECORDS=2 run_spec "$WORK/split-w.json" "$WORK/ds-w" "$WORK/split-w.out" \
  || { cat "$WORK/split-w.out.err"; fail "3: wasm split counter failed"; }
diff -u "$WORK/split-w.out" "$WORK/split-b.out" || fail "3: split counter output differs"
state_of "$WORK/ds-b" > "$WORK/split-b.state"
state_of "$WORK/ds-w" > "$WORK/split-w.state"
diff -u "$WORK/split-w.state" "$WORK/split-b.state" || fail "3: split counter state differs"
pass "3. builtin/wasm parity holds under MOONFLUX_OP_BATCH_RECORDS=2 call splitting"

# ---- 4. state is interchangeable across runtimes ------------------------
# X: builtin then wasm.  Y: wasm then wasm.  Both runs must agree and the
# final state topics must be identical: native state is wasm state.
run_spec "$WORK/counter-b.json" "$WORK/mix" "$WORK/mix1.builtin" || { cat "$WORK/mix1.builtin.err"; fail "4: builtin first run failed"; }
run_spec "$WORK/counter-w.json" "$WORK/mix" "$WORK/mix2.after-builtin" || { cat "$WORK/mix2.after-builtin.err"; fail "4: wasm run after builtin failed"; }
run_spec "$WORK/counter-w.json" "$WORK/ww" "$WORK/ww1" || { cat "$WORK/ww1.err"; fail "4: wasm first run failed"; }
run_spec "$WORK/counter-w.json" "$WORK/ww" "$WORK/ww2" || { cat "$WORK/ww2.err"; fail "4: second wasm run failed"; }
diff -u "$WORK/ww1" "$WORK/mix1.builtin" || fail "4: first run differs"
diff -u "$WORK/ww2" "$WORK/mix2.after-builtin" || fail "4: a wasm run continuing from native state differs from one continuing from wasm state"
state_of "$WORK/mix" > "$WORK/mix.state"
state_of "$WORK/ww" > "$WORK/ww.state"
diff -u "$WORK/ww.state" "$WORK/mix.state" || fail "4: final state differs between mixed and wasm-only runs"
pass "4. a wasm counter continues from native state exactly as it does from wasm state"

# ---- 5. stateful builtin needs a state topic ----------------------------
grep -v '"state"' "$WORK/counter-b.json" > "$WORK/no-state.json"
set +e
"$EXE" pipeline run --spec "$WORK/no-state.json" --data-dir "$WORK/d-nostate" > "$WORK/nostate.out" 2>&1
rc=$?
set -e
[ "$rc" -ne 0 ] || fail "5: a stateful builtin without a state topic ran"
grep -q "stateful builtin operator needs a state topic" "$WORK/nostate.out" \
  || { cat "$WORK/nostate.out"; fail "5: refusal does not name the missing state topic"; }
pass "5. a stateful builtin without a state topic is refused by name"

# ---- 6. stateful builtin refuses config keys ---------------------------
spec "$WORK/dedupe-bad.json" "$K_B" '{"type":"builtin","operator":"std.dedupe@1.0.0","config":{"x":1}}'
set +e
"$EXE" pipeline run --spec "$WORK/dedupe-bad.json" --data-dir "$WORK/d-badcfg" > "$WORK/badcfg.out" 2>&1
rc=$?
set -e
[ "$rc" -ne 0 ] || fail "6: dedupe accepted a config key"
grep -q "takes no config keys" "$WORK/badcfg.out" \
  || { cat "$WORK/badcfg.out"; fail "6: refusal does not name the rejected config"; }
pass "6. a stateful builtin refuses config keys it does not implement"

# ---- 7. stateful builtin needs neither operators dir nor wasmtime -------
mkdir -p "$WORK/empty-ops" "$WORK/clean"
(
  cd "$WORK/clean" &&
    env -u MOONFLUX_OPERATORS_DIR \
      MOONFLUX_OPERATORS_DIR="$WORK/empty-ops" \
      MOONFLUX_WASMTIME_LIB="$WORK/no-such-libwasmtime.dylib" \
      "$EXE" pipeline run --spec "$WORK/counter-b.json" --data-dir "$WORK/d-clean" \
      > "$WORK/clean.out" 2> "$WORK/clean.err"
) || { cat "$WORK/clean.err"; fail "7: builtin stateful run needed wasm or wasmtime"; }
diff -u "$WORK/counter.expected" "$WORK/clean.out" \
  || fail "7: clean-cwd builtin counter output is not the anchored totals"
pass "7. builtin stateful pipeline runs from a clean cwd with no wasm artifacts and no libwasmtime"

# ---- 8. threshold-run parity (the FlowSpec consecutive operator) --------
# The stateful alert engine is now native too: the same COD fixture the
# FlowSpec gate uses must give byte-identical alerts AND state records.
TH_WASM="$(op_wasm operator-threshold-run)"
TH_CFG='{"value_field":"cod","time_field":"ts","time_format":"iso8601","op":"gt","threshold":300,"bucket_ms":3600000,"consecutive":8,"late":"reject","event_firing":"COD_CONSECUTIVE_EXCEED","event_resolved":"COD_RECOVERED","firing_status":"FIRING","resolved_status":"RESOLVED","quality_field":"quality","good_quality":["good"]}'
TH_SRC="$ROOT/examples/flows/cod-alert/samples.jsonl"
cat > "$WORK/th-b.json" <<SPEC
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "threshold-parity" },
  "spec": {
    "source": { "type": "file", "path": "$TH_SRC" },
    "transforms": [
      { "type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field":"point"} },
      { "type": "builtin", "operator": "std.threshold-run@1.0.0", "config": $TH_CFG }
    ],
    "topic": { "name": "native-threshold-in" },
    "state": { "topic": "st" },
    "sink": { "type": "stdout" }
  }
}
SPEC
cat > "$WORK/th-w.json" <<SPEC
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "threshold-parity" },
  "spec": {
    "source": { "type": "file", "path": "$TH_SRC" },
    "transforms": [
      { "type": "wasm", "module": "$KEY_WASM", "config": {"field":"point"} },
      { "type": "wasm", "module": "$TH_WASM", "config": $TH_CFG }
    ],
    "topic": { "name": "native-threshold-in" },
    "state": { "topic": "st" },
    "sink": { "type": "stdout" }
  }
}
SPEC
run_spec "$WORK/th-b.json" "$WORK/dth-b" "$WORK/th-b.out" \
  || { cat "$WORK/th-b.out.err"; fail "8: builtin threshold-run run failed"; }
run_spec "$WORK/th-w.json" "$WORK/dth-w" "$WORK/th-w.out" \
  || { cat "$WORK/th-w.out.err"; fail "8: wasm threshold-run run failed"; }
[ "$(wc -l < "$WORK/th-b.out" | tr -d ' ')" = "2" ] || fail "8: threshold-run should emit FIRING + RESOLVED"
grep -q "COD_CONSECUTIVE_EXCEED" "$WORK/th-b.out" || fail "8: FIRING alert missing"
grep -q "COD_RECOVERED" "$WORK/th-b.out" || fail "8: RESOLVED alert missing"
diff -u "$WORK/th-w.out" "$WORK/th-b.out" || fail "8: builtin threshold-run output differs from wasm"
state_of "$WORK/dth-b" > "$WORK/th-b.state"
state_of "$WORK/dth-w" > "$WORK/th-w.state"
diff -u "$WORK/th-w.state" "$WORK/th-b.state" || fail "8: builtin threshold-run state differs from wasm"
pass "8. builtin and wasm threshold-run emit identical FIRING/RESOLVED alerts and state"

# ---- 9. aggregate parity (tumbling windows, extended functions) ---------
AGG_WASM="$(op_wasm operator-aggregate)"
AGG_VEC="$ROOT/scripts/testdata/native-aggregate-vectors.jsonl"
AGG_CFG='{"time_field":"ts","time_format":"epoch_ms","window_ms":5000,"late":"reject","aggregates":[{"op":"count","as":"count"},{"op":"avg","field":"temperature","as":"avg_temp"},{"op":"max","field":"humidity","as":"max_hum"},{"op":"var","field":"temperature","as":"var_temp"},{"op":"percentile","field":"temperature","p":95,"as":"p95"}]}'
# aggregate_spec <out> <source> <runtime builtin|wasm> <watermark-json-or-empty>
aggregate_spec() {
  local out="$1" src="$2" runtime="$3" wm="$4"
  local kf agg wm_part=""
  if [ "$runtime" = "builtin" ]; then
    kf='{"type":"builtin","operator":"std.keyfield@1.0.0","config":{"field":"point"}}'
    agg="{ \"type\": \"builtin\", \"operator\": \"std.aggregate@1.0.0\", \"config\": $AGG_CFG }"
  else
    kf="{ \"type\": \"wasm\", \"module\": \"$KEY_WASM\", \"config\": {\"field\":\"point\"} }"
    agg="{ \"type\": \"wasm\", \"module\": \"$AGG_WASM\", \"config\": $AGG_CFG }"
  fi
  if [ -n "$wm" ]; then wm_part=", \"watermark\": $wm"; fi
  cat > "$out" <<SPEC
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "aggregate-parity" },
  "spec": {
    "source": { "type": "file", "path": "$src" },
    "transforms": [ $kf, $agg ],
    "topic": { "name": "native-aggregate-in" },
    "state": { "topic": "st" },
    "sink": { "type": "stdout" }$wm_part
  }
}
SPEC
}
aggregate_spec "$WORK/agg-b.json" "$AGG_VEC" builtin ""
aggregate_spec "$WORK/agg-w.json" "$AGG_VEC" wasm ""
run_spec "$WORK/agg-b.json" "$WORK/dag-b" "$WORK/agg-b.out" || { cat "$WORK/agg-b.out.err"; fail "9: builtin aggregate failed"; }
run_spec "$WORK/agg-w.json" "$WORK/dag-w" "$WORK/agg-w.out" || { cat "$WORK/agg-w.out.err"; fail "9: wasm aggregate failed"; }
[ "$(wc -l < "$WORK/agg-b.out" | tr -d ' ')" = "2" ] || fail "9: aggregate should emit two closed windows"
diff -u "$WORK/agg-w.out" "$WORK/agg-b.out" || fail "9: builtin aggregate output differs from wasm"
state_of "$WORK/dag-b" > "$WORK/agg-b.state"
state_of "$WORK/dag-w" > "$WORK/agg-w.state"
diff -u "$WORK/agg-w.state" "$WORK/agg-b.state" || fail "9: builtin aggregate state differs from wasm"
pass "9. builtin and wasm aggregate emit identical windows and state (count/avg/max/var/percentile)"

# ---- 10. native aggregate closes on the host watermark/EOF -----------------
aggregate_spec "$WORK/agg-b-eof.json" "$AGG_VEC" builtin '{"eof_flush":true}'
aggregate_spec "$WORK/agg-w-eof.json" "$AGG_VEC" wasm '{"eof_flush":true}'
run_spec "$WORK/agg-b-eof.json" "$WORK/dag-b-eof" "$WORK/agg-b-eof.out" \
  || { cat "$WORK/agg-b-eof.out.err"; fail "10: builtin aggregate EOF failed"; }
run_spec "$WORK/agg-w-eof.json" "$WORK/dag-w-eof" "$WORK/agg-w-eof.out" \
  || { cat "$WORK/agg-w-eof.out.err"; fail "10: wasm aggregate EOF failed"; }
[ "$(wc -l < "$WORK/agg-b-eof.out" | tr -d ' ')" = "3" ] || fail "10: eof_flush should close the trailing window and emit three"
diff -u "$WORK/agg-w-eof.out" "$WORK/agg-b-eof.out" || fail "10: builtin aggregate EOF output differs from wasm"
state_of "$WORK/dag-b-eof" > "$WORK/agg-b-eof.state"
state_of "$WORK/dag-w-eof" > "$WORK/agg-w-eof.state"
diff -u "$WORK/agg-w-eof.state" "$WORK/agg-b-eof.state" || fail "10: builtin aggregate EOF state differs from wasm"
pass "10. native aggregate receives the host watermark/EOF control record and closes the trailing window like wasm"

echo "E2E-P179-NATIVE-STATEFUL-OPERATORS: $PASS passed"
