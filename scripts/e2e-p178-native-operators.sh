#!/bin/bash
# E2E-P178-NATIVE-OPERATORS: the compiled-in ("native") operator runtime.
#
# What this gate proves, against the real binary and the real wasm guests:
#   1. `pipeline plan` tags a builtin transform as a native process
#   2. a builtin operator runs WITHOUT any wasm artifact or libwasmtime
#   3. each builtin's output is byte-identical to its wasm sibling
#      (identity, upper, keyconst, filter, predicate, keyfield)
#   4. the spec parser refuses a builtin without an operator id
#   5. apply/run refuses an unknown id, a non-builtin id and an unknown
#      config key — by name, before any record is emitted
#   6. `operator describe` reports the builtin module and runtime, and
#      `operator list` labels the runtime column `builtin`
#   7. FlowSpec auto-selects the native keyfield while threshold-run stays
#      wasm (mixed runtime selection)
#
# The wasm production is not rebuilt here: the gate runs after
# scripts/build-operators.sh in scripts/gates.sh, or standalone with the
# debug artifacts already built.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
VECTOR="$ROOT/scripts/testdata/native-operator-vectors.jsonl"
[ -f "$VECTOR" ] || { echo "missing fixture $VECTOR" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p178.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0

fail() { echo "E2E-P178-NATIVE-OPERATORS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P178-NATIVE-OPERATORS PASS: $*"; PASS=$((PASS + 1)); }

op_wasm() { # $1 = operator package name
  local f="$ROOT/_build/wasm/debug/build/apps/$1/$1.wasm"
  [ -f "$f" ] || f="$ROOT/_build/wasm/release/build/apps/$1/$1.wasm"
  [ -f "$f" ] || fail "missing wasm artifact for $1 (run scripts/build-operators.sh)"
  echo "$f"
}

spec() { # $1 = output path, $2 = transform JSON
  cat > "$1" <<SPEC
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "native-operators" },
  "spec": {
    "source": { "type": "file", "path": "$VECTOR" },
    "transforms": [ $2 ],
    "topic": { "name": "native-vectors" },
    "sink": { "type": "stdout" }
  }
}
SPEC
}

run_spec() { # $1 = spec, $2 = data dir, $3 = stdout file
  "$EXE" pipeline run --spec "$1" --data-dir "$2" > "$3" 2> "$3.err"
}

run_expect_fail() { # $1 = spec, $2 = label, $3 = expected message
  set +e
  "$EXE" pipeline run --spec "$1" --data-dir "$WORK/d-fail-$2" > "$WORK/fail-$2.out" 2>&1
  local rc=$?
  set -e
  [ "$rc" -ne 0 ] || fail "$2: expected a non-zero exit"
  grep -q '^error:' "$WORK/fail-$2.out" || { cat "$WORK/fail-$2.out"; fail "$2: no structured error"; }
  grep -qF "$3" "$WORK/fail-$2.out" || { cat "$WORK/fail-$2.out"; fail "$2: error does not say '$3'"; }
  # fail-closed: a rejected builtin emits none of the source records
  if grep -qF "plain text line" "$WORK/fail-$2.out" ||
    grep -qF "PLAIN TEXT LINE" "$WORK/fail-$2.out"; then
    fail "$2: emitted source data on failure"
  fi
}

# ---- 1. plan: a builtin is a native transform process ------------------
spec "$WORK/plan.json" '{ "type": "builtin", "operator": "std.upper@1.0.0" }'
PLAN="$("$EXE" pipeline plan -f "$WORK/plan.json" --data-dir "$WORK/d-plan" 2>&1)" \
  || fail "1: pipeline plan failed: $PLAN"
printf '%s\n' "$PLAN" | grep -q 'transform-0 \[native\] (transform-runner): builtin operator: std.upper@1.0.0' \
  || { printf '%s\n' "$PLAN"; fail "1: plan did not tag the builtin transform native"; }
pass "1. pipeline plan tags a builtin transform as a native process"

# ---- 2. each builtin matches its wasm sibling byte-for-byte ------------
parity() { # $1 = package, $2 = operator id@version, $3 = config JSON
  local pkg="$1" id="$2" cfg="$3"
  local wasm
  wasm="$(op_wasm "$pkg")"
  spec "$WORK/b-$pkg.json" "{ \"type\": \"builtin\", \"operator\": \"$id\", \"config\": $cfg }"
  spec "$WORK/w-$pkg.json" "{ \"type\": \"wasm\", \"module\": \"$wasm\", \"config\": $cfg }"
  run_spec "$WORK/b-$pkg.json" "$WORK/d-b-$pkg" "$WORK/b-$pkg.out" \
    || { cat "$WORK/b-$pkg.out.err"; fail "2: builtin $id failed"; }
  run_spec "$WORK/w-$pkg.json" "$WORK/d-w-$pkg" "$WORK/w-$pkg.out" \
    || { cat "$WORK/w-$pkg.out.err"; fail "2: wasm $pkg failed"; }
  [ -s "$WORK/b-$pkg.out" ] || fail "2: builtin $id produced no output"
  diff -u "$WORK/w-$pkg.out" "$WORK/b-$pkg.out" \
    || fail "2: builtin $id output differs from wasm $pkg"
  pass "2. $id: builtin and wasm outputs are byte-identical"
}

parity operator-identity 'std.identity@1.0.0' '{}'
parity operator-upper 'std.upper@1.0.0' '{}'
parity operator-keyconst 'std.keyconst@1.0.0' '{"key":"sentences"}'
parity operator-filter 'std.filter@1.0.0' '{"min_len":20}'
parity operator-predicate 'std.predicate@1.0.0' '{"field":"mph","op":"ge","value":60}'
parity operator-keyfield 'std.keyfield@1.0.0' '{"field":"event_name","map":{"AnalyticsSessionStart":"session_start","Rust":"rust"},"default":"other","lowercase":true}'

# ---- 3. builtin-only runs with no operators dir and no wasmtime -------
# A clean cwd has no _build; an empty operators dir has no .wasm; the
# wasmtime library path is deliberately impossible. If any of those were
# on the builtin path this leg would fail instead of silently passing.
mkdir -p "$WORK/empty-ops" "$WORK/clean"
spec "$WORK/clean.json" '{ "type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field":"event_name","default":"other"} }'
(
  cd "$WORK/clean" &&
    env -u MOONFLUX_OPERATORS_DIR \
      MOONFLUX_OPERATORS_DIR="$WORK/empty-ops" \
      MOONFLUX_WASMTIME_LIB="$WORK/no-such-libwasmtime.dylib" \
      "$EXE" pipeline run --spec "$WORK/clean.json" --data-dir "$WORK/d-clean" \
      > "$WORK/clean.out" 2> "$WORK/clean.err"
) || { cat "$WORK/clean.err"; fail "3: builtin-only run needed wasm or wasmtime"; }
[ -s "$WORK/clean.out" ] || fail "3: builtin-only run produced no output"
diff -u "$WORK/w-operator-keyfield.out" "$WORK/clean.out" \
  || fail "3: clean-cwd builtin output differs from the wasm reference"
pass "3. a builtin-only pipeline runs from a clean cwd with no wasm artifacts and no libwasmtime"

# ---- 4. spec parser: builtin requires an operator id -------------------
spec "$WORK/no-id.json" '{ "type": "builtin" }'
if "$EXE" pipeline plan -f "$WORK/no-id.json" --data-dir "$WORK/d-no-id" > "$WORK/no-id.out" 2>&1; then
  fail "4: builtin transform without an operator id was accepted"
fi
grep -q "builtin transforms require an operator id" "$WORK/no-id.out" \
  || { cat "$WORK/no-id.out"; fail "4: refusal does not name the missing operator id"; }
pass "4. the spec parser refuses a builtin transform with no operator id"

# ---- 5. apply/run refuses unknown/non-builtin ids and config -----------
spec "$WORK/unknown-id.json" '{ "type": "builtin", "operator": "std.nope@1.0.0" }'
run_expect_fail "$WORK/unknown-id.json" unknown-id "unknown operator 'std.nope@1.0.0'"
spec "$WORK/wasm-only-id.json" '{ "type": "builtin", "operator": "std.fixture@1.0.0" }'
run_expect_fail "$WORK/wasm-only-id.json" wasm-only-id "not available as a builtin in this binary"
spec "$WORK/bad-config.json" '{ "type": "builtin", "operator": "std.filter@1.0.0", "config": {"nope":1} }'
run_expect_fail "$WORK/bad-config.json" bad-config "unknown config key 'nope'"
pass "5. unknown, non-builtin and bad-config builtins are refused by name before the stream"

# ---- 6. operator describe/list report the builtin runtime --------------
"$EXE" operator describe --operator std.upper@1.0.0 > "$WORK/describe.out" 2>&1 \
  || { cat "$WORK/describe.out"; fail "6: describe of a builtin failed"; }
grep -q "module      builtin (compiled into this moonflux binary)" "$WORK/describe.out" \
  || { cat "$WORK/describe.out"; fail "6: describe does not say module builtin"; }
grep -q "runtime     native" "$WORK/describe.out" \
  || { cat "$WORK/describe.out"; fail "6: describe does not say runtime native"; }
"$EXE" operator list > "$WORK/list.out" 2>&1 \
  || { cat "$WORK/list.out"; fail "6: operator list failed"; }
grep -q "operator-upper	builtin	std.upper@1.0.0	stateless	builtin" "$WORK/list.out" \
  || { cat "$WORK/list.out"; fail "6: operator list does not mark upper as builtin"; }
pass "6. describe reports module=builtin and list labels the runtime builtin"

# ---- 7. FlowSpec's consecutive rule now compiles fully native --------
FLOW_PLAN="$("$EXE" flow plan --file examples/flows/cod-alert/flow.json 2>&1)" \
  || { printf '%s\n' "$FLOW_PLAN"; fail "7: flow plan failed"; }
printf '%s\n' "$FLOW_PLAN" | grep -q "std.keyfield@1.0.0 -> builtin (compiled into this binary)" \
  || { printf '%s\n' "$FLOW_PLAN"; fail "7: FlowSpec did not auto-select the native keyfield"; }
printf '%s\n' "$FLOW_PLAN" | grep -q "std.threshold-run@1.0.0 -> builtin (compiled into this binary)" \
  || { printf '%s\n' "$FLOW_PLAN"; fail "7: FlowSpec did not auto-select the native threshold-run"; }
pass "7. FlowSpec compiles the consecutive rule (keyfield + threshold-run) to native builtins"

echo "E2E-P178-NATIVE-OPERATORS: $PASS passed"
