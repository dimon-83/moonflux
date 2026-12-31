#!/bin/bash
# E2E-P78-INDUSTRIAL: realistic industrial scenarios over existing capabilities.
#
# Four frozen, byte-exact cases under examples/industrial/ — each one is a
# documented application (see its README for the business rule, the data and
# the boundary), run the way the README says:
#
#   1  wastewater COD alert   keyfield -> threshold-run: 5-minute event-time
#                             buckets, 3 consecutive > 300 -> FIRING; same-bucket
#                             duplicate ignored; bad-quality sample closes alert
#   2  pump complex rules     keyfield -> analytic(lag) -> mbel-record: compound
#                             boolean + fast temperature rise + maintenance/stopped
#                             suppression + ternary severity
#   3  telemetry enrichment   join(left, device master) -> mbel-record: fill
#                             missing temp/unit from master; unknown device gets
#                             explicit defaults labelled completion=defaults
#   4  line load aggregate    keyfield -> aggregate(tumbling 10m, count/avg/max/min)
#                             -> mbel-record HAVING + severity; trailing window not
#                             emitted; late row refused by name (nonzero exit)
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
EXAMPLES="$ROOT/examples/industrial"
WORK="$(mktemp -d /tmp/moonflux-p78.XXXXXX)"
PASS=0

fail() { echo "E2E-P78-INDUSTRIAL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P78-INDUSTRIAL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

check() { # $1 = label, $2 = actual, $3 = expected
  if ! diff -u "$3" "$2" > "$WORK/diff.txt" 2>&1; then
    echo "--- expected vs actual ($1) ---" >&2
    cat "$WORK/diff.txt" >&2
    fail "$1: output does not match $3"
  fi
}

run_case() { # $1 = dir name, $2 = label
  local case_dir="$EXAMPLES/$1"
  local data="$WORK/data-$1"
  "$EXE" pipeline run --data-dir "$data" --spec "$case_dir/spec.json" \
    > "$WORK/$1.out" 2> "$WORK/$1.err" ||
    { tail -10 "$WORK/$1.err" >&2; fail "$2: pipeline run failed"; }
  [ -s "$case_dir/expected.txt" ] || fail "$2: missing expected.txt"
  check "$2" "$WORK/$1.out" "$case_dir/expected.txt"
}

# 1. monitoring alert: consecutive exceedance, duplicate ignored, quality break
run_case "01-wastewater-cod-alert" "1 wastewater COD alert"
pass "1. monitoring alert: 5-min buckets, 3 consecutive >300 fires once; duplicate ignored; bad quality closes (4 events)"

# 2. complex rule: compound boolean + lag trend + suppression + severity
run_case "02-pump-complex-rules" "2 pump complex rules"
pass "2. complex rule: compound condition + fast temperature rise + maintenance/stopped suppression (4 events)"

# 3. pipeline + completion: join device master, fill missing fields, explicit defaults
run_case "03-telemetry-enrichment" "3 telemetry enrichment"
pass "3. data completion: master join fills temp/unit; unknown device marked defaults (4 records)"

# 4. aggregation: tumbling windows, HAVING, severity, unclosed tail absent
run_case "04-line-load-aggregate" "4 line load aggregate"
pass "4. aggregation: 10-min tumbling count/avg/max/min + HAVING + severity; unclosed tail absent (4 windows)"

# 5. the same aggregate over late data refuses by name, with no partial output
"$EXE" pipeline run --data-dir "$WORK/data-late" \
  --spec "$EXAMPLES/04-line-load-aggregate/spec-late.json" \
  > "$WORK/late.out" 2> "$WORK/late.err"
rc=$?
[ "$rc" -ne 0 ] || fail "5: late record was accepted"
[ ! -s "$WORK/late.out" ] || fail "5: late run wrote output despite refusal"
grep -q "late record for L1" "$WORK/late.err" ||
  { tail -5 "$WORK/late.err" >&2; fail "5: refusal does not name the late record"; }
grep -q "late=reject" "$WORK/late.err" ||
  { tail -5 "$WORK/late.err" >&2; fail "5: refusal does not mention late=reject"; }
pass "5. late row refused by name (late record for L1 ... late=reject), nonzero exit and empty stdout"

echo "E2E-P78-INDUSTRIAL done: $PASS/5"
