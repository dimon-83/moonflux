#!/bin/bash
# E2E-P201-SEQUENCE-PATTERNS: std.sequence multi-pattern (OR) config through
# the wasm catalog operator.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p201.XXXXXX)"
PASS=0
fail() { echo "E2E-P201-SEQUENCE-PATTERNS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P201-SEQUENCE-PATTERNS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/ops.log" 2>&1 ||
  { tail -20 "$WORK/ops.log" >&2; fail "could not build operator modules"; }
KEY="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
SEQ="$ROOT/_build/wasm/debug/build/apps/operator-sequence/operator-sequence.wasm"
[ -f "$KEY" ] && [ -f "$SEQ" ] || fail "missing wasm operators"

cat > "$WORK/in.jsonl" <<'JSON'
{"g":"g1","ts":1000,"event":"A"}
{"g":"g1","ts":1100,"event":"B"}
{"g":"g1","ts":2000,"event":"C"}
JSON
cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p201"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p201-in"},
    "state": {"topic": "p201-state"},
    "transforms": [
      {"type": "wasm", "module": "$KEY", "config": {"field": "g"}},
      {"type": "wasm", "module": "$SEQ", "config": {
        "time_field": "ts", "time_format": "epoch_ms", "within_ms": 5000,
        "patterns": [
          {"steps": [
            {"where": [{"field": "event", "op": "eq", "value": "A"}]},
            {"where": [{"field": "event", "op": "eq", "value": "B"}]}
          ]},
          {"steps": [{"where": [{"field": "event", "op": "eq", "value": "C"}]}]}
        ]
      }}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out.txt" 2> "$WORK/err.txt" ||
  { tail -20 "$WORK/err.txt" >&2; fail "pipeline run failed"; }
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "2" ] ||
  { cat "$WORK/out.txt" >&2; fail "expected 2 matches (one per pattern)"; }
grep -q '"pattern":0' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "pattern 0 missing"; }
grep -q '"pattern":1' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "pattern 1 missing"; }
grep -q '"seq":1' "$WORK/out.txt" && grep -q '"seq":2' "$WORK/out.txt" ||
  { cat "$WORK/out.txt" >&2; fail "group seq counter is not shared across patterns"; }
pass "1. two ordered patterns ORed in one operator; matches carry pattern id and shared seq"

# Reject steps+patterns together at init (run must fail before output).
cat > "$WORK/bad.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p201-bad"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p201-bad-in"},
    "state": {"topic": "p201-bad-state"},
    "transforms": [
      {"type": "wasm", "module": "$KEY", "config": {"field": "g"}},
      {"type": "wasm", "module": "$SEQ", "config": {
        "time_field": "ts", "time_format": "epoch_ms", "within_ms": 5000,
        "steps": [{"where": [{"op": "any"}]}],
        "patterns": [{"steps": [{"where": [{"op": "any"}]}]}]
      }}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON
if "$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/bad.json" > "$WORK/bad.out" 2>&1; then
  fail "2: steps+patterns together was accepted"
fi
grep -q "operator rejected its config" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "2: refusal does not name the rejected config"; }
pass "2. steps and patterns together is refused at init"

echo "E2E-P201-SEQUENCE-PATTERNS: $PASS/2 passed"
