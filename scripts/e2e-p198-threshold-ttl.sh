#!/bin/bash
# E2E-P198-THRESHOLD-TTL: std.threshold-run event-time key TTL (builtin),
# driven by the host idle watermark on a live topic source.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p198.XXXXXX)"
PASS=0
RUN_PID=""
fail() { echo "E2E-P198-THRESHOLD-TTL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P198-THRESHOLD-TTL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in1.jsonl" <<'JSON'
{"ts":1000,"dev":"p1","v":20}
{"ts":2000,"dev":"p1","v":20}
JSON
cat > "$WORK/in2.jsonl" <<'JSON'
{"ts":4000,"dev":"p1","v":20}
JSON

"$EXE" produce --topic p198-in --file "$WORK/in1.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "could not seed p198-in"

cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p198"},
  "spec": {
    "source": {"type": "topic", "name": "p198-in", "from": "beginning"},
    "topic": {"name": "p198-in"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "dev"}},
      {"type": "builtin", "operator": "std.threshold-run@1.0.0", "config": {
        "value_field": "v", "time_field": "ts", "time_format": "epoch_ms",
        "op": "gt", "threshold": 10, "bucket_ms": 1000, "consecutive": 2,
        "late": "reject", "event_firing": "F", "event_resolved": "R",
        "firing_status": "FIRING", "resolved_status": "RESOLVED", "key_ttl_ms": 1000
      }}
    ],
    "state": {"topic": "p198-state"},
    "watermark": {"idle_ms": 200},
    "sink": {"type": "stdout"}
  }
}
JSON

"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out.txt" 2> "$WORK/err.txt" &
RUN_PID=$!
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "1" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "1" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "1: FIRING alert was not emitted"; }
grep -q 'FIRING' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "1: alert is not FIRING"; }
pass "1. two consecutive hits emitted a FIRING alert"

FOUND=no
for _ in $(seq 1 150); do
  "$EXE" consume --topic p198-state --from 0 --data-dir "$WORK/d" 2>/dev/null > "$WORK/state.txt" || true
  if python3 - "$WORK/state.txt" <<'PY'
import sys
for line in open(sys.argv[1]):
    if not line.strip():
        continue
    p = line.rstrip("\n").split("\t")
    if len(p) >= 4 and p[3] == "" and "__moonflux_op__/p198/1/" in p[2]:
        raise SystemExit(0)
raise SystemExit(1)
PY
  then
    FOUND=yes
    break
  fi
  sleep 0.1
done
[ "$FOUND" = "yes" ] || { cat "$WORK/state.txt" >&2; fail "2: idle watermark did not tombstone threshold-run state"; }
pass "2. the idle watermark wrote tombstones for the expired keys"

"$EXE" produce --topic p198-in --file "$WORK/in2.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "3: could not append the post-expiry record"
# Give the pipeline time to consume and run; no new alert should appear.
sleep 1
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "1" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "3: expired run did not reset (a second alert appeared)"; }
pass "3. after TTL expiry a single hit does not re-fire (consecutive run reset)"

echo "E2E-P198-THRESHOLD-TTL: $PASS/3 passed"
