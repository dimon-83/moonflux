#!/bin/bash
# E2E-P202-ANALYTIC-TTL: std.analytic event-time key TTL (builtin), idle watermark.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p202.XXXXXX)"
PASS=0
RUN_PID=""
fail() { echo "E2E-P202-ANALYTIC-TTL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P202-ANALYTIC-TTL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in1.jsonl" <<'JSON'
{"ts":1000,"dev":"a","v":5}
{"ts":1500,"dev":"a","v":6}
JSON
cat > "$WORK/in2.jsonl" <<'JSON'
{"ts":3000,"dev":"a","v":7}
JSON
"$EXE" produce --topic p202-in --file "$WORK/in1.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "could not seed p202-in"
cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p202"},
  "spec": {
    "source": {"type": "topic", "name": "p202-in", "from": "beginning"},
    "topic": {"name": "p202-in"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "dev"}},
      {"type": "builtin", "operator": "std.analytic@1.0.0", "config": {"columns": [{"op": "acc_count", "field": "v", "as": "c"}], "key_ttl_ms": 1000, "time_field": "ts", "time_format": "epoch_ms"}}
    ],
    "state": {"topic": "p202-state"},
    "watermark": {"idle_ms": 200},
    "sink": {"type": "stdout"}
  }
}
JSON
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out.txt" 2> "$WORK/err.txt" &
RUN_PID=$!
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "2" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "2" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "1: analytic records were not emitted"; }
grep -q '"c":2' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "1: second record should count 2"; }
pass "1. analytic acc_count emitted c=1 then c=2"

FOUND=no
for _ in $(seq 1 150); do
  "$EXE" consume --topic p202-state --from 0 --data-dir "$WORK/d" 2>/dev/null > "$WORK/state.txt" || true
  if python3 - "$WORK/state.txt" <<'PY'
import sys
for line in open(sys.argv[1]):
    if not line.strip():
        continue
    p = line.rstrip("\n").split("\t")
    if len(p) >= 4 and p[3] == "" and "__moonflux_op__/p202/1/" in p[2]:
        raise SystemExit(0)
raise SystemExit(1)
PY
  then
    FOUND=yes
    break
  fi
  sleep 0.1
done
[ "$FOUND" = "yes" ] || { cat "$WORK/state.txt" >&2; fail "2: idle watermark did not tombstone analytic state"; }
pass "2. the idle watermark wrote a tombstone for the expired key"

"$EXE" produce --topic p202-in --file "$WORK/in2.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "3: could not append the post-expiry record"
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "3" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "3: post-expiry record was not emitted"; }
tail -1 "$WORK/out.txt" | grep -q '"c":1' ||
  { tail -1 "$WORK/out.txt" >&2; fail "3: expired key did not restart counting at 1"; }
pass "3. after TTL expiry the same key restarts the accumulator at c=1"

echo "E2E-P202-ANALYTIC-TTL: $PASS/3 passed"
