#!/bin/bash
# E2E-P195-COUNTER-TTL: std.counter event-time key TTL (builtin), driven by
# the host idle watermark on a live topic source.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p195.XXXXXX)"
PASS=0
RUN_PID=""
fail() { echo "E2E-P195-COUNTER-TTL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P195-COUNTER-TTL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in1.jsonl" <<'JSON'
{"ts":1000,"v":"a"}
{"ts":1500,"v":"a"}
{"ts":1000,"v":"b"}
JSON
cat > "$WORK/in2.jsonl" <<'JSON'
{"ts":3000,"v":"a"}
JSON

"$EXE" produce --topic p195-in --file "$WORK/in1.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "could not seed p195-in"

cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p195"},
  "spec": {
    "source": {"type": "topic", "name": "p195-in", "from": "beginning"},
    "topic": {"name": "p195-in"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "v"}},
      {"type": "builtin", "operator": "std.counter@1.0.0", "config": {"time_field": "ts", "key_ttl_ms": 1000, "late": "drop"}}
    ],
    "state": {"topic": "p195-state"},
    "watermark": {"idle_ms": 200},
    "sink": {"type": "stdout"}
  }
}
JSON

"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out.txt" 2> "$WORK/err.txt" &
RUN_PID=$!
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "3" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "1: initial counts were not emitted"; }
[ "$(cat "$WORK/out.txt" | tr '\n' ',')" = "1,2,1," ] ||
  { cat "$WORK/out.txt" >&2; fail "1: initial counts are not 1,2,1"; }
pass "1. counts a=1, a=2, b=1 were emitted"

FOUND=no
for _ in $(seq 1 150); do
  "$EXE" consume --topic p195-state --from 0 --data-dir "$WORK/d" 2>/dev/null > "$WORK/state.txt" || true
  if python3 - "$WORK/state.txt" <<'PY'
import sys
for line in open(sys.argv[1]):
    if not line.strip():
        continue
    p = line.rstrip("\n").split("\t")
    if len(p) >= 4 and p[3] == "" and "__moonflux_op__/p195/1/" in p[2]:
        raise SystemExit(0)
raise SystemExit(1)
PY
  then
    FOUND=yes
    break
  fi
  sleep 0.1
done
[ "$FOUND" = "yes" ] || { cat "$WORK/state.txt" >&2; fail "2: idle watermark did not tombstone counter state"; }
pass "2. the idle watermark wrote tombstones for the expired keys"

"$EXE" produce --topic p195-in --file "$WORK/in2.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "3: could not append the post-expiry record"
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "4" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "4" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "3: post-expiry record was not emitted"; }
[ "$(tail -1 "$WORK/out.txt")" = "1" ] ||
  { cat "$WORK/out.txt" >&2; fail "3: expired key a did not restart at 1"; }
pass "3. after TTL expiry key a restarts at 1"

echo "E2E-P195-COUNTER-TTL: $PASS/3 passed"
