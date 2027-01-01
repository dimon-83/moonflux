#!/bin/bash
# E2E-P194-DEDUPE-TTL: std.dedupe event-time key TTL (builtin), driven by the
# host idle watermark on a live topic source.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p194.XXXXXX)"
PASS=0
RUN_PID=""
fail() { echo "E2E-P194-DEDUPE-TTL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P194-DEDUPE-TTL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in1.jsonl" <<'JSON'
{"ts":1000,"v":"v1"}
{"ts":1000,"v":"v2"}
JSON
cat > "$WORK/in2.jsonl" <<'JSON'
{"ts":3000,"v":"v3"}
JSON

# Key a gets v1 (first seen), key b gets v2. Both are then idle and must be
# expired by the host idle watermark; a new key-a record is emitted again.
"$EXE" produce --topic p194-in --key a --file "$WORK/in1.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "could not seed p194-in (a)"
"$EXE" produce --topic p194-in --key b --file "$WORK/in1.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "could not seed p194-in (b)"

cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p194"},
  "spec": {
    "source": {"type": "topic", "name": "p194-in", "from": "beginning"},
    "topic": {"name": "p194-in"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "v"}},
      {"type": "builtin", "operator": "std.dedupe@1.0.0", "config": {"time_field": "ts", "key_ttl_ms": 1000, "late": "drop"}}
    ],
    "state": {"topic": "p194-state"},
    "watermark": {"idle_ms": 200},
    "sink": {"type": "stdout"}
  }
}
JSON

"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out.txt" 2> "$WORK/err.txt" &
RUN_PID=$!

# Wait for both first-seen records to be emitted.
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "2" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "2" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "1: first-seen records were not emitted"; }
pass "1. first-seen key a and key b were emitted (v1, v2)"

# The idle watermark expires both groups. Look for at least one tombstone
# (empty value) in the state topic.
FOUND=no
for _ in $(seq 1 150); do
  "$EXE" consume --topic p194-state --from 0 --data-dir "$WORK/d" 2>/dev/null > "$WORK/state.txt" || true
  if python3 - "$WORK/state.txt" <<'PY'
import sys
for line in open(sys.argv[1]):
    if not line.strip():
        continue
    p = line.rstrip("\n").split("\t")
    if len(p) >= 4 and p[3] == "" and "__moonflux_op__/p194/1/" in p[2]:
        raise SystemExit(0)
raise SystemExit(1)
PY
  then
    FOUND=yes
    break
  fi
  sleep 0.1
done
[ "$FOUND" = "yes" ] || { cat "$WORK/state.txt" >&2; fail "2: idle watermark did not tombstone dedupe state"; }
pass "2. the idle watermark wrote tombstones for the expired keys"

# A new record for key a must now be treated as first-seen again.
"$EXE" produce --topic p194-in --key a --file "$WORK/in2.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "3: could not append the post-expiry record"
for _ in $(seq 1 150); do
  [ "$(wc -l < "$WORK/out.txt" 2>/dev/null | tr -d ' ')" = "3" ] && break
  sleep 0.1
done
[ "$(wc -l < "$WORK/out.txt" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/out.txt" >&2; tail -8 "$WORK/err.txt" >&2; fail "3: post-expiry record was not emitted"; }
grep -q '"v":"v3"' "$WORK/out.txt" || { cat "$WORK/out.txt" >&2; fail "3: post-expiry value v3 missing"; }
pass "3. after TTL expiry the same key a is seen as new and v3 is emitted"

echo "E2E-P194-DEDUPE-TTL: $PASS/3 passed"
