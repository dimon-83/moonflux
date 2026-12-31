#!/bin/bash
# E2E-P71-TOPIC-JOIN: topic primary source + topic extra source join, plus
# durable join state and the extra topic's saved cursor across runs.
#
# Run 1 (--resume): left topic p71-in has a@1000, right topic p71-right has
# a@1500 -> inner join emits {l:1000,r:1500}; join state + right cursor +
# progress are committed to p71-state.
# Run 2 (--resume): new left a@3000 and new right a@3200. The main topic source
# resumes from the saved progress, the extra topic source from its saved cursor,
# and the restored join state participates; {l:3000,r:3200} must be emitted.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p71.XXXXXX)"
PASS=0
PID=""

fail() { echo "E2E-P71-TOPIC-JOIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P71-TOPIC-JOIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { [ -n "$PID" ] && kill "$PID" 2>/dev/null || true; rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
D="$WORK/d"
printf '{"id":"a","ts":1000}\n' > "$WORK/left1.jsonl"
printf '{"id":"a","ts":1500}\n' > "$WORK/right1.jsonl"
"$EXE" produce --topic p71-in --file "$WORK/left1.jsonl" --data-dir "$D" > /dev/null 2>&1 ||
  fail "produce left1 failed"
"$EXE" produce --topic p71-right --file "$WORK/right1.jsonl" --data-dir "$D" > /dev/null 2>&1 ||
  fail "produce right1 failed"

cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p71"},
  "spec": {
    "source": {"type": "topic", "name": "p71-in", "from": 0},
    "sources": {"rights": {"type": "topic", "name": "p71-right", "from": 0}},
    "topic": {"name": "p71-in"},
    "state": {"topic": "p71-state"},
    "transforms": [
      {"type": "join", "right": "rights", "how": "inner",
       "on": "left.payload.id == right.payload.id", "window_ms": 1000,
       "left_key": "payload.id", "right_key": "payload.id",
       "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
      {"type": "mbel-record", "project": {"l": "payload.left.ts", "r": "payload.right.ts"}}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON

wait_for_line() { # $1 = output file, $2 = pattern
  local i=0
  while [ "$i" -lt 60 ]; do
    if [ -f "$1" ] && grep -q "$2" "$1"; then
      return 0
    fi
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

# ---- run 1 ----
"$EXE" pipeline run --data-dir "$D" --spec "$WORK/spec.json" --resume > "$WORK/out1.txt" 2> "$WORK/err1.txt" &
PID=$!
wait_for_line "$WORK/out1.txt" '{"l":1000,"r":1500}' ||
  { tail -10 "$WORK/err1.txt" >&2; kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; PID=""; fail "run 1 did not emit the topic-topic join match"; }
sleep 0.4
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
pass "run 1 matched topic a@1000 with topic right a@1500"

# state topic must hold the join buffer/watermark and the extra topic cursor
"$EXE" consume --topic p71-state --data-dir "$D" --from 0 > "$WORK/state.out" 2> "$WORK/state.err" ||
  { tail -5 "$WORK/state.err" >&2; fail "could not read p71-state"; }
grep -q "__moonflux_host__/join/p71/0/wm" "$WORK/state.out" || fail "join watermark absent from state topic"
grep -q "__moonflux_host__/join/p71/0/buf/" "$WORK/state.out" || fail "join bucket absent from state topic"
grep -q "__moonflux_host__/source/p71/rights" "$WORK/state.out" || fail "extra topic cursor absent from state topic"
pass "state topic holds join watermark, join bucket, and the extra topic cursor"

# ---- run 2: both sides advance; resume progress + cursor + restored join state ----
printf '{"id":"a","ts":3000}\n' > "$WORK/left2.jsonl"
printf '{"id":"a","ts":3200}\n' > "$WORK/right2.jsonl"
"$EXE" produce --topic p71-in --file "$WORK/left2.jsonl" --data-dir "$D" > /dev/null 2>&1 ||
  fail "produce left2 failed"
"$EXE" produce --topic p71-right --file "$WORK/right2.jsonl" --data-dir "$D" > /dev/null 2>&1 ||
  fail "produce right2 failed"
"$EXE" pipeline run --data-dir "$D" --spec "$WORK/spec.json" --resume > "$WORK/out2.txt" 2> "$WORK/err2.txt" &
PID=$!
wait_for_line "$WORK/out2.txt" '{"l":3000,"r":3200}' ||
  { tail -10 "$WORK/err2.txt" >&2; kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; PID=""; fail "run 2 did not resume extra topic cursor/state"; }
sleep 0.3
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
python3 - "$WORK/out2.txt" <<'PY' || fail "run 2 replayed an old right row or missed the new match"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"l": 3000, "r": 3200}], rows
PY
pass "run 2 resumed both cursors and restored join state: exactly {l:3000,r:3200}"

echo "E2E-P71-TOPIC-JOIN: $PASS passed"
