#!/bin/bash
# E2E-P87-FANOUT-RETRY: two sinks, the first succeeds and the second fails its
# first HTTP request. The batch retry must call ONLY the failed HTTP sink:
# the already-successful topic sink must not receive a second copy.
#
#   1. sink A (topic p87.a) flushed once; sink B (http) returns 500 then 200
#   2. consume p87.a has exactly one record
#   3. the HTTP fixture saw two POST attempts, one successful body (1 record)
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p87.XXXXXX)"
PORT="${MOONFLUX_P87_PORT:-20884}"
PASS=0
SERVER_PID=""

fail() { echo "E2E-P87-FANOUT-RETRY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P87-FANOUT-RETRY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
printf '{"ok":true}\n' > "$WORK/body.json"
: > "$WORK/http.log"
: > "$WORK/http-posts.txt"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$PORT" \
  --body "$WORK/body.json" --log "$WORK/http.log" \
  --post-log "$WORK/http-posts.txt" --fail-first 1 > "$WORK/server.log" 2>&1 &
SERVER_PID=$!
for i in $(seq 1 80); do
  grep -q "fixture server on" "$WORK/server.log" 2>/dev/null && break
  sleep 0.1
done
grep -q "fixture server on" "$WORK/server.log" || { cat "$WORK/server.log" >&2; fail "fixture server did not start"; }

printf '{"id":"a","v":1}\n' > "$WORK/in.jsonl"
cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p87"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p87-in"},
    "transforms": [],
    "sinks": [
      {"type": "topic", "name": "p87.a"},
      {"type": "http", "url": "http://127.0.0.1:$PORT/hook"}
    ]
  }
}
JSON

"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/run.out" 2> "$WORK/run.err" ||
  { tail -10 "$WORK/run.err" >&2; fail "pipeline run failed"; }
"$EXE" consume --topic p87.a --data-dir "$WORK/d" --from 0 > "$WORK/a.out" 2> "$WORK/a.err" ||
  { tail -5 "$WORK/a.err" >&2; fail "consume p87.a failed"; }
COUNT="$(grep -c . "$WORK/a.out" || true)"
[ "$COUNT" = "1" ] || { cat "$WORK/a.out" >&2; fail "topic sink received $COUNT copies, expected exactly 1"; }
ATTEMPTS="$(grep -c 'POST' "$WORK/http.log" || true)"
[ "$ATTEMPTS" = "2" ] || { cat "$WORK/http.log" >&2; fail "HTTP sink saw $ATTEMPTS attempts, expected 2 (one 500 + one 200)"; }
BODIES="$(grep -c . "$WORK/http-posts.txt" || true)"
[ "$BODIES" = "1" ] || { cat "$WORK/http-posts.txt" >&2; fail "HTTP sink accepted $BODIES bodies, expected 1"; }
pass "fanout retried only the failed HTTP sink; the successful topic sink received exactly one record (HTTP attempts=2, bodies=1)"

echo "E2E-P87-FANOUT-RETRY: $PASS passed"
