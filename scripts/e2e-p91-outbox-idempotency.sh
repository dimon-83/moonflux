#!/bin/bash
# E2E-P91-OUTBOX-IDEMPOTENCY: per-sink outbox + idempotency key.
#   1. Two HTTP sinks, outbox enabled. Sink A succeeds, sink B keeps failing;
#      the process is killed (-9) after A's success was recorded in the state
#      topic outbox. Sink A's success is durable; the batch sequence is not yet
#      advanced.
#   2. Restart with B healthy: only B is flushed; A receives no duplicate.
#      Both attempts carry the same X-Moonflux-Idempotency-Key (p91:0), so a
#      receiver can deduplicate.
#   3. outbox:true without a state topic is refused at spec validation.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p91.XXXXXX)"
PORT_A="${MOONFLUX_P91_PORT_A:-21084}"
PORT_B="${MOONFLUX_P91_PORT_B:-21085}"
PASS=0
PID_A=""; PID_B=""; RUN_PID=""

fail() { echo "E2E-P91-OUTBOX-IDEMPOTENCY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P91-OUTBOX-IDEMPOTENCY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$PID_A" ] && kill "$PID_A" 2>/dev/null || true
  [ -n "$PID_B" ] && kill "$PID_B" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
printf '{"ok":true}\n' > "$WORK/body.json"
start_server() { # log post-log fail-first
  python3 "$ROOT/scripts/http_fixture_server.py" --port "$1" --body "$WORK/body.json" \
    --log "$2" --post-log "$3" --fail-first "$4" > "$WORK/server-$4.log" 2>&1 &
  echo $!
}
wait_server() {
  local port="$1" i=0
  while [ "$i" -lt 80 ]; do
    lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
: > "$WORK/a.http.log"; : > "$WORK/a.posts"; : > "$WORK/b.http.log"; : > "$WORK/b.posts"
PID_A="$(start_server "$PORT_A" "$WORK/a.http.log" "$WORK/a.posts" 0)"
PID_B="$(start_server "$PORT_B" "$WORK/b.http.log" "$WORK/b.posts" 1000)"
wait_server "$PORT_A" || { cat "$WORK/server-0.log" >&2; fail "A server did not start"; }
wait_server "$PORT_B" || { cat "$WORK/server-1000.log" >&2; fail "B server did not start"; }

printf '{"id":"a","v":1}\n' > "$WORK/in.jsonl"
cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "p91"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p91-in"},
    "state": {"topic": "p91-state"},
    "transforms": [],
    "sinks": [
      {"type": "http", "url": "http://127.0.0.1:$PORT_A/hook"},
      {"type": "http", "url": "http://127.0.0.1:$PORT_B/hook"}
    ],
    "delivery": {"outbox": true}
  }
}
JSON

# ---- 1. A succeeds; B fails; crash before the batch finishes ----
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" \
  > "$WORK/run1.out" 2> "$WORK/run1.err" &
RUN_PID=$!
ATTEMPTED=0
for i in $(seq 1 200); do
  if grep -q '"method": "POST"' "$WORK/a.http.log" 2>/dev/null &&
    grep -q '"method": "POST"' "$WORK/b.http.log" 2>/dev/null; then
    ATTEMPTED=1; break
  fi
  sleep 0.1
done
[ "$ATTEMPTED" = "1" ] || { tail -15 "$WORK/run1.err" >&2; fail "1: A success/B attempt not observed"; }
sleep 0.2
kill -9 "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
A_BEFORE="$(grep -c 'POST' "$WORK/a.http.log" || true)"
[ "$A_BEFORE" = "1" ] || { cat "$WORK/a.http.log" >&2; fail "1: A received $A_BEFORE requests before crash, expected 1"; }
pass "1. sink A succeeded once and sink B was failing when the process was killed"

# ---- 2. restart with B healthy: only B is flushed, same idempotency key ----
kill "$PID_B" 2>/dev/null || true
wait "$PID_B" 2>/dev/null || true; PID_B=""
: > "$WORK/b2.http.log"; : > "$WORK/b2.posts"
PID_B="$(start_server "$PORT_B" "$WORK/b2.http.log" "$WORK/b2.posts" 0)"
wait_server "$PORT_B" || { cat "$WORK/server-0.log" >&2; fail "2: healthy B server did not start"; }
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" \
  > "$WORK/run2.out" 2> "$WORK/run2.err" ||
  { tail -15 "$WORK/run2.err" >&2; fail "2: recovery run failed"; }
A_AFTER="$(grep -c 'POST' "$WORK/a.http.log" || true)"
[ "$A_AFTER" = "1" ] || { cat "$WORK/a.http.log" >&2; fail "2: sink A received $A_AFTER requests after restart (duplicate)"; }
B_POSTS="$(grep -c . "$WORK/b2.posts" || true)"
[ "$B_POSTS" = "1" ] || { cat "$WORK/b2.posts" >&2; fail "2: healthy B accepted $B_POSTS bodies, expected 1"; }
python3 - "$WORK/a.http.log" "$WORK/b2.http.log" "$WORK/b2.posts" <<'PY' || fail "2: idempotency header or body is wrong"
import json, sys
a_log, b_log, b_posts = sys.argv[1:]
def posts(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
a, b = posts(a_log), posts(b_log)
assert len(a) == 1 and len(b) == 1, (a, b)
key_header = "X-Moonflux-Idempotency-Key"
assert a[0]["headers"].get(key_header) == "p91:0", a[0]
assert b[0]["headers"].get(key_header) == "p91:0", b[0]
body = open(b_posts, "rb").read()
assert body == b'{"id":"a","v":1}\n', body
PY
pass "2. restart flushed only the unfinished sink; A got no duplicate and both carried idempotency key p91:0"

# ---- 3. outbox without state topic is refused ----
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
f = json.load(open(w + "/spec.json"))
f["spec"].pop("state", None)
json.dump(f, open(w + "/no-state.json", "w"), indent=2)
PY
if "$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/no-state.json" \
  > "$WORK/bad.out" 2> "$WORK/bad.err"; then
  fail "3: outbox without a state topic was accepted"
fi
grep -q "outbox requires spec.state.topic" "$WORK/bad.err" ||
  { cat "$WORK/bad.err" >&2; fail "3: missing-state refusal lacks its reason"; }
pass "3. outbox:true without state.topic is refused by name"

echo "E2E-P91-OUTBOX-IDEMPOTENCY: $PASS passed"
