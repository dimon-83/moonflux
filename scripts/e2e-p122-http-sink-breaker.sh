#!/bin/bash
# E2E-P122-HTTP-SINK-BREAKER: an HTTP sink can open a circuit after repeated
# failures instead of dialing the dead peer on every retry.
#
#   1. without breaker fields, a peer that 500s twice then recovers is tried
#      three times (the existing retry behavior); no "circuit open" appears.
#   2. with breaker_failures=2 and a cooldown longer than the retry backoff,
#      the same peer still sees exactly three attempts (two failures + one
#      half-open probe), the stderr shows "circuit open", and the batch is
#      delivered once the peer recovers. Attempts during the cooldown never
#      reached the peer.
#   3. breaker_failures and breaker_cooldown_ms must be supplied together and
#      both be positive integers.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p122.XXXXXX)"
PASS=0
PIDS=""
PORT1="${MOONFLUX_P122_PORT1:-20891}"
PORT2="${MOONFLUX_P122_PORT2:-20892}"

fail() { echo "E2E-P122-HTTP-SINK-BREAKER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P122-HTTP-SINK-BREAKER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

printf '{"ok":true}\n' > "$WORK/body.json"
: > "$WORK/http1.log"
: > "$WORK/http2.log"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$PORT1" \
  --body "$WORK/body.json" --log "$WORK/http1.log" \
  --post-log "$WORK/http1-posts.txt" --fail-first 2 \
  > "$WORK/server1.log" 2>&1 & PIDS="$PIDS $!"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$PORT2" \
  --body "$WORK/body.json" --log "$WORK/http2.log" \
  --post-log "$WORK/http2-posts.txt" --fail-first 2 \
  > "$WORK/server2.log" 2>&1 & PIDS="$PIDS $!"
for port in "$PORT1" "$PORT2"; do
  for _ in $(seq 1 100); do
    lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 && break
    sleep 0.1
  done
  lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 || { cat "$WORK"/server*.log >&2; fail "fixture server did not start on $port"; }
done

printf '{"id":"a","v":1}\n' > "$WORK/in.jsonl"

write_spec() { # file name port extra-sink-fields
  cat > "$1" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"$2"},
 "spec":{
  "source":{"type":"file","path":"$WORK/in.jsonl"},
  "topic":{"name":"$2-in"},
  "transforms":[],
  "sink":{"type":"http","url":"http://127.0.0.1:$3/hook"$4}}}
EOF
}

# ---- 1. default: no breaker, three attempts -----------------------------
write_spec "$WORK/base.json" p122-base "$PORT1" ""
"$EXE" pipeline run --data-dir "$WORK/d-base" --spec "$WORK/base.json" \
  > "$WORK/base.out" 2> "$WORK/base.err" ||
  { tail -20 "$WORK/base.err" >&2; fail "1: baseline pipeline did not recover"; }
ATTEMPTS="$(grep -c '"method": "POST"' "$WORK/http1.log" || true)"
[ "$ATTEMPTS" = "3" ] || { cat "$WORK/http1.log" >&2; fail "1: baseline saw $ATTEMPTS POSTs, expected 3"; }
if grep -q "circuit open" "$WORK/base.err"; then
  cat "$WORK/base.err" >&2
  fail "1: the baseline (no breaker) reported a circuit"
fi
pass "1. without breaker fields the sink retried twice and delivered on the third attempt"

# ---- 2. breaker: the third retry is blocked, then one probe succeeds ----
write_spec "$WORK/breaker.json" p122-breaker "$PORT2" \
  ',"breaker_failures":2,"breaker_cooldown_ms":5000'
"$EXE" pipeline run --data-dir "$WORK/d-breaker" --spec "$WORK/breaker.json" \
  > "$WORK/breaker.out" 2> "$WORK/breaker.err" ||
  { tail -20 "$WORK/breaker.err" >&2; fail "2: breaker pipeline did not recover after the cooldown"; }
ATTEMPTS="$(grep -c '"method": "POST"' "$WORK/http2.log" || true)"
[ "$ATTEMPTS" = "3" ] || { cat "$WORK/http2.log" >&2; fail "2: breaker saw $ATTEMPTS POSTs, expected 3"; }
grep -q "circuit open" "$WORK/breaker.err" ||
  { cat "$WORK/breaker.err" >&2; fail "2: the circuit never reported itself open"; }
grep -q "circuit open" "$WORK/base.err" && fail "2: the baseline unexpectedly reported an open circuit"
pass "2. the open breaker blocked a retry (peer still saw 3 POSTs), then a half-open probe delivered the batch"

# ---- 3. breaker configuration is all-or-nothing and positive ------------
write_spec "$WORK/half.json" p122-half "$PORT1" ',"breaker_failures":2'
if "$EXE" pipeline run --data-dir "$WORK/d-half" --spec "$WORK/half.json" \
    > "$WORK/half.out" 2> "$WORK/half.err"; then
  cat "$WORK/half.out" >&2
  fail "3: half a breaker configuration was accepted"
fi
grep -q "breaker_failures and breaker_cooldown_ms must be set together" "$WORK/half.err" ||
  { cat "$WORK/half.err" >&2; fail "3: half a breaker was not refused by name"; }
write_spec "$WORK/zero.json" p122-zero "$PORT1" \
  ',"breaker_failures":0,"breaker_cooldown_ms":1000'
if "$EXE" pipeline run --data-dir "$WORK/d-zero" --spec "$WORK/zero.json" \
    > "$WORK/zero.out" 2> "$WORK/zero.err"; then
  cat "$WORK/zero.out" >&2
  fail "3: a zero breaker threshold was accepted"
fi
grep -q "breaker_failures must be a positive integer" "$WORK/zero.err" ||
  { cat "$WORK/zero.err" >&2; fail "3: the zero threshold was not refused by name"; }
pass "3. breaker_failures and breaker_cooldown_ms are required together and must be positive"

echo "E2E-P122-HTTP-SINK-BREAKER: $PASS passed"
