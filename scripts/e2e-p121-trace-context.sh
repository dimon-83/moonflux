#!/bin/bash
# E2E-P121-TRACE-CONTEXT: W3C trace context can enter at produce and travel
# with records through the pipeline to HTTP egress.
#
#   1. produce --traceparent/--tracestate/--baggage writes the headers into
#      the topic record; a topic-source pipeline with a live callout forwards
#      them, per record, to the HTTP peer.
#   2. a topic-source pipeline with an HTTP sink forwards the trace headers
#      when every record in the batch carries the same values.
#   3. malformed traceparent and multi-line baggage are refused at produce.
#   4. without the flags no trace headers are invented or forwarded.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p121.XXXXXX)"
PASS=0
PIDS=""
RUN_PID=""
PORT="${MOONFLUX_P121_PORT:-18101}"

fail() { echo "E2E-P121-TRACE-CONTEXT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P121-TRACE-CONTEXT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$RUN_PID" ] && wait "$RUN_PID" 2>/dev/null || true
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
[ -f "$ROOT/scripts/http_mock.py" ] || fail "scripts/http_mock.py is missing"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
count_path() { # prefix
  python3 - "$WORK/requests.jsonl" "$1" <<'PY'
import json, sys
n = 0
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("path", "").startswith(sys.argv[2]):
        n += 1
print(n)
PY
}
wait_path() { # prefix minimum
  local i=0
  while [ "$i" -lt 200 ]; do
    [ "$(count_path "$1" 2>/dev/null || echo 0)" -ge "$2" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
stop_run() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$RUN_PID" ] && wait "$RUN_PID" 2>/dev/null || true
  RUN_PID=""
}

python3 scripts/http_mock.py --port "$PORT" --log "$WORK/requests.jsonl" \
  > "$WORK/mock.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/mock.log" "http mock listening" 150 ||
  { cat "$WORK/mock.log" >&2; fail "the HTTP peer did not start"; }

TP="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
TS="rojo=00f067aa0ba902b7"
BG="userId=alice"

# ---- 1. produce -> topic -> live callout -> HTTP peer --------------------
printf '{"maker":"Ford"}\n{"maker":"Tesla"}\n' > "$WORK/in1.jsonl"
"$EXE" produce --topic trace-in --file "$WORK/in1.jsonl" --data-dir "$WORK/d1" \
  --traceparent "$TP" --tracestate "$TS" --baggage "$BG" \
  > "$WORK/p1.out" 2>&1 || { cat "$WORK/p1.out" >&2; fail "1: produce with trace context failed"; }
cat > "$WORK/spec1.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"trace-callout"},
 "spec":{
  "source":{"type":"topic","name":"trace-in","from":"beginning"},
  "topic":{"name":"trace-in"},
  "transforms":[{"type":"callout","method":"GET","url":"http://127.0.0.1:$PORT/api/maker/{maker}","mode":"live"}],
  "sink":{"type":"stdout"}}}
EOF
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec1.json" \
  > "$WORK/out1" 2> "$WORK/err1" & RUN_PID=$!
wait_path "/api/maker/Ford" 1 && wait_path "/api/maker/Tesla" 1 ||
  { cat "$WORK/err1" >&2; fail "1: the live callout did not reach the peer for both records"; }
for _ in $(seq 1 100); do
  grep -q "Ford" "$WORK/out1" 2>/dev/null && grep -q "Tesla" "$WORK/out1" 2>/dev/null && break
  sleep 0.1
done
grep -q "Ford" "$WORK/out1" && grep -q "Tesla" "$WORK/out1" ||
  { cat "$WORK/out1" "$WORK/err1" >&2; fail "1: the callout answers did not reach stdout"; }
python3 - "$WORK/requests.jsonl" "$TP" "$TS" "$BG" <<'PY' ||
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("path", "").startswith("/api/maker/"):
        rows.append(obj)
paths = {r["path"] for r in rows}
assert {"/api/maker/Ford", "/api/maker/Tesla"} <= paths, paths
for row in rows:
    headers = row["headers"]
    assert headers.get("traceparent") == sys.argv[2], row
    assert headers.get("tracestate") == sys.argv[3], row
    assert headers.get("baggage") == sys.argv[4], row
PY
  fail "1: the callout did not forward the record's trace context"
stop_run
pass "1. produce trace headers survived the topic and were forwarded per record by the live callout"

# ---- 2. HTTP sink forwards batch-common trace headers --------------------
printf '{"n":1}\n{"n":2}\n' > "$WORK/in2.jsonl"
"$EXE" produce --topic trace-sink-in --file "$WORK/in2.jsonl" --data-dir "$WORK/d2" \
  --traceparent "$TP" --tracestate "$TS" --baggage "$BG" \
  > "$WORK/p2.out" 2>&1 || { cat "$WORK/p2.out" >&2; fail "2: produce for the HTTP sink failed"; }
cat > "$WORK/spec2.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"trace-sink"},
 "spec":{
  "source":{"type":"topic","name":"trace-sink-in","from":"beginning"},
  "topic":{"name":"trace-sink-in"},
  "transforms":[],
  "sink":{"type":"http","url":"http://127.0.0.1:$PORT/v1/chat"}}}
EOF
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec2.json" \
  > "$WORK/out2" 2> "$WORK/err2" & RUN_PID=$!
wait_path "/v1/chat" 1 ||
  { cat "$WORK/err2" >&2; fail "2: the HTTP sink did not post the batch"; }
python3 - "$WORK/requests.jsonl" "$TP" "$TS" "$BG" <<'PY' ||
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("path", "") == "/v1/chat":
        rows.append(obj)
assert rows, "no HTTP sink request"
for row in rows:
    headers = row["headers"]
    assert headers.get("traceparent") == sys.argv[2], row
    assert headers.get("tracestate") == sys.argv[3], row
    assert headers.get("baggage") == sys.argv[4], row
PY
  fail "2: the HTTP sink did not forward the batch's trace context"
stop_run
pass "2. the HTTP sink forwarded traceparent/tracestate/baggage shared by the batch"

# ---- 3. malformed context is refused before it reaches a record ----------
printf 'x\n' > "$WORK/bad-input.txt"
if "$EXE" produce --topic trace-bad --file "$WORK/bad-input.txt" --data-dir "$WORK/d3" \
    --traceparent "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01" \
    > "$WORK/bad1.out" 2>&1; then
  cat "$WORK/bad1.out" >&2
  fail "3: an upper-case traceparent was accepted"
fi
grep -q -- "--traceparent must be W3C traceparent" "$WORK/bad1.out" ||
  { cat "$WORK/bad1.out" >&2; fail "3: the bad traceparent was not refused by name"; }
if "$EXE" produce --topic trace-bad --file "$WORK/bad-input.txt" --data-dir "$WORK/d3" \
    --baggage $'line1\nline2' > "$WORK/bad2.out" 2>&1; then
  cat "$WORK/bad2.out" >&2
  fail "3: a multi-line baggage value was accepted"
fi
grep -q "must be a non-empty single-line value" "$WORK/bad2.out" ||
  { cat "$WORK/bad2.out" >&2; fail "3: the multi-line baggage was not refused by name"; }
pass "3. malformed traceparent and multi-line baggage are refused at produce"

# ---- 4. no flags means no invented trace context -------------------------
printf '{"maker":"Fiat"}\n' > "$WORK/in3.jsonl"
"$EXE" produce --topic trace-none --file "$WORK/in3.jsonl" --data-dir "$WORK/d4" \
  > "$WORK/p3.out" 2>&1 || { cat "$WORK/p3.out" >&2; fail "4: baseline produce failed"; }
cat > "$WORK/spec3.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"trace-none"},
 "spec":{
  "source":{"type":"topic","name":"trace-none","from":"beginning"},
  "topic":{"name":"trace-none"},
  "transforms":[{"type":"callout","method":"GET","url":"http://127.0.0.1:$PORT/api/maker/{maker}","mode":"live"}],
  "sink":{"type":"stdout"}}}
EOF
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec3.json" \
  > "$WORK/out3" 2> "$WORK/err3" & RUN_PID=$!
wait_path "/api/maker/Fiat" 1 ||
  { cat "$WORK/err3" >&2; fail "4: the baseline callout did not reach the peer"; }
python3 - "$WORK/requests.jsonl" <<'PY' ||
import json, sys
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("path", "") == "/api/maker/Fiat":
        headers = obj["headers"]
        assert "traceparent" not in headers, headers
        assert "tracestate" not in headers, headers
        assert "baggage" not in headers, headers
PY
  fail "4: a trace header was invented without trace flags"
stop_run
pass "4. without trace flags no traceparent/tracestate/baggage is forwarded"

echo "E2E-P121-TRACE-CONTEXT: $PASS passed"
