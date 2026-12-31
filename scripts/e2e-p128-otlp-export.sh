#!/bin/bash
# E2E-P128-OTLP-EXPORT: pipeline run can turn each delivered batch into an
# automatic span and export it as OTLP/HTTP JSON. The producer is opt-in;
# without --otlp-endpoint nothing is exported.
#
#   1. two records with a shared traceparent are delivered and one child span
#      is POSTed to /v1/traces: traceId/parentSpanId match the record context,
#      spanId is fresh, and batch attributes carry the real counts.
#   2. sampling: an upstream traceparent with the sampled bit clear exports
#      nothing at --trace-sample 100; a sampled traceparent exports nothing at
#      --trace-sample 0. Both batches still deliver and report telemetry.
#   3. an export failure (collector HTTP 404) warns once and does not fail the
#      batch: the records still reach the stdout sink.
#   4. invalid sampling/timeout values, a sample flag without an endpoint, and
#      an https endpoint are refused at startup.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p128.XXXXXX)"
PASS=0
PIDS=""
RUN_PID=""
PORT="${MOONFLUX_P128_PORT:-18111}"

fail() { echo "E2E-P128-OTLP-EXPORT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P128-OTLP-EXPORT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  stop_run
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
stop_run() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$RUN_PID" ] && wait "$RUN_PID" 2>/dev/null || true
  RUN_PID=""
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
try:
    lines = open(sys.argv[1], encoding="utf-8")
except FileNotFoundError:
    print(0); raise SystemExit
for line in lines:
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
wait_telemetry() { # err-file
  local i=0
  while [ "$i" -lt 200 ]; do
    grep -q '"event":"pipeline_batch"' "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}

python3 scripts/http_mock.py --port "$PORT" --log "$WORK/requests.jsonl" \
  > "$WORK/mock.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/mock.log" "http mock listening" 150 ||
  { cat "$WORK/mock.log" >&2; fail "the OTLP peer did not start"; }

cat > "$WORK/spec.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"otlp-pipe"},
 "spec":{"source":{"type":"topic","name":"otlp-in","from":"beginning"},
  "topic":{"name":"otlp-in"},"transforms":[],"sink":{"type":"stdout"}}}
JSON
TP="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
TP00="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
printf '{"n":1}\n{"n":2}\n' > "$WORK/in.jsonl"

# ---- 1. span generation and OTLP export ------------------------------------
"$EXE" produce --topic otlp-in --file "$WORK/in.jsonl" --data-dir "$WORK/d1" \
  --traceparent "$TP" > "$WORK/produce1.out" 2>&1 ||
  { cat "$WORK/produce1.out" >&2; fail "1: produce with trace context failed"; }
BEFORE="$(count_path /v1/traces)"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec.json" \
  --otlp-endpoint "http://127.0.0.1:$PORT/v1/traces" \
  > "$WORK/out1" 2> "$WORK/err1" & RUN_PID=$!
wait_path /v1/traces $((BEFORE + 1)) ||
  { cat "$WORK/err1" >&2; fail "1: no OTLP span request reached the collector"; }
for _ in $(seq 1 100); do
  grep -q '"n":1' "$WORK/out1" 2>/dev/null &&
    grep -q '"n":2' "$WORK/out1" 2>/dev/null && break
  sleep 0.1
done
grep -q '"n":1' "$WORK/out1" && grep -q '"n":2' "$WORK/out1" ||
  { cat "$WORK/out1" "$WORK/err1" >&2; fail "1: the data did not reach the stdout sink"; }
stop_run
python3 - "$WORK/requests.jsonl" "$TP" <<'PY' ||
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("path") == "/v1/traces":
        rows.append(obj)
assert rows, "no /v1/traces request was recorded"
row = rows[-1]
assert row["method"] == "POST", row
assert "application/json" in row["headers"].get("content-type", ""), row["headers"]
body = json.loads(row["body"])
resource_spans = body["resourceSpans"]
assert len(resource_spans) == 1, resource_spans
rs = resource_spans[0]
attrs = {a["key"]: a["value"] for a in rs["resource"]["attributes"]}
assert attrs["service.name"] == {"stringValue": "moonflux"}, attrs
scope = rs["scopeSpans"][0]
assert scope["scope"]["name"] == "moonflux.pipeline", scope["scope"]
spans = scope["spans"]
assert len(spans) == 1, spans
span = spans[0]
assert span["traceId"] == "4bf92f3577b34da6a3ce929d0e0e4736", span
assert span["parentSpanId"] == "00f067aa0ba902b7", span
assert len(span["spanId"]) == 16 and span["spanId"] != "0" * 16, span
assert span["spanId"] != span["parentSpanId"], span
assert span["name"] == "pipeline.batch", span
sattrs = {a["key"]: a["value"] for a in span["attributes"]}
assert sattrs["moonflux.pipeline"] == {"stringValue": "otlp-pipe"}, sattrs
assert sattrs["moonflux.records_in"] == {"intValue": "2"}, sattrs
assert sattrs["moonflux.records_out"] == {"intValue": "2"}, sattrs
assert sattrs["moonflux.dead_letters"] == {"intValue": "0"}, sattrs
assert sattrs["moonflux.batch_seq"] == {"intValue": "1"}, sattrs
PY
  fail "1: the OTLP span did not correlate with the record trace context"
grep -q "resourceSpans" "$WORK/out1" &&
  fail "1: span JSON leaked into the stdout data stream"
pass "1. one batch produced a correlated child span and exported valid OTLP/HTTP JSON"

# ---- 2. sampling ------------------------------------------------------------
"$EXE" produce --topic otlp-in --file "$WORK/in.jsonl" --data-dir "$WORK/d2" \
  --traceparent "$TP00" > "$WORK/produce2.out" 2>&1 ||
  { cat "$WORK/produce2.out" >&2; fail "2: produce with an unsampled trace failed"; }
BEFORE="$(count_path /v1/traces)"
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --data-dir "$WORK/d2" \
  --spec "$WORK/spec.json" --otlp-endpoint "http://127.0.0.1:$PORT/v1/traces" \
  --trace-sample 100 > "$WORK/out2" 2> "$WORK/err2" & RUN_PID=$!
wait_telemetry "$WORK/err2" ||
  { cat "$WORK/err2" >&2; fail "2: the unsampled-turn pipeline did not process its batch"; }
sleep 0.3
stop_run
[ "$(count_path /v1/traces)" -eq "$BEFORE" ] ||
  fail "2: a traceparent with the sampled bit clear was exported at sample 100"

"$EXE" produce --topic otlp-in --file "$WORK/in.jsonl" --data-dir "$WORK/d3" \
  --traceparent "$TP" > "$WORK/produce3.out" 2>&1 ||
  { cat "$WORK/produce3.out" >&2; fail "2: produce for the sample-0 run failed"; }
BEFORE="$(count_path /v1/traces)"
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --data-dir "$WORK/d3" \
  --spec "$WORK/spec.json" --otlp-endpoint "http://127.0.0.1:$PORT/v1/traces" \
  --trace-sample 0 > "$WORK/out3" 2> "$WORK/err3" & RUN_PID=$!
wait_telemetry "$WORK/err3" ||
  { cat "$WORK/err3" >&2; fail "2: the sample-0 pipeline did not process its batch"; }
sleep 0.3
stop_run
[ "$(count_path /v1/traces)" -eq "$BEFORE" ] ||
  fail "2: --trace-sample 0 still exported a span"
pass "2. both the upstream sampled bit and deterministic --trace-sample ratio suppress export"

# ---- 3. export failure is not a data failure --------------------------------
"$EXE" produce --topic otlp-in --file "$WORK/in.jsonl" --data-dir "$WORK/d4" \
  --traceparent "$TP" > "$WORK/produce4.out" 2>&1 ||
  { cat "$WORK/produce4.out" >&2; fail "3: produce for the failing-collector run failed"; }
BEFORE="$(count_path /no-collector)"
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --data-dir "$WORK/d4" \
  --spec "$WORK/spec.json" \
  --otlp-endpoint "http://127.0.0.1:$PORT/no-collector" \
  > "$WORK/out4" 2> "$WORK/err4" & RUN_PID=$!
for _ in $(seq 1 200); do
  grep -q "OTLP span export failed" "$WORK/err4" 2>/dev/null &&
    grep -q '"n":2' "$WORK/out4" 2>/dev/null && break
  sleep 0.1
done
grep -q "OTLP span export failed: collector returned HTTP 404" "$WORK/err4" ||
  { cat "$WORK/err4" >&2; fail "3: the collector refusal was not warned with its status"; }
grep -q '"n":1' "$WORK/out4" && grep -q '"n":2' "$WORK/out4" ||
  { cat "$WORK/out4" "$WORK/err4" >&2; fail "3: a failing collector broke the data sink"; }
[ "$(count_path /no-collector)" -gt "$BEFORE" ] ||
  fail "3: the failing collector was never called"
sleep 0.3
count_warn="$(grep -c "OTLP span export failed" "$WORK/err4" || true)"
stop_run
[ "$count_warn" -eq 1 ] ||
  fail "3: export failures should warn once, got $count_warn"
pass "3. an unreachable collector warns once and the committed batch still reaches its sink"

# ---- 4. startup validation --------------------------------------------------
expect_reject() { # label message command...
  local label="$1" message="$2"
  shift 2
  if "$@" > "$WORK/reject.out" 2>&1; then
    cat "$WORK/reject.out" >&2
    fail "4: $label was accepted"
  fi
  grep -q "$message" "$WORK/reject.out" ||
    { cat "$WORK/reject.out" >&2; fail "4: $label was refused without the named reason"; }
}
expect_reject "a sample flag without an endpoint" "require --otlp-endpoint" \
  "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec.json" --trace-sample 50
expect_reject "trace-sample 101" "0..100" \
  "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec.json" \
  --otlp-endpoint "http://127.0.0.1:$PORT/v1/traces" --trace-sample 101
expect_reject "otlp-timeout-ms 0" "positive integer" \
  "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec.json" \
  --otlp-endpoint "http://127.0.0.1:$PORT/v1/traces" --otlp-timeout-ms 0
expect_reject "an https OTLP endpoint" "must use http://" \
  "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec.json" \
  --otlp-endpoint "https://127.0.0.1:$PORT/v1/traces"
pass "4. invalid OTLP settings are refused at startup with named reasons"

echo "E2E-P128-OTLP-EXPORT: $PASS passed"
