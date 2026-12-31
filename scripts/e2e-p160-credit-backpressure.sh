#!/bin/bash
# E2E-P160-CREDIT-BACKPRESSURE: the pipeline's delivery slot is one batch
# (credit = 1). While a slow/failing HTTP sink holds the first batch, newly
# produced source records are NOT pulled into a queue: pulled records stay at
# the first batch's size and batches/records stay uncommitted. Once the sink
# recovers, the first batch commits and only then is the second pulled.
#
#   1. two records are produced; the pipeline pulls them and the HTTP sink
#      answers 500 for the first three POSTs. While it retries, the metrics say
#      inflight_batches=1, inflight_records=2, pulled_records_total=2 and
#      batches_total=0. Two more source records are produced, but after a wait
#      pulled_records_total is still 2 (no prefetch/queue).
#   2. after the sink recovers, batches_total reaches 2, pulled_records_total
#      reaches 4, records_in/out reach 4 and inflight returns to 0; the HTTP
#      peer saw exactly the three failed plus two successful POSTs (one per
#      committed batch).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p160.XXXXXX)"
PASS=0
PIDS=""
RUN_PID=""
SINK_PORT="${MOONFLUX_P160_SINK_PORT:-19930}"

fail() { echo "E2E-P160-CREDIT-BACKPRESSURE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P160-CREDIT-BACKPRESSURE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
if lsof -i ":$SINK_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $SINK_PORT is already in use; stop the process that owns it"
fi

mkdir -p "$WORK/d"
printf 'one\ntwo\n' > "$WORK/first.txt"
"$EXE" produce --topic bp-in --file "$WORK/first.txt" --data-dir "$WORK/d" \
  > "$WORK/p1.out" 2>&1 || { cat "$WORK/p1.out"; fail "setup: first produce failed"; }
echo '{"ok":true}' > "$WORK/body.json"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$SINK_PORT" \
  --body "$WORK/body.json" --log "$WORK/http.jsonl" --fail-first 3 \
  > "$WORK/sink.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 100); do
  lsof -i ":$SINK_PORT" -sTCP:LISTEN >/dev/null 2>&1 && break
  sleep 0.1
done
lsof -i ":$SINK_PORT" -sTCP:LISTEN >/dev/null 2>&1 ||
  { cat "$WORK/sink.log"; fail "setup: HTTP sink did not start"; }

cat > "$WORK/pipe.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"bp-credit"},
 "spec":{"source":{"type":"topic","name":"bp-in","from":"beginning"},
 "topic":{"name":"bp-in"},"transforms":[],
 "sink":{"type":"http","url":"http://127.0.0.1:$SINK_PORT/hook"}}}
EOF
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/pipe.json" \
  --metrics-listen 127.0.0.1:0 > "$WORK/out" 2> "$WORK/err" & RUN_PID=$!
PIDS="$PIDS $RUN_PID"
for _ in $(seq 1 150); do
  grep -q "metrics on http://" "$WORK/err" 2>/dev/null && break
  sleep 0.1
done
grep -q "metrics on http://" "$WORK/err" ||
  { tail -20 "$WORK/err" >&2; fail "setup: pipeline metrics announcement missing"; }
MPORT="$(grep "metrics on http://" "$WORK/err" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$MPORT" ] || { cat "$WORK/err" >&2; fail "setup: could not parse metrics port"; }
metric() {
  curl -sf "http://127.0.0.1:$MPORT/metrics" 2>/dev/null |
    awk -v n="$1" '$1 == n { value = $2 } END { print value }'
}

# The first batch is in the sink retry loop, and nothing has committed yet.
BLOCKED=no
for _ in $(seq 1 150); do
  if [ "$(metric moonflux_pipeline_inflight_batches)" = "1" ] &&
    [ "$(metric moonflux_pipeline_pulled_records_total)" = "2" ] &&
    [ "$(metric moonflux_pipeline_batches_total)" = "0" ]; then
    BLOCKED=yes; break
  fi
  sleep 0.1
done
[ "$BLOCKED" = "yes" ] ||
  { cat "$WORK/out" "$WORK/err" >&2; fail "1: the first batch never became the single inflight slot"; }
[ "$(metric moonflux_pipeline_inflight_records)" = "2" ] ||
  { fail "1: inflight_records is not the first batch's size"; }

# Produce a second source batch while the first is blocked in the sink.
printf 'three\nfour\n' > "$WORK/second.txt"
"$EXE" produce --topic bp-in --file "$WORK/second.txt" --data-dir "$WORK/d" \
  > "$WORK/p2.out" 2>&1 || { cat "$WORK/p2.out"; fail "1: second produce failed"; }
sleep 0.8
[ "$(metric moonflux_pipeline_pulled_records_total)" = "2" ] ||
  { fail "1: the source was pulled ahead while the sink held the slot (pulled=$(metric moonflux_pipeline_pulled_records_total))"; }
[ "$(metric moonflux_pipeline_inflight_records)" = "2" ] ||
  { fail "1: the inflight batch changed while the sink was blocked"; }
[ "$(metric moonflux_pipeline_batches_total)" = "0" ] ||
  { fail "1: a batch committed while the sink was failing"; }
pass "1. slow sink held the only delivery slot: new source records were not pulled and nothing committed"

# After the sink recovers, both batches commit and the HTTP peer sees the
# three failed attempts plus one successful POST per batch.
DONE=no
for _ in $(seq 1 250); do
  if [ "$(metric moonflux_pipeline_batches_total)" = "2" ] &&
    [ "$(metric moonflux_pipeline_pulled_records_total)" = "4" ] &&
    [ "$(metric moonflux_pipeline_records_in_total)" = "4" ] &&
    [ "$(metric moonflux_pipeline_records_out_total)" = "4" ] &&
    [ "$(metric moonflux_pipeline_inflight_batches)" = "0" ]; then
    DONE=yes; break
  fi
  sleep 0.1
done
[ "$DONE" = "yes" ] ||
  { cat "$WORK/out" "$WORK/err" >&2; fail "2: the queued source records did not drain after the sink recovered"; }
[ "$(metric moonflux_pipeline_inflight_records)" = "0" ] ||
  { fail "2: the slot was not released after commit"; }
REQS="$(wc -l < "$WORK/http.jsonl" | tr -d ' ')"
[ "$REQS" = "5" ] ||
  { cat "$WORK/http.jsonl" >&2; fail "2: expected 3 failed + 2 successful POSTs, got $REQS"; }
pass "2. after recovery the second batch was pulled, both committed (4 records), and the HTTP peer saw 5 POST attempts"

echo "E2E-P160-CREDIT-BACKPRESSURE: $PASS passed"
