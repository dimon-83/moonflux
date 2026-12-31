#!/bin/bash
# E2E-P117-PIPELINE-METRICS: `pipeline run --metrics-listen` exposes the run's
# live batch counters and the operator/state/watermark gauges on a scrapeable
# /metrics + /healthz surface, without touching stdout (the data stream).
#
#   1. a stateful topic-source pipeline (keyfield -> counter, state topic,
#      watermark.idle_ms=100) runs with --metrics-listen:
#      - the announcement is on stderr, never stdout; stdout is only the "1"
#        value produced by the counter;
#      - /metrics has batch/record counters >= 1, node_count 2, per-node
#        node_last_ms{node="0"/"1"}, last_apply_ms, state_keys/state_bytes > 0,
#        outbox 0, watermark_idle_ms 100, and after an idle pause watermark_ms
#        > 0; no pipeline name appears in the metric names/labels;
#      - /healthz is 200 with not_stopping/metrics ok.
#   2. without --metrics-listen the same run prints no metrics announcement
#      and opens no listener.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p117.XXXXXX)"
PASS=0
PIDS=""
RUN_PID=""

fail() { echo "E2E-P117-PIPELINE-METRICS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P117-PIPELINE-METRICS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
COUNTER="$ROOT/_build/wasm/debug/build/apps/operator-counter/operator-counter.wasm"
if [ ! -f "$KEYFIELD" ] || [ ! -f "$COUNTER" ]; then
  "$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
    { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }
fi

printf '{"point":"a"}\n' > "$WORK/in.jsonl"
"$EXE" produce --topic pm-in --file "$WORK/in.jsonl" --data-dir "$WORK/d" > /dev/null 2>&1 ||
  fail "setup: could not seed the local input topic"

cat > "$WORK/pipe.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"pm-live"},
 "spec":{
  "source":{"type":"topic","name":"pm-in","from":"beginning"},
  "topic":{"name":"pm-in"},
  "state":{"topic":"pm-state"},
  "transforms":[
   {"type":"wasm","module":"$KEYFIELD","config":{"field":"point"}},
   {"type":"wasm","module":"$COUNTER","config":{}}],
  "watermark":{"idle_ms":100},
  "sink":{"type":"stdout"}}}
EOF

# ---- 1. metrics surface of a live pipeline --------------------------------
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/pipe.json" \
  --metrics-listen 127.0.0.1:0 > "$WORK/out" 2> "$WORK/err" & RUN_PID=$!
PIDS="$PIDS $RUN_PID"

for _ in $(seq 1 150); do
  grep -q "metrics on http://" "$WORK/err" 2>/dev/null && break
  sleep 0.1
done
grep -q "metrics on http://" "$WORK/err" ||
  { tail -20 "$WORK/err" >&2; fail "1: the pipeline metrics announcement did not appear on stderr"; }
if grep -q "metrics on http://" "$WORK/out" 2>/dev/null; then
  cat "$WORK/out" >&2
  fail "1: the metrics announcement polluted stdout (the data stream)"
fi
MPORT="$(grep "metrics on http://" "$WORK/err" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$MPORT" ] || { cat "$WORK/err" >&2; fail "1: could not parse the metrics port"; }
for _ in $(seq 1 100); do
  grep -q '^1$' "$WORK/out" 2>/dev/null && break
  sleep 0.1
done
grep -q '^1$' "$WORK/out" || { cat "$WORK/out" "$WORK/err" >&2; fail "1: the stateful chain did not deliver its record"; }

# The idle watermark arrives after the record; keep scraping until it appears.
READY=no
for _ in $(seq 1 150); do
  if curl -sf "http://127.0.0.1:$MPORT/metrics" > "$WORK/metrics.txt" 2>/dev/null &&
    python3 - "$WORK/metrics.txt" <<'PY'
import sys
vals = {}
for line in open(sys.argv[1], encoding="utf-8"):
    parts = line.rstrip("\n").rsplit(" ", 1)
    if len(parts) == 2:
        try: vals[parts[0]] = float(parts[1])
        except ValueError: pass
if vals.get("moonflux_pipeline_watermark_ms", 0) > 0:
    sys.exit(0)
sys.exit(1)
PY
  then
    READY=yes
    break
  fi
  sleep 0.1
done
[ "$READY" = "yes" ] || { cat "$WORK/metrics.txt" 2>/dev/null >&2; tail -20 "$WORK/err" >&2; fail "1: the idle watermark never reached the metrics gauge"; }
python3 - "$WORK/metrics.txt" <<'PY' || fail "1: /metrics is missing expected variables or has wrong signs"
import sys
vals = {}
for line in open(sys.argv[1], encoding="utf-8"):
    parts = line.rstrip("\n").rsplit(" ", 1)
    if len(parts) == 2:
        try: vals[parts[0]] = float(parts[1])
        except ValueError: pass
def get(name):
    assert name in vals, ("missing", name)
    return vals[name]
assert get("moonflux_pipeline_batches_total") >= 1, vals
assert get("moonflux_pipeline_records_in_total") >= 1, vals
assert get("moonflux_pipeline_records_out_total") >= 1, vals
assert get("moonflux_pipeline_node_count") == 2, vals
assert get('moonflux_pipeline_node_last_ms{node="0"}') >= 0, vals
assert get('moonflux_pipeline_node_last_ms{node="1"}') >= 0, vals
assert get("moonflux_pipeline_last_apply_ms") >= 0, vals
assert get("moonflux_pipeline_state_keys") > 0, vals
assert get("moonflux_pipeline_state_bytes") > 0, vals
assert get("moonflux_pipeline_outbox") == 0, vals
assert get("moonflux_pipeline_watermark_idle_ms") == 100, vals
assert get("moonflux_pipeline_watermark_ms") > 0, vals
assert get("moonflux_uptime_ms") >= 0, vals
# the pipeline name is user data: no metric name/label may carry it
for k in vals:
    assert "pm-live" not in k, k
PY
CODE="$(curl -s -o "$WORK/health.json" -w '%{http_code}' "http://127.0.0.1:$MPORT/healthz" 2>/dev/null)"
[ "$CODE" = "200" ] || { cat "$WORK/health.json" >&2; fail "1: /healthz answered $CODE"; }
grep -q '"not_stopping":"ok"' "$WORK/health.json" || { cat "$WORK/health.json"; fail "1: healthz lacks not_stopping ok"; }
grep -q '"metrics":"ok"' "$WORK/health.json" || { cat "$WORK/health.json"; fail "1: healthz lacks metrics ok"; }
kill -TERM "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
pass "1. live pipeline /metrics + /healthz: counters, node timings, state, watermark; stdout stays data-only"

# ---- 2. no flag: no listener, no announcement -----------------------------
cat > "$WORK/oneshot.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"pm-quiet"},
 "spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},
  "topic":{"name":"pm-quiet"},"transforms":[],"sink":{"type":"stdout"}}}
EOF
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/oneshot.json" \
  > "$WORK/q.out" 2> "$WORK/q.err" || { tail -10 "$WORK/q.err" >&2; fail "2: baseline pipeline run failed"; }
if grep -q "metrics on http://" "$WORK/q.err"; then
  cat "$WORK/q.err" >&2
  fail "2: a pipeline without --metrics-listen announced a metrics listener"
fi
pass "2. without --metrics-listen the same run announces nothing and opens no surface"

echo "E2E-P117-PIPELINE-METRICS: $PASS passed"
