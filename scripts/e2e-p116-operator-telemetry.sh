#!/bin/bash
# E2E-P116-OPERATOR-TELEMETRY: the per-batch pipeline telemetry now carries
# operator-level and state/watermark gauges, not only record counters.
#
#   1. a stateful two-node chain (keyfield -> counter) emits, in its
#      MOONFLUX_TELEMETRY=1 pipeline_batch line:
#        apply_ms (whole chain), node_ms (one entry per node, in chain order),
#        node_count, state_keys and state_bytes after commit, watermark_ms 0,
#        watermark_idle_ms 0;
#      stdout stays the data stream.
#   2. a live topic-source pipeline with watermark.idle_ms=100 emits an idle
#      watermark batch whose telemetry reports watermark_ms > 0 and
#      watermark_idle_ms == 100 (node_ms is an empty array for a zero-node
#      chain). The values are report-only: this gate asserts their shape and
#      non-negativity, never a particular latency.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p116.XXXXXX)"
PASS=0
RUN_PID=""

fail() { echo "E2E-P116-OPERATOR-TELEMETRY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P116-OPERATOR-TELEMETRY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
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

# ---- 1. stateful chain: per-node time + state gauges ----------------------
printf '{"point":"a"}\n' > "$WORK/in.jsonl"
cat > "$WORK/stateful.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"tele-stateful"},
 "spec":{
  "source":{"type":"file","path":"$WORK/in.jsonl"},
  "topic":{"name":"tele-in"},
  "state":{"topic":"tele-state"},
  "transforms":[
   {"type":"wasm","module":"$KEYFIELD","config":{"field":"point"}},
   {"type":"wasm","module":"$COUNTER","config":{}}],
  "sink":{"type":"stdout"}}}
EOF
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/stateful.json" \
  > "$WORK/out1" 2> "$WORK/err1" ||
  { tail -10 "$WORK/err1" >&2; fail "1: stateful telemetry run failed"; }
grep -q '^1$' "$WORK/out1" || { cat "$WORK/out1" >&2; fail "1: stdout data stream was disturbed"; }
python3 - "$WORK/err1" <<'PY' || fail "1: enriched operator telemetry is missing or malformed"
import json, sys
events = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("event") == "pipeline_batch":
        events.append(obj)
assert events, "no pipeline_batch telemetry line"
ev = events[-1]
for key in ("apply_ms", "node_ms", "node_count", "state_keys", "state_bytes",
            "watermark_ms", "watermark_idle_ms", "outbox"):
    assert key in ev, (key, ev)
assert isinstance(ev["apply_ms"], int) and ev["apply_ms"] >= 0, ev
assert isinstance(ev["node_ms"], list), ev
assert len(ev["node_ms"]) == ev["node_count"] == 2, ev
assert all(isinstance(x, int) and x >= 0 for x in ev["node_ms"]), ev
assert isinstance(ev["state_keys"], int) and ev["state_keys"] > 0, ev
assert isinstance(ev["state_bytes"], int) and ev["state_bytes"] > 0, ev
assert ev["watermark_ms"] == 0 and ev["watermark_idle_ms"] == 0, ev
assert ev["outbox"] is False, ev
PY
pass "1. two-node chain reports apply_ms, per-node node_ms[2], state keys/bytes; stdout untouched"

# ---- 2. idle watermark: watermark_ms moves, idle config reflected ----------
printf 'seed\n' > "$WORK/seed.txt"
"$EXE" produce --topic tele-idle --file "$WORK/seed.txt" --data-dir "$WORK/d2" > /dev/null 2>&1 ||
  { tail -5 "$WORK/d2" 2>/dev/null; fail "2: could not create the topic for the idle run"; }
cat > "$WORK/idle.json" <<'EOF'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"tele-idle"},
 "spec":{
  "source":{"type":"topic","name":"tele-idle","from":"end"},
  "topic":{"name":"tele-idle"},
  "transforms":[],
  "watermark":{"idle_ms":100},
  "sink":{"type":"stdout"}}}
EOF
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/idle.json" \
  > "$WORK/out2" 2> "$WORK/err2" & RUN_PID=$!
WATERED=no
for _ in $(seq 1 200); do
  if grep -q '"event":"pipeline_batch"' "$WORK/err2" 2>/dev/null &&
    python3 - "$WORK/err2" <<'PY'
import json, sys
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try: obj = json.loads(line)
    except json.JSONDecodeError: continue
    if obj.get("event") == "pipeline_batch" and isinstance(obj.get("watermark_ms"), int) and obj["watermark_ms"] > 0:
        sys.exit(0)
sys.exit(1)
PY
  then
    WATERED=yes
    break
  fi
  sleep 0.1
done
[ "$WATERED" = "yes" ] || { tail -20 "$WORK/err2" >&2; fail "2: the idle watermark never appeared in telemetry"; }
python3 - "$WORK/err2" <<'PY' || fail "2: idle watermark telemetry has the wrong shape"
import json, sys
found = None
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try: obj = json.loads(line)
    except json.JSONDecodeError: continue
    if obj.get("event") == "pipeline_batch" and isinstance(obj.get("watermark_ms"), int) and obj["watermark_ms"] > 0:
        found = obj
assert found is not None, "no watermark batch"
assert found["watermark_idle_ms"] == 100, found
assert found["node_count"] == 0 and found["node_ms"] == [], found
assert isinstance(found["apply_ms"], int) and found["apply_ms"] >= 0, found
assert found["state_keys"] == 0 and found["state_bytes"] == 0, found
PY
kill -TERM "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
pass "2. idle watermark emits telemetry with watermark_ms > 0 and watermark_idle_ms == 100"

echo "E2E-P116-OPERATOR-TELEMETRY: $PASS passed"
