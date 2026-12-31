#!/bin/bash
# E2E-P94-OBSERVABILITY: the spu metrics/health surface and pipeline
# structured per-batch telemetry.
#
#   1. `spu --metrics-listen` serves /metrics, /healthz (200), and the hosted
#      partition gauges reflect an applied task.
#   2. A real produce against the data node moves command/connection counters.
#   3. `pipeline run` with MOONFLUX_TELEMETRY=1 writes one pipeline_batch JSON
#      line per delivered batch on stderr (stdout stays pure data); without
#      the env var it writes none.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p94.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P94-OBSERVABILITY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P94-OBSERVABILITY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() {
  for _ in $(seq 1 "${3:-80}"); do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}
port_after() { # file, label -> numeric port from `label <host>:<port>`
  grep "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1
}

# ---- 1+2. spu metrics/health + live counters ----
cat > "$WORK/in.jsonl" <<'EOF'
{"x":1}
EOF
cat > "$WORK/task.json" <<EOF
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p94-task"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p94-topic"},
    "sink": {"type": "stdout"}
  }
}
EOF
"$EXE" pipeline apply -f "$WORK/task.json" --data-dir "$WORK/d1" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "1: pipeline apply failed"; }
"$EXE" spu --listen 127.0.0.1:0 --id p94-spu --data-dir "$WORK/d1" --metrics-listen 127.0.0.1:0 \
  > "$WORK/spu.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "metrics on http://" || { cat "$WORK/spu.log" >&2; fail "1: spu metrics listener did not start"; }
wait_for "$WORK/spu.log" "moonflux spu 'p94-spu' listening" || { cat "$WORK/spu.log" >&2; fail "1: spu did not start"; }
SPU_PORT="$(port_after "$WORK/spu.log" "moonflux spu 'p94-spu' listening")"
METRICS_PORT="$(port_after "$WORK/spu.log" "metrics on http://")"
[ -n "$SPU_PORT" ] && [ -n "$METRICS_PORT" ] || { cat "$WORK/spu.log" >&2; fail "1: could not parse spu/metrics ports"; }
curl -sf "http://127.0.0.1:$METRICS_PORT/metrics" > "$WORK/metrics1.txt" ||
  fail "1: GET /metrics failed"
grep -q "moonflux_commands_total{cmd=" "$WORK/metrics1.txt" ||
  { cat "$WORK/metrics1.txt" >&2; fail "1: /metrics lacks command counters"; }
grep -q "moonflux_hosted_partitions 1" "$WORK/metrics1.txt" ||
  { cat "$WORK/metrics1.txt" >&2; fail "1: hosted partition gauge did not reflect the applied task"; }
grep -q "moonflux_hosted_leaders 1" "$WORK/metrics1.txt" ||
  { cat "$WORK/metrics1.txt" >&2; fail "1: hosted leader gauge did not reflect the applied task"; }
grep -q "moonflux_hosted_replication_lag 0" "$WORK/metrics1.txt" ||
  { cat "$WORK/metrics1.txt" >&2; fail "1: standalone hosted lag gauge is not 0"; }
HEALTH_CODE="$(curl -s -o "$WORK/health.json" -w '%{http_code}' "http://127.0.0.1:$METRICS_PORT/healthz")"
[ "$HEALTH_CODE" = "200" ] || { cat "$WORK/health.json" >&2; fail "1: /healthz returned $HEALTH_CODE"; }
pass "1. spu serves /metrics + /healthz 200 with command counters and hosted-partition gauges"

"$EXE" produce --topic p94-topic --file "$WORK/in.jsonl" --remote "127.0.0.1:$SPU_PORT" \
  > "$WORK/produce.out" 2>&1 || { cat "$WORK/produce.out" >&2; fail "2: produce to spu failed"; }
curl -sf "http://127.0.0.1:$METRICS_PORT/metrics" > "$WORK/metrics2.txt" ||
  fail "2: second GET /metrics failed"
python3 - "$WORK/metrics1.txt" "$WORK/metrics2.txt" <<'PY' || fail "2: live counters did not move"
import re, sys
def load(p):
    out = {}
    for line in open(p, encoding="utf-8"):
        parts = line.split()
        if len(parts) == 2:
            try: out[parts[0]] = float(parts[1])
            except ValueError: pass
    return out
a, b = load(sys.argv[1]), load(sys.argv[2])
assert b.get("moonflux_connections_total", 0) > a.get("moonflux_connections_total", 0), (a, b)
cmds = [k for k in b if k.startswith("moonflux_commands_total{")]
assert cmds, "no command counters"
assert sum(b[k] for k in cmds) > sum(a.get(k, 0) for k in cmds), "no command was counted"
PY
pass "2. a real produce moved connection and command counters on the data node"

# ---- 3. pipeline structured telemetry ----
cat > "$WORK/pipe.json" <<EOF
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p94-tele"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p94-tele-topic"},
    "sink": {"type": "stdout"}
  }
}
EOF
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/pipe.json" \
  > "$WORK/tele.out" 2> "$WORK/tele.err" ||
  { tail -5 "$WORK/tele.err" >&2; fail "3: telemetry pipeline run failed"; }
grep -q '^{"x":1}$' "$WORK/tele.out" ||
  { cat "$WORK/tele.out" >&2; fail "3: stdout data stream was disturbed"; }
python3 - "$WORK/tele.err" <<'PY' || fail "3: telemetry lines are missing or malformed"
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
first = events[0]
for key in ("pipeline", "batch_seq", "records_in", "records_out", "dead_letters",
            "batches_total", "records_in_total", "records_out_total",
            "dead_letters_total", "outbox"):
    assert key in first, (key, first)
assert first["pipeline"] == "p94-tele" and first["records_in"] == 1 and first["records_out"] == 1, first
PY
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/pipe.json" \
  > "$WORK/quiet.out" 2> "$WORK/quiet.err" ||
  { tail -5 "$WORK/quiet.err" >&2; fail "3: baseline pipeline run failed"; }
if grep -q 'pipeline_batch' "$WORK/quiet.err"; then
  cat "$WORK/quiet.err" >&2
  fail "3: telemetry is on without MOONFLUX_TELEMETRY"
fi
pass "3. pipeline emits pipeline_batch JSON telemetry on stderr (opt-in), stdout untouched"

echo "E2E-P94-OBSERVABILITY: $PASS passed"
