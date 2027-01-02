#!/bin/bash
# E2E-P219-DAG-METRICS: no-hit drops are visible to operators.
#
#   1. a graph with edge_routing=all drops records at more than one node:
#      the stderr report names the routing node counts (a=1, b=2), the two
#      file sinks receive the matched records only, and the metrics/telemetry
#      announcement stays off the data stream (stdout).
#   2. `--metrics-listen` exposes `moonflux_pipeline_dropped_total 3` beside
#      the batch/record counters, the per-node latency gauges and /healthz;
#      no metric name or label carries the pipeline name.
#   3. opt-in MOONFLUX_TELEMETRY batch JSON carries `dropped` and
#      `dropped_total` alongside the existing counters.
#   4. a graph with no no-hit drops reports `moonflux_pipeline_dropped_total 0`
#      and prints no drop warning.
#
# Drops are expected first-match/all outcomes, not errors: they never enter
# the dead-letter topic. Delivery remains at-least-once.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p219.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P219-DAG-METRICS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P219-DAG-METRICS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; done
  wait 2>/dev/null
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# Two branches, all routing, conditional source edges and conditional sink
# edges. For scores 90, 60, 10, 20:
#   90 -> a -> sinkA, b drops; 60 -> a drops, b drops; 10/20 -> b -> sinkB.
# So drops are a=1, b=2 (total 3) and sinkA gets 1 row, sinkB gets 2 rows.
printf '{"score":90}\n{"score":60}\n{"score":10}\n{"score":20}\n' > "$WORK/in.jsonl"
"$EXE" produce --topic dag-metric-in --file "$WORK/in.jsonl" --data-dir "$WORK/d1" \
  > /dev/null 2>&1 || fail "setup: could not seed the topic source"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
doc = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "dag-metric"},
    "spec": {
        "source": {"type": "topic", "name": "dag-metric-in", "from": "beginning"},
        "topic": {"name": "dag-metric-in"},
        "graph": {
            "edge_routing": "all",
            "nodes": [
                {"id": "a", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.score >= 0"}},
                {"id": "b", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.score >= 0"}},
                {"id": "sa", "kind": "sink", "sink": {
                    "type": "file", "path": w + "/a.out"}},
                {"id": "sb", "kind": "sink", "sink": {
                    "type": "file", "path": w + "/b.out"}},
            ],
            "edges": [
                {"from": "$source", "to": "a", "when": "payload.score >= 50"},
                {"from": "$source", "to": "b", "when": "payload.score < 100"},
                {"from": "a", "to": "sa", "when": "payload.score >= 80"},
                {"from": "b", "to": "sb", "when": "payload.score < 30"},
            ],
        },
    },
}
json.dump(doc, open(w + "/drop.json", "w"), indent=2)
PY

# ---- 1/2/3. drop diagnostics, metrics surface, telemetry ------------------
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/drop.json" \
  --data-dir "$WORK/d1" --metrics-listen 127.0.0.1:0 \
  > "$WORK/drop.out" 2> "$WORK/drop.err" &
PIDS="$PIDS $!"
for _ in $(seq 1 200); do
  grep -qF 'graph: dropped 3 record(s) with no matching edge' "$WORK/drop.err" 2>/dev/null &&
    grep -q 'metrics on http://' "$WORK/drop.err" 2>/dev/null && break
  sleep 0.1
done
grep -qF 'graph: dropped 3 record(s) with no matching edge (nodes: a=1, b=2)' "$WORK/drop.err" ||
  { cat "$WORK/drop.err" >&2; fail "1: the drop report does not name the per-node counts (a=1, b=2)"; }
python3 - "$WORK/a.out" "$WORK/b.out" <<'PY' ||
import json, sys
a, b = sys.argv[1:]
def rows(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
assert rows(a) == [{"score": 90}], rows(a)
assert rows(b) == [{"score": 10}, {"score": 20}], rows(b)
PY
  fail "1: the graph sinks did not receive only the matched records"
if grep -q 'metrics on http://' "$WORK/drop.out" 2>/dev/null; then
  cat "$WORK/drop.out" >&2
  fail "1: the metrics announcement polluted stdout (the data stream)"
fi
[ ! -s "$WORK/drop.out" ] ||
  { cat "$WORK/drop.out" >&2; fail "1: the graph run wrote unexpected stdout"; }
pass "1: drop report names the per-node counts; sinks receive matched records; stdout stays clean"

MPORT="$(grep 'metrics on http://' "$WORK/drop.err" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$MPORT" ] || { cat "$WORK/drop.err" >&2; fail "2: could not parse the metrics port"; }
READY=no
for _ in $(seq 1 150); do
  if curl -sf "http://127.0.0.1:$MPORT/metrics" > "$WORK/metrics.txt" 2>/dev/null &&
    grep -q '^moonflux_pipeline_dropped_total 3$' "$WORK/metrics.txt"; then
    READY=yes
    break
  fi
  sleep 0.1
done
[ "$READY" = "yes" ] || { cat "$WORK/metrics.txt" 2>/dev/null >&2; cat "$WORK/drop.err" >&2; fail "2: dropped_total never reached the metrics surface"; }
python3 - "$WORK/metrics.txt" <<'PY' || fail "2: /metrics is missing expected no-hit/record variables or has wrong signs"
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
assert get("moonflux_pipeline_dropped_total") == 3, vals
assert get("moonflux_pipeline_batches_total") >= 1, vals
assert get("moonflux_pipeline_records_in_total") >= 4, vals
assert get("moonflux_pipeline_records_out_total") == 3, vals
assert get("moonflux_pipeline_dead_letters_total") == 0, vals
assert get("moonflux_pipeline_node_count") == 2, vals
assert get('moonflux_pipeline_node_last_ms{node="0"}') >= 0, vals
assert get('moonflux_pipeline_node_last_ms{node="1"}') >= 0, vals
for k in vals:
    assert "dag-metric" not in k, k
PY
CODE="$(curl -s -o "$WORK/health.json" -w '%{http_code}' "http://127.0.0.1:$MPORT/healthz" 2>/dev/null)"
[ "$CODE" = "200" ] || { cat "$WORK/health.json" >&2; fail "2: /healthz answered $CODE"; }
pass "2: /metrics exposes dropped_total=3 beside batch/record counters; /healthz is 200 and labels stay clean"

python3 - "$WORK/drop.err" <<'PY' ||
import json, sys
events = []
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except Exception:
        continue
    if obj.get("event") == "pipeline_batch":
        events.append(obj)
assert events, "no pipeline_batch telemetry line"
first = events[0]
assert first.get("dropped") == 3, first
assert first.get("dropped_total") == 3, first
for key in ("pipeline", "batch_seq", "records_in", "records_out", "dead_letters",
            "dropped", "dropped_total", "batches_total", "records_out_total",
            "dead_letters_total"):
    assert key in first, (key, first)
PY
  fail "3: MOONFLUX_TELEMETRY batch line lacks dropped/dropped_total"
pass "3: opt-in pipeline_batch telemetry carries dropped and dropped_total"

# ---- 4. a graph without no-hit drops reports zero and no warning ----------
printf '{"score":90}\n' > "$WORK/ok-in.jsonl"
"$EXE" produce --topic dag-ok-in --file "$WORK/ok-in.jsonl" --data-dir "$WORK/d2" \
  > /dev/null 2>&1 || fail "4: could not seed the zero-drop topic source"
cat > "$WORK/ok.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-ok"},"spec":{"source":{"type":"topic","name":"dag-ok-in","from":"beginning"},"topic":{"name":"dag-ok-in"},"graph":{"nodes":[{"id":"pass","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/ok.out"}}],"edges":[{"from":"\$source","to":"pass","when":"payload.score >= 80"},{"from":"pass","to":"out"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/ok.json" --data-dir "$WORK/d2" \
  --metrics-listen 127.0.0.1:0 > "$WORK/ok.out" 2> "$WORK/ok.err" &
PIDS="$PIDS $!"
MPORT2=""
for _ in $(seq 1 200); do
  MPORT2="$(grep 'metrics on http://' "$WORK/ok.err" 2>/dev/null | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
  [ -n "$MPORT2" ] && grep -q '^moonflux_pipeline_dropped_total 0$' <(curl -sf "http://127.0.0.1:$MPORT2/metrics" 2>/dev/null || true) && break
  sleep 0.1
done
[ -n "$MPORT2" ] || { cat "$WORK/ok.err" >&2; fail "4: zero-drop run has no metrics surface"; }
curl -sf "http://127.0.0.1:$MPORT2/metrics" > "$WORK/ok.metrics" 2>/dev/null ||
  { cat "$WORK/ok.err" >&2; fail "4: could not scrape the zero-drop run"; }
grep -q '^moonflux_pipeline_dropped_total 0$' "$WORK/ok.metrics" ||
  { cat "$WORK/ok.metrics" >&2; fail "4: zero-drop run reports a non-zero dropped_total"; }
if grep -qF 'graph: dropped' "$WORK/ok.err"; then
  cat "$WORK/ok.err" >&2
  fail "4: zero-drop run printed a drop warning"
fi
python3 - "$WORK/ok.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"score": 90}], rows
PY
  fail "4: zero-drop graph did not deliver its matched record"
pass "4: a graph with no no-hit drops reports dropped_total=0 and prints no drop warning"

echo "E2E-P219-DAG-METRICS: $PASS/4 passed"
