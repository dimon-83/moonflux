#!/bin/bash
# E2E-P219-DAG-METRICS: no-hit drops are visible to operators.
#
#   1. a graph with edge_routing=all drops records at more than one node:
#      the stderr report names the routing node counts (a=1, b=2), the two
#      file sinks receive the matched records only, and the metrics/telemetry
#      announcement stays off the data stream (stdout).
#   2. `--metrics-listen` exposes `moonflux_pipeline_dropped_total 3` beside
#      the batch/record counters, the per-node latency gauges and /healthz;
#      per-node drop counters use closed-set node indexes (a=1, b=2) and
#      per-edge matched/rejected/dropped counters use closed-set edge indexes
#      (edge_drops counts only no-hit records, unlike edge_rejected); no
#      metric name or label carries the pipeline name, node id or topic name.
#   3. opt-in MOONFLUX_TELEMETRY batch JSON carries `dropped`, `dropped_total`,
#      `dropped_by_node`, `edge_matches`, `edge_rejections` and `edge_drops`.
#   4. a graph with no no-hit drops reports `moonflux_pipeline_dropped_total 0`
#      and prints no drop warning.
#   5. a failing HTTP sink retried in place is visible as per-sink counters:
#      `moonflux_pipeline_sink_retries_total{sink="0"}` counts each retry and
#      `moonflux_pipeline_sink_retry_success_total{sink="0"}` counts recovery.
#
# Drops are expected first-match/all outcomes, not errors: they never enter
# the dead-letter topic unless on_no_match=dead_letter (p220). Transform/edge
# errors are terminal and do not have a node retry counter; delivery remains
# at-least-once.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p219.XXXXXX)"
PASS=0
PIDS=""
SINK_PORT="${MOONFLUX_P219_SINK_PORT:-21193}"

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
# Graph nodes: 0=$source, 1=a, 2=b, 3=sa, 4=sb. Drops are a=1, b=2.
assert get('moonflux_pipeline_graph_node_dropped_total{node="0"}') == 0, vals
assert get('moonflux_pipeline_graph_node_dropped_total{node="1"}') == 1, vals
assert get('moonflux_pipeline_graph_node_dropped_total{node="2"}') == 2, vals
assert get('moonflux_pipeline_graph_node_dropped_total{node="3"}') == 0, vals
assert get('moonflux_pipeline_graph_node_dropped_total{node="4"}') == 0, vals
# Edges: 0=$source->a, 1=$source->b, 2=a->sa, 3=b->sb.
assert get('moonflux_pipeline_graph_edge_matched_total{edge="0"}') == 2, vals
assert get('moonflux_pipeline_graph_edge_matched_total{edge="1"}') == 4, vals
assert get('moonflux_pipeline_graph_edge_matched_total{edge="2"}') == 1, vals
assert get('moonflux_pipeline_graph_edge_matched_total{edge="3"}') == 2, vals
assert get('moonflux_pipeline_graph_edge_rejected_total{edge="0"}') == 2, vals
assert get('moonflux_pipeline_graph_edge_rejected_total{edge="1"}') == 0, vals
assert get('moonflux_pipeline_graph_edge_rejected_total{edge="2"}') == 1, vals
assert get('moonflux_pipeline_graph_edge_rejected_total{edge="3"}') == 2, vals
# A rejected edge is not always a dropped record (all routing may match
# another edge); edge_drops counts only records that matched no edge.
assert get('moonflux_pipeline_graph_edge_dropped_total{edge="0"}') == 0, vals
assert get('moonflux_pipeline_graph_edge_dropped_total{edge="1"}') == 0, vals
assert get('moonflux_pipeline_graph_edge_dropped_total{edge="2"}') == 1, vals
assert get('moonflux_pipeline_graph_edge_dropped_total{edge="3"}') == 2, vals
for k in vals:
    assert "dag-metric" not in k, k
    assert "score" not in k and "http" not in k, k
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
assert first.get("dropped_by_node") == [
    {"node": "a", "index": 1, "count": 1},
    {"node": "b", "index": 2, "count": 2},
], first
assert first.get("edge_matches") == [2, 4, 1, 2], first
assert first.get("edge_rejections") == [2, 0, 1, 2], first
assert first.get("edge_drops") == [0, 0, 1, 2], first
for key in ("pipeline", "batch_seq", "records_in", "records_out", "dead_letters",
            "dropped", "dropped_total", "dropped_by_node", "edge_matches",
            "edge_rejections", "edge_drops", "batches_total", "records_out_total",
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

# ---- 5. sink retries and recovery are counted per sink branch -------------
if lsof -i ":$SINK_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "5: port $SINK_PORT is already in use; set MOONFLUX_P219_SINK_PORT"
fi
printf '{"x":1}\n' > "$WORK/retry-in.jsonl"
"$EXE" produce --topic dag-retry-in --file "$WORK/retry-in.jsonl" --data-dir "$WORK/d3" \
  > /dev/null 2>&1 || fail "5: could not seed the retry source topic"
printf '{"ok":true}\n' > "$WORK/body.json"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$SINK_PORT" \
  --body "$WORK/body.json" --log "$WORK/http.jsonl" --post-log "$WORK/http.posts" \
  --fail-first 2 > "$WORK/sink.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 100); do
  lsof -i ":$SINK_PORT" -sTCP:LISTEN >/dev/null 2>&1 && break
  sleep 0.1
done
lsof -i ":$SINK_PORT" -sTCP:LISTEN >/dev/null 2>&1 ||
  { cat "$WORK/sink.log" >&2; fail "5: HTTP sink did not start"; }
cat > "$WORK/retry.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-retry"},"spec":{"source":{"type":"topic","name":"dag-retry-in","from":"beginning"},"topic":{"name":"dag-retry-in"},"graph":{"nodes":[{"id":"out","kind":"sink","sink":{"type":"http","url":"http://127.0.0.1:$SINK_PORT/hook"}}],"edges":[{"from":"\$source","to":"out"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/retry.json" --data-dir "$WORK/d3" \
  --metrics-listen 127.0.0.1:0 > "$WORK/retry.out" 2> "$WORK/retry.err" &
PIDS="$PIDS $!"
MRETRY=""
for _ in $(seq 1 250); do
  MRETRY="$(grep 'metrics on http://' "$WORK/retry.err" 2>/dev/null | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
  if [ -n "$MRETRY" ] &&
    curl -sf "http://127.0.0.1:$MRETRY/metrics" 2>/dev/null |
      grep -q '^moonflux_pipeline_sink_retry_success_total{sink="0"} 1$'; then
    break
  fi
  sleep 0.1
done
[ -n "$MRETRY" ] || { cat "$WORK/retry.err" >&2; fail "5: retry run has no metrics surface"; }
curl -sf "http://127.0.0.1:$MRETRY/metrics" > "$WORK/retry.metrics" 2>/dev/null ||
  { cat "$WORK/retry.err" >&2; fail "5: could not scrape the retry run"; }
grep -qxF 'moonflux_pipeline_sink_retries_total{sink="0"} 2' "$WORK/retry.metrics" &&
  grep -qxF 'moonflux_pipeline_sink_retry_success_total{sink="0"} 1' "$WORK/retry.metrics" ||
  { grep -E 'sink_retr|batches_total|records_out_total' "$WORK/retry.metrics" >&2; fail "5: sink retry counters do not match the two failed attempts and recovery"; }
grep -qF 'retrying in' "$WORK/retry.err" &&
  grep -qF 'recovered after 2 attempt(s)' "$WORK/retry.err" ||
  { tail -20 "$WORK/retry.err" >&2; fail "5: sink retry log does not show attempts and recovery"; }
python3 - "$WORK/retry.metrics" <<'PY' ||
import sys
vals = {}
for line in open(sys.argv[1], encoding="utf-8"):
    parts = line.rstrip("\n").rsplit(" ", 1)
    if len(parts) == 2:
        try: vals[parts[0]] = float(parts[1])
        except ValueError: pass
assert vals.get("moonflux_pipeline_batches_total", 0) >= 1, vals
assert vals.get("moonflux_pipeline_records_out_total", 0) >= 1, vals
assert vals.get("moonflux_pipeline_sink_retries_total{sink=\"0\"}") == 2, vals
assert vals.get("moonflux_pipeline_sink_retry_success_total{sink=\"0\"}") == 1, vals
for k in vals:
    assert "dag-retry" not in k, k
PY
  fail "5: retry metrics are missing batch/record counters or leak the pipeline name"
[ ! -s "$WORK/retry.out" ] ||
  { cat "$WORK/retry.out" >&2; fail "5: the retry graph wrote unexpected stdout"; }
pass "5: a failing HTTP sink reports two retries and one recovery under sink=\"0\""

echo "E2E-P219-DAG-METRICS: $PASS/5 passed"
