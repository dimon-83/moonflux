#!/bin/bash
# E2E-P119-PIPELINE-ALERTS: `pipeline run --alert-rules FILE` evaluates
# batch-based thresholds and emits structured firing/resolved alerts on stderr.
#
#   1. A live topic-source pipeline with two rules over `records_out`:
#      - `many_records` fires on one batch with >=2 outputs;
#      - `two_high` needs two consecutive such batches.
#      A batch of 1 resolves both; a later batch re-fires the first rule.
#      stdout stays the data stream, and /metrics exposes the alert counters
#      (fired/resolved/active).
#   2. A stateful file pipeline with no MOONFLUX_TELEMETRY and no
#      --metrics-listen still fires a rule on `state_keys`: the values a rule
#      reads are computed when alerts are enabled, not only for telemetry.
#   3. Unknown metrics/fields, duplicate names and invalid for_batches are
#      startup errors; without --alert-rules no alert line is emitted.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p119.XXXXXX)"
PASS=0
if [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ]; then echo "E2E-P119 work: $WORK"; fi
RUN_PID=""

fail() { echo "E2E-P119-PIPELINE-ALERTS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P119-PIPELINE-ALERTS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ] || rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/alerts.py" <<'PY'
import json, sys
path, rule, state = sys.argv[1], sys.argv[2], sys.argv[3]
events = []
for line in open(path, encoding="utf-8"):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if obj.get("event") == "alert":
        events.append(obj)
print(sum(1 for e in events
          if (rule == "*" or e.get("rule") == rule) and
             (state == "*" or e.get("state") == state)))
PY
cat > "$WORK/metrics.py" <<'PY'
import sys
vals = {}
for line in open(sys.argv[1], encoding="utf-8"):
    parts = line.rstrip("\n").rsplit(" ", 1)
    if len(parts) == 2:
        try:
            vals[parts[0]] = float(parts[1])
        except ValueError:
            pass
print(int(vals.get(sys.argv[2], -1)))
PY
alert_count() { python3 "$WORK/alerts.py" "$1" "$2" "$3"; }
wait_alert() { # file rule state minimum
  local i=0
  while [ "$i" -lt 250 ]; do
    [ "$(alert_count "$1" "$2" "$3")" -ge "$4" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
metric_value() { python3 "$WORK/metrics.py" "$1" "$2"; }

# ---- 1. two rules over a live topic source + /metrics --------------------
: > "$WORK/empty.txt"
"$EXE" produce --topic alert-in --file "$WORK/empty.txt" --data-dir "$WORK/d1" \
  > "$WORK/seed.out" 2>&1 ||
  { cat "$WORK/seed.out" >&2; fail "setup: could not create the empty topic"; }
cat > "$WORK/rules1.json" <<'JSON'
{"rules": [
  {"name": "many_records", "metric": "records_out", "op": ">=", "threshold": 2},
  {"name": "two_high", "metric": "records_out", "op": ">=", "threshold": 2,
   "for_batches": 2, "cooldown_batches": 0}
]}
JSON
cat > "$WORK/spec1.json" <<'JSON'
{"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
 "metadata": {"name": "alert-live"},
 "spec": {
   "source": {"type": "topic", "name": "alert-in", "from": "beginning"},
   "topic": {"name": "alert-in"},
   "transforms": [],
   "sink": {"type": "stdout"}}}
JSON
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec1.json" \
  --alert-rules "$WORK/rules1.json" --metrics-listen 127.0.0.1:0 \
  > "$WORK/out1" 2> "$WORK/err1" & RUN_PID=$!
for _ in $(seq 1 150); do
  grep -q "pipeline alerts: 2 rule(s)" "$WORK/err1" 2>/dev/null &&
    grep -q "metrics on http://" "$WORK/err1" 2>/dev/null && break
  sleep 0.1
done
grep -q "pipeline alerts: 2 rule(s)" "$WORK/err1" ||
  { tail -20 "$WORK/err1" >&2; fail "1: the alert rules were not loaded"; }
grep -q "metrics on http://" "$WORK/err1" ||
  { tail -20 "$WORK/err1" >&2; fail "1: the metrics announcement did not appear"; }
MPORT="$(grep "metrics on http://" "$WORK/err1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$MPORT" ] || { cat "$WORK/err1" >&2; fail "1: could not parse the metrics port"; }

printf 'a1\na2\na3\n' > "$WORK/in1.txt"
"$EXE" produce --topic alert-in --file "$WORK/in1.txt" --data-dir "$WORK/d1" > "$WORK/p1.out" 2>&1 ||
  { cat "$WORK/p1.out" >&2; fail "1: first produce failed"; }
wait_alert "$WORK/err1" many_records firing 1 ||
  { tail -20 "$WORK/err1" >&2; fail "1: many_records did not fire on the first batch"; }
[ "$(alert_count "$WORK/err1" two_high firing)" = "0" ] ||
  fail "1: two_high fired before its second consecutive high batch"
pass "1a. the one-batch rule fired on one high batch while the two-batch rule stayed pending"

printf 'b1\nb2\nb3\n' > "$WORK/in2.txt"
"$EXE" produce --topic alert-in --file "$WORK/in2.txt" --data-dir "$WORK/d1" > "$WORK/p2.out" 2>&1 ||
  { cat "$WORK/p2.out" >&2; fail "1: second produce failed"; }
wait_alert "$WORK/err1" two_high firing 1 ||
  { tail -20 "$WORK/err1" >&2; fail "1: two_high did not fire on the second consecutive high batch"; }
[ "$(alert_count "$WORK/err1" many_records firing)" = "1" ] ||
  fail "1: the already-firing rule emitted a duplicate firing"
curl -sf "http://127.0.0.1:$MPORT/metrics" > "$WORK/metrics1.txt" ||
  fail "1: could not scrape /metrics while two alerts are firing"
[ "$(metric_value "$WORK/metrics1.txt" moonflux_pipeline_alerts_fired_total)" = "2" ] ||
  fail "1: fired counter is not 2 after two firings"
[ "$(metric_value "$WORK/metrics1.txt" moonflux_pipeline_alerts_active)" = "2" ] ||
  fail "1: active gauge is not 2 while two rules fire"
[ "$(metric_value "$WORK/metrics1.txt" moonflux_pipeline_alerts_resolved_total)" = "0" ] ||
  fail "1: resolved counter moved before any resolution"

printf 'c1\n' > "$WORK/in3.txt"
"$EXE" produce --topic alert-in --file "$WORK/in3.txt" --data-dir "$WORK/d1" > "$WORK/p3.out" 2>&1 ||
  { cat "$WORK/p3.out" >&2; fail "1: third produce failed"; }
wait_alert "$WORK/err1" many_records resolved 1 ||
  { tail -20 "$WORK/err1" >&2; fail "1: many_records did not resolve on the low batch"; }
wait_alert "$WORK/err1" two_high resolved 1 ||
  { tail -20 "$WORK/err1" >&2; fail "1: two_high did not resolve on the low batch"; }
curl -sf "http://127.0.0.1:$MPORT/metrics" > "$WORK/metrics2.txt" ||
  fail "1: could not scrape /metrics after resolution"
[ "$(metric_value "$WORK/metrics2.txt" moonflux_pipeline_alerts_resolved_total)" = "2" ] ||
  fail "1: resolved counter is not 2 after both rules resolved"
[ "$(metric_value "$WORK/metrics2.txt" moonflux_pipeline_alerts_active)" = "0" ] ||
  fail "1: active gauge is not 0 after both rules resolved"
pass "1b. a low batch resolved both rules; /metrics showed fired=2, resolved=2, active=0"

printf 'd1\nd2\nd3\n' > "$WORK/in4.txt"
"$EXE" produce --topic alert-in --file "$WORK/in4.txt" --data-dir "$WORK/d1" > "$WORK/p4.out" 2>&1 ||
  { cat "$WORK/p4.out" >&2; fail "1: fourth produce failed"; }
wait_alert "$WORK/err1" many_records firing 2 ||
  { tail -20 "$WORK/err1" >&2; fail "1: many_records did not fire again after resolution"; }
sleep 0.2
[ "$(alert_count "$WORK/err1" two_high firing)" = "1" ] ||
  fail "1: two_high fired again before a second consecutive high batch"
[ "$(wc -l < "$WORK/out1")" -eq 10 ] ||
  { cat "$WORK/out1" >&2; fail "1: stdout does not contain exactly the ten produced records"; }
if grep -q '"event":"alert"' "$WORK/out1"; then
  cat "$WORK/out1" >&2
  fail "1: alert events leaked into stdout"
fi
kill -9 "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
pass "1c. after resolution the one-batch rule fired again; stdout stayed a pure ten-record data stream"

# ---- 2. state gauge fires without telemetry or a metrics listener --------
KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
COUNTER="$ROOT/_build/wasm/debug/build/apps/operator-counter/operator-counter.wasm"
if [ ! -f "$KEYFIELD" ] || [ ! -f "$COUNTER" ]; then
  "$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
    { tail -20 "$WORK/build.log" >&2; fail "2: could not build operator modules"; }
fi
printf '{"point":"a"}\n' > "$WORK/in-state.jsonl"
cat > "$WORK/rules2.json" <<'JSON'
{"rules": [
  {"name": "state_present", "metric": "state_keys", "op": ">=", "threshold": 1}
]}
JSON
cat > "$WORK/spec2.json" <<EOF
{"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
 "metadata": {"name": "alert-state"},
 "spec": {
   "source": {"type": "file", "path": "$WORK/in-state.jsonl"},
   "topic": {"name": "alert-state-in"},
   "state": {"topic": "alert-state-state"},
   "transforms": [
     {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "point"}},
     {"type": "wasm", "module": "$COUNTER", "config": {}}],
   "sink": {"type": "stdout"}}}
EOF
env -u MOONFLUX_TELEMETRY "$EXE" pipeline run --data-dir "$WORK/d2" \
  --spec "$WORK/spec2.json" --alert-rules "$WORK/rules2.json" \
  > "$WORK/out2" 2> "$WORK/err2" ||
  { tail -20 "$WORK/err2" >&2; fail "2: stateful alert pipeline failed"; }
grep -q '^1$' "$WORK/out2" || { cat "$WORK/out2" >&2; fail "2: stdout data was disturbed"; }
[ "$(alert_count "$WORK/err2" state_present firing)" = "1" ] ||
  { cat "$WORK/err2" >&2; fail "2: state_keys rule did not fire without telemetry"; }
if grep -q '"event":"pipeline_batch"' "$WORK/err2"; then
  cat "$WORK/err2" >&2
  fail "2: a telemetry line appeared although MOONFLUX_TELEMETRY was unset"
fi
pass "2. with telemetry off, alerts still read state_keys and emitted one firing line"

# ---- 3. bad rules are startup errors; no flag means no alerts ------------
printf 'x\n' > "$WORK/in-bad.txt"
cat > "$WORK/spec3.json" <<EOF
{"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
 "metadata": {"name": "alert-bad"},
 "spec": {
   "source": {"type": "file", "path": "$WORK/in-bad.txt"},
   "topic": {"name": "alert-bad-in"},
   "transforms": [],
   "sink": {"type": "stdout"}}}
EOF
check_invalid() { # file expected-message
  if "$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec3.json" \
      --alert-rules "$1" > "$WORK/bad.out" 2> "$WORK/bad.err"; then
    fail "3: invalid alert rules were accepted ($1)"
  fi
  grep -q "$2" "$WORK/bad.err" ||
    { cat "$WORK/bad.err" >&2; fail "3: refusal did not say '$2' ($1)"; }
  [ ! -s "$WORK/bad.out" ] || fail "3: an invalid rule wrote to stdout ($1)"
}
cat > "$WORK/bad-metric.json" <<'JSON'
{"rules": [{"name": "x", "metric": "no_such_metric", "op": ">", "threshold": 1}]}
JSON
check_invalid "$WORK/bad-metric.json" "unknown metric"
cat > "$WORK/bad-field.json" <<'JSON'
{"rules": [{"name": "x", "metric": "records_out", "op": ">", "threshold": 1, "window": "5m"}]}
JSON
check_invalid "$WORK/bad-field.json" 'unknown field "window"'
cat > "$WORK/bad-dup.json" <<'JSON'
{"rules": [
  {"name": "same", "metric": "records_out", "op": ">", "threshold": 1},
  {"name": "same", "metric": "records_in", "op": ">", "threshold": 1}
]}
JSON
check_invalid "$WORK/bad-dup.json" "duplicate rule name same"
cat > "$WORK/bad-batches.json" <<'JSON'
{"rules": [{"name": "x", "metric": "records_out", "op": ">", "threshold": 1, "for_batches": 0}]}
JSON
check_invalid "$WORK/bad-batches.json" "for_batches must be a positive integer"
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec3.json" \
  > "$WORK/plain.out" 2> "$WORK/plain.err" ||
  { tail -20 "$WORK/plain.err" >&2; fail "3: the no-alert baseline failed"; }
grep -q '^x$' "$WORK/plain.out" || { cat "$WORK/plain.out" >&2; fail "3: baseline data missing"; }
if grep -q '"event":"alert"' "$WORK/plain.err"; then
  cat "$WORK/plain.err" >&2
  fail "3: an alert line appeared without --alert-rules"
fi
pass "3. unknown metrics/fields, duplicate names and for_batches=0 are refused; no flag emits no alerts"

echo "E2E-P119-PIPELINE-ALERTS: $PASS passed"
