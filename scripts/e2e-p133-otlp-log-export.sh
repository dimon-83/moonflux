#!/bin/bash
# E2E-P133-OTLP-LOG-EXPORT: opt-in centralized diagnostics for long-running
# processes. warn()/note() lines are additionally queued and shipped as OTLP
# LogRecords over OTLP/HTTP JSON.
#
#   1. serve with --log-otlp-endpoint: the collector receives /v1/logs with
#      service.name=moonflux, scope moonflux.logs, logRecords carrying
#      severityText/body/attributes (moonflux.component=serve) and at least one
#      body naming the startup "moonflux serve listening" line; no OTLP JSON
#      leaks onto the process stdout.
#   2. sc with the same flag ships its own diagnostics (component=sc), so the
#      hook is not serve-only.
#   3. a collector answering HTTP 404 warns once on stderr ("OTLP log export
#      failed") and does not break the process: /healthz stays 200.
#   4. --log-otlp-timeout-ms without an endpoint, timeout 0 and an https
#      endpoint are refused at startup with named reasons.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p133.XXXXXX)"
PASS=0
PIDS=""
PORT="${MOONFLUX_P133_PORT:-18151}"

fail() { echo "E2E-P133-OTLP-LOG-EXPORT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P133-OTLP-LOG-EXPORT PASS: $*"; PASS=$((PASS + 1)); }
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
[ -f "$ROOT/scripts/http_mock.py" ] || fail "scripts/http_mock.py is missing"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
parse_port() { grep -F "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1; }
log_count() {
  python3 - "$WORK/requests.jsonl" <<'PY'
import json, sys
try:
    rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
except FileNotFoundError:
    rows = []
print(sum(1 for r in rows if r.get("path") == "/v1/logs"))
PY
}
wait_log_count() { # minimum
  local i=0 n=0
  while [ "$i" -lt 200 ]; do
    n="$(log_count 2>/dev/null || echo 0)"
    [ "$n" -ge "$1" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  echo "only $n /v1/logs request(s), wanted $1" >&2
  return 1
}
check_latest_logs() { # expected body substring, expected component
  python3 - "$WORK/requests.jsonl" "$1" "$2" <<'PY'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
logs = [r for r in rows if r.get("path") == "/v1/logs"]
assert logs, "no /v1/logs request was recorded"
row = logs[-1]
assert row["method"] == "POST", row
assert "application/json" in row["headers"].get("content-type", ""), row["headers"]
body = json.loads(row["body"])
resource_logs = body["resourceLogs"]
assert len(resource_logs) == 1, resource_logs
resource = resource_logs[0]["resource"]
attrs = {a["key"]: a["value"] for a in resource["attributes"]}
assert attrs["service.name"] == {"stringValue": "moonflux"}, attrs
scope = resource_logs[0]["scopeLogs"][0]
assert scope["scope"]["name"] == "moonflux.logs", scope["scope"]
records = scope["logRecords"]
assert records, "no log records in the export"
messages = []
for record in records:
    assert isinstance(record["timeUnixNano"], str), record
    assert record["severityText"] in ("INFO", "WARN"), record
    assert "stringValue" in record["body"], record
    messages.append(record["body"]["stringValue"])
    attr_map = {a["key"]: a["value"] for a in record["attributes"]}
    assert attr_map["moonflux.component"] == {"stringValue": sys.argv[3]}, attr_map
assert any(sys.argv[2] in m for m in messages), messages[:10]
PY
}

python3 scripts/http_mock.py --port "$PORT" --log "$WORK/requests.jsonl" \
  > "$WORK/mock.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/mock.log" "http mock listening" 150 ||
  { cat "$WORK/mock.log" >&2; fail "the OTLP collector peer did not start"; }

# ---- 1. serve ---------------------------------------------------------------
"$EXE" serve --listen 127.0.0.1:0 --metrics-listen 127.0.0.1:0 \
  --data-dir "$WORK/serve" \
  --log-otlp-endpoint "http://127.0.0.1:$PORT/v1/logs" \
  --log-otlp-timeout-ms 500 > "$WORK/serve.out" 2> "$WORK/serve.err" & PIDS="$PIDS $!"
wait_for "$WORK/serve.out" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.out" "$WORK/serve.err" >&2; fail "1: serve did not start"; }
wait_for "$WORK/serve.out" "metrics on http://" 150 ||
  { cat "$WORK/serve.out" "$WORK/serve.err" >&2; fail "1: serve metrics did not start"; }
wait_log_count 1 ||
  { cat "$WORK/serve.err" >&2; fail "1: serve never exported its diagnostics"; }
check_latest_logs "moonflux serve listening" "serve" ||
  { cat "$WORK/serve.err" >&2; fail "1: the OTLP log export lacks the serve startup line or the expected structure"; }
if grep -q "resourceLogs" "$WORK/serve.out" "$WORK/serve.err"; then
  fail "1: OTLP JSON leaked onto the process's own streams"
fi
pass "1. serve shipped its startup diagnostics as OTLP/HTTP JSON (component=serve)"

# ---- 2. sc ships its own diagnostics ----------------------------------------
BEFORE="$(log_count)"
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  --log-otlp-endpoint "http://127.0.0.1:$PORT/v1/logs" \
  --log-otlp-timeout-ms 500 > "$WORK/sc.out" 2> "$WORK/sc.err" & PIDS="$PIDS $!"
wait_for "$WORK/sc.out" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.out" "$WORK/sc.err" >&2; fail "2: sc did not start"; }
wait_log_count $((BEFORE + 1)) ||
  { cat "$WORK/sc.err" >&2; fail "2: sc never exported its diagnostics"; }
check_latest_logs "moonflux sc listening" "sc" ||
  { cat "$WORK/sc.err" >&2; fail "2: the OTLP log export lacks the sc startup line or component"; }
pass "2. sc uses the same opt-in exporter and marks its records component=sc"

# ---- 3. a failing collector warns once and the server stays healthy ---------
"$EXE" serve --listen 127.0.0.1:0 --metrics-listen 127.0.0.1:0 \
  --data-dir "$WORK/fail" \
  --log-otlp-endpoint "http://127.0.0.1:$PORT/no-logs" \
  --log-otlp-timeout-ms 200 > "$WORK/fail.out" 2> "$WORK/fail.err" & PIDS="$PIDS $!"
wait_for "$WORK/fail.out" "moonflux serve listening" 150 ||
  { cat "$WORK/fail.out" "$WORK/fail.err" >&2; fail "3: serve with a failing collector did not start"; }
wait_for "$WORK/fail.out" "metrics on http://" 150 ||
  { cat "$WORK/fail.out" "$WORK/fail.err" >&2; fail "3: serve with a failing collector has no metrics endpoint"; }
wait_for "$WORK/fail.err" "OTLP log export failed" 200 ||
  { cat "$WORK/fail.err" >&2; fail "3: the collector refusal was not warned"; }
FPORT="$(parse_port "$WORK/fail.out" 'metrics on http://')"
[ -n "$FPORT" ] || { cat "$WORK/fail.out" >&2; fail "3: could not parse the metrics port"; }
python3 - "$FPORT" <<'PY' || { cat "$WORK/fail.err" >&2; fail "3: serve was unhealthy after a failed log export"; }
import sys, urllib.request
body = urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/healthz", timeout=5).read().decode()
assert '"ok"' in body or '"status":"ok"' in body or "ok" in body, body
PY
sleep 2.2
COUNT="$(grep -c "OTLP log export failed" "$WORK/fail.err" || true)"
[ "$COUNT" -eq 1 ] ||
  { cat "$WORK/fail.err" >&2; fail "3: export failures should warn once, saw $COUNT line(s)"; }
pass "3. a failing collector warns once and the server keeps serving"

# ---- 4. startup validation ---------------------------------------------------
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
expect_reject "a timeout without an endpoint" "requires --log-otlp-endpoint" \
  "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad1" --log-otlp-timeout-ms 100
expect_reject "log-otlp-timeout-ms 0" "positive integer" \
  "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad2" \
  --log-otlp-endpoint "http://127.0.0.1:$PORT/v1/logs" --log-otlp-timeout-ms 0
expect_reject "an https log endpoint" "must use http://" \
  "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad3" \
  --log-otlp-endpoint "https://127.0.0.1:$PORT/v1/logs"
pass "4. invalid OTLP log settings are refused at startup with named reasons"

echo "E2E-P133-OTLP-LOG-EXPORT: $PASS passed"
