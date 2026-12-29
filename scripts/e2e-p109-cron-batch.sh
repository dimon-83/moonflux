#!/bin/bash
# E2E-P109-CRON-BATCH: scheduled batch tasks + incremental source cursors.
#
# The feature is "cron decides WHEN a bounded run starts; the source cursor
# decides WHERE that run resumes" — and the kernel still reads no clock.
# Covered:
#   1  cron apply validation + runner fires a task on its matching UTC minute,
#      exactly once, and does NOT apply restart:always after it exits 0
#   2  HTTP cursor: {cursor} placeholder + field max, persisted per task,
#      advancing only after a successful sink flush (sink failure keeps it)
#   3  file offset cursor: resume at the stored byte offset, append reads only
#      new complete lines (partial trailing line left), shrink refused by default
#   4  group drain (--drain, which a scheduled task's runner passes): one
#      bounded pass to the observed high watermark, commits, exits; the next
#      run resumes from committed offsets
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/cli/cli.exe}"
WORK="$(mktemp -d /tmp/moonflux-p109.XXXXXX)"
PORT="${MOONFLUX_P109_PORT:-19960}"
SC_PORT="${MOONFLUX_P109_SC_PORT:-19971}"
METRICS_PORT="${MOONFLUX_P109_METRICS_PORT:-19972}"
NODE_PORT="${MOONFLUX_P109_NODE_PORT:-19973}"
PASS=0
PIDS=()

fail() {
  echo "E2E-P109-CRON-BATCH FAIL: $*" >&2
  [ -f "$WORK/http.log" ] && { echo "--- http log ---" >&2; tail -20 "$WORK/http.log" >&2; }
  exit 1
}
pass() { echo "E2E-P109-CRON-BATCH PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  if pgrep -f "$WORK" > /dev/null 2>&1; then
    echo "WARNING: process(es) still reference $WORK:" >&2
    pgrep -fl "$WORK" >&2
  fi
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
release() { trap - EXIT; cleanup; }

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_listen() { # port tenths
  local port="$1" tenths="${2:-80}" i=0
  while [ "$i" -lt "$tenths" ]; do
    lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_file_contains() { # file pattern tenths
  local file="$1" pat="$2" n="${3:-100}" i=0
  while [ "$i" -lt "$n" ]; do
    [ -f "$file" ] && grep -q "$pat" "$file" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}

# ---- local HTTP fixture: incremental rows + a failing sink endpoint ------
cat > "$WORK/http_fixture.py" <<'PY'
import http.server, urllib.parse, sys
log_path = sys.argv[2]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(self.path + "\n")
        p = urllib.parse.urlparse(self.path)
        if p.path == "/fail":
            body = b"nope\n"
            self.send_response(500)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        q = urllib.parse.parse_qs(p.query)
        since = q.get("since", [""])[0]
        rows = {
            "": ["2026-01-02", "2026-01-03"],
            "2026-01-01": ["2026-01-02", "2026-01-03"],
            "2026-01-03": ["2026-01-04"],
            "2026-01-04": [],
        }.get(since, ["2026-01-05"])
        body = "".join(
            '{"id":%d,"updated_at":"%s"}\n' % (i, u) for i, u in enumerate(rows)
        ).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(self.path + "\n")
        body = b"nope\n"
        self.send_response(500)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a): pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY
python3 "$WORK/http_fixture.py" "$PORT" "$WORK/http.log" > "$WORK/http.out" 2>&1 &
HTTP_PID=$!
PIDS+=("$HTTP_PID")
wait_listen "$PORT" || { cat "$WORK/http.out"; fail "http fixture did not start"; }

# ---- 1. cron: apply validation + runner fires on the matching minute ------
printf 'hello-cron\n' > "$WORK/cron-in.txt"
make_cron_set() { # out schedule
  python3 - "$1" "$2" "$WORK" <<'PY'
import json, sys
out, cron, work = sys.argv[1:]
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "cron-job"},
    "spec": {
        "source": {"type": "file", "path": work + "/cron-in.txt"},
        "topic": {"name": "cron-job-in"},
        "transforms": [],
        "sink": {"type": "stdout"},
    },
}
doc = {"pipelines": [{
    "pipeline": "cron-job",
    "restart": "always",
    "schedule": cron,
    "spec": spec,
}]}
json.dump(doc, open(out, "w", encoding="utf-8"))
PY
}
make_cron_set "$WORK/bad.json" "61 * * * *"
if "$EXE" pipeline apply -f "$WORK/bad.json" --set --data-dir "$WORK/d-bad" \
  > "$WORK/bad.out" 2> "$WORK/bad.err"; then
  fail "1: an invalid schedule was accepted"
fi
grep -q "schedule" "$WORK/bad.err" ||
  { cat "$WORK/bad.err" >&2; fail "1: refusal does not mention schedule"; }

# compute the CURRENT UTC minute right before starting the runner (avoid the
# minute rolling over between computing the expression and the runner tick)
sec=$(date -u +%S)
if [ "$sec" -ge 57 ]; then
  sleep $((60 - sec + 1))
fi
CRON="$(date -u '+%-M %-H * * *')"
make_cron_set "$WORK/set.json" "$CRON"
"$EXE" pipeline apply -f "$WORK/set.json" --set --data-dir "$WORK/d-cron" \
  > "$WORK/apply.out" 2> "$WORK/apply.err" ||
  { cat "$WORK/apply.err" >&2; fail "1: scheduled task apply failed"; }
grep -q "$CRON" "$WORK/d-cron/topology.json" ||
  fail "1: schedule was not stored in the task document"

"$EXE" runner --data-dir "$WORK/d-cron" --cli "$EXE" \
  > "$WORK/runner.out" 2> "$WORK/runner.err" &
RUNNER_PID=$!
PIDS+=("$RUNNER_PID")
wait_file_contains "$WORK/runner.out" "hello-cron" 150 ||
  { tail -20 "$WORK/runner.err" >&2; fail "1: the scheduled task did not fire on its matching minute"; }
# restart:always must NOT respawn a scheduled batch after its clean exit
sleep 2
[ "$(grep -c 'hello-cron' "$WORK/runner.out")" = "1" ] ||
  { cat "$WORK/runner.out" >&2; fail "1: scheduled task ran more than once / was restarted"; }
grep -q "scheduled task waits for the next matching minute" "$WORK/runner.err" ||
  { tail -20 "$WORK/runner.err" >&2; fail "1: runner did not report the scheduled exit"; }
kill -TERM "$RUNNER_PID" 2>/dev/null; wait "$RUNNER_PID" 2>/dev/null
# the supervisor's own skipped-tick record lives in a runner-owned file (the
# run-log topic keeps its single writer: the task child), and task logs merges it
printf 'runner: cron-job skipped: previous run still active (schedule * * * * *)\n' \
  >> "$WORK/d-cron/logs/cron-job.runner.log"
LOGS=$("$EXE" task logs --name cron-job --data-dir "$WORK/d-cron" 2>/dev/null)
echo "$LOGS" | grep -q "runner log" ||
  { echo "$LOGS" | head -8; fail "1: task logs does not show the runner log"; }
echo "$LOGS" | grep -q "skipped: previous run still active" ||
  { echo "$LOGS" | head -8; fail "1: task logs does not show the skipped tick"; }
echo "$LOGS" | grep -q "run-log events" ||
  fail "1: task logs no longer shows the run-log after adding the runner log"
pass "1. cron: bad expression refused; current-minute schedule fired once; restart:always ignored; task logs merges runner skip log"

# ---- 2. HTTP cursor: incremental field max + sink-failure safety ---------
cat > "$WORK/http-cursor.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"http-cursor"},
 "spec":{"source":{"type":"http","url":"http://127.0.0.1:$PORT/rows?since={cursor}",
  "cursor":{"field":"updated_at","initial":"2026-01-01"}},
 "topic":{"name":"http-cursor-in"},"transforms":[],"sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline run --data-dir "$WORK/d-http" --spec "$WORK/http-cursor.json" \
  > "$WORK/http1.out" 2> "$WORK/http1.err" ||
  { tail -10 "$WORK/http1.err" >&2; fail "2: first HTTP cursor run failed"; }
grep -q '"updated_at":"2026-01-02"' "$WORK/http1.out" || fail "2: first run missed the first incremental row"
grep -q '"updated_at":"2026-01-03"' "$WORK/http1.out" || fail "2: first run missed the second incremental row"
python3 - "$WORK/d-http/cursors/http-cursor.json" "2026-01-03" <<'PY' || fail "2: cursor after first run is wrong"
import json, sys
d = json.load(open(sys.argv[1]))
assert d == {"v": 1, "cursors": {"source": sys.argv[2]}}, d
PY

"$EXE" pipeline run --data-dir "$WORK/d-http" --spec "$WORK/http-cursor.json" \
  > "$WORK/http2.out" 2> "$WORK/http2.err" ||
  { tail -10 "$WORK/http2.err" >&2; fail "2: second HTTP cursor run failed"; }
grep -q '"updated_at":"2026-01-04"' "$WORK/http2.out" || fail "2: second run did not resume from the stored cursor"
if grep -q '"updated_at":"2026-01-02"' "$WORK/http2.out"; then fail "2: second run replayed an old row"; fi
python3 - "$WORK/d-http/cursors/http-cursor.json" "2026-01-04" <<'PY' || fail "2: cursor after second run is wrong"
import json, sys
d = json.load(open(sys.argv[1]))
assert d == {"v": 1, "cursors": {"source": sys.argv[2]}}, d
PY

"$EXE" pipeline run --data-dir "$WORK/d-http" --spec "$WORK/http-cursor.json" \
  > "$WORK/http3.out" 2> "$WORK/http3.err" ||
  { tail -10 "$WORK/http3.err" >&2; fail "2: third HTTP cursor run failed"; }
[ ! -s "$WORK/http3.out" ] || fail "2: third run (no new data) produced output"
grep -q "since=2026-01-03" "$WORK/http.log" || fail "2: second request did not carry the stored cursor"
grep -q "since=2026-01-04" "$WORK/http.log" || fail "2: third request did not carry the advanced cursor"

# sink failure: the batch is retried, the cursor must NOT advance
cat > "$WORK/http-fail.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"http-cursor-fail"},
 "spec":{"source":{"type":"http","url":"http://127.0.0.1:$PORT/rows?since={cursor}",
  "cursor":{"field":"updated_at","initial":"2026-01-01"}},
 "topic":{"name":"http-cursor-fail-in"},"transforms":[],
 "sink":{"type":"http","url":"http://127.0.0.1:$PORT/fail"}}}
JSON
"$EXE" pipeline run --data-dir "$WORK/d-http-fail" --spec "$WORK/http-fail.json" \
  > "$WORK/httpfail.out" 2> "$WORK/httpfail.err" &
FAIL_PID=$!
PIDS+=("$FAIL_PID")
wait_file_contains "$WORK/http.log" "/fail" 100 || fail "2: the failing sink was never called"
sleep 0.5
kill -TERM "$FAIL_PID" 2>/dev/null
wait "$FAIL_PID" 2>/dev/null
[ ! -f "$WORK/d-http-fail/cursors/http-cursor-fail.json" ] ||
  fail "2: cursor advanced even though the sink failed"
pass "2. HTTP cursor: since={cursor} advanced only by field max; sink failure left the cursor untouched"

# ---- 3. file offset cursor ------------------------------------------------
printf 'a\nb\n' > "$WORK/append.jsonl"
cat > "$WORK/file-cursor.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"file-cursor"},
 "spec":{"source":{"type":"file","path":"$WORK/append.jsonl","cursor":{"mode":"offset"}},
 "topic":{"name":"file-cursor-in"},"transforms":[],"sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline run --data-dir "$WORK/d-file" --spec "$WORK/file-cursor.json" \
  > "$WORK/file1.out" 2> "$WORK/file1.err" ||
  { tail -10 "$WORK/file1.err" >&2; fail "3: first file cursor run failed"; }
[ "$(cat "$WORK/file1.out")" = "$(printf 'a\nb')" ] ||
  { cat "$WORK/file1.out" >&2; fail "3: first file run output is wrong"; }
printf 'c\n' >> "$WORK/append.jsonl"
"$EXE" pipeline run --data-dir "$WORK/d-file" --spec "$WORK/file-cursor.json" \
  > "$WORK/file2.out" 2> "$WORK/file2.err" ||
  { tail -10 "$WORK/file2.err" >&2; fail "3: second file cursor run failed"; }
[ "$(cat "$WORK/file2.out")" = "c" ] ||
  { cat "$WORK/file2.out" >&2; fail "3: second file run did not read only the appended line"; }

# a trailing partial line is not consumed until its newline arrives
printf 'd' >> "$WORK/append.jsonl"
"$EXE" pipeline run --data-dir "$WORK/d-file" --spec "$WORK/file-cursor.json" \
  > "$WORK/file3.out" 2> "$WORK/file3.err" ||
  { tail -10 "$WORK/file3.err" >&2; fail "3: partial-line run failed"; }
[ ! -s "$WORK/file3.out" ] || fail "3: a partial trailing line was delivered"
printf '\n' >> "$WORK/append.jsonl"
"$EXE" pipeline run --data-dir "$WORK/d-file" --spec "$WORK/file-cursor.json" \
  > "$WORK/file4.out" 2> "$WORK/file4.err" ||
  { tail -10 "$WORK/file4.err" >&2; fail "3: completed-line run failed"; }
[ "$(cat "$WORK/file4.out")" = "d" ] || fail "3: the completed line was not delivered"

# shrinking the file is refused by default and leaves the cursor alone
printf 'x\ny\n' > "$WORK/append.jsonl"
if "$EXE" pipeline run --data-dir "$WORK/d-file" --spec "$WORK/file-cursor.json" \
  > "$WORK/file5.out" 2> "$WORK/file5.err"; then
  fail "3: shrinking the file was accepted with on_rotate=refuse"
fi
grep -q "shorter than stored offset" "$WORK/file5.err" ||
  { tail -10 "$WORK/file5.err" >&2; fail "3: shrink refusal does not name the short file"; }
pass "3. file cursor: byte-offset resume, append-only, partial line kept, shrink refused"

# ---- 4. group source drain mode ------------------------------------------
SC="127.0.0.1:$SC_PORT"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" --metrics-listen "127.0.0.1:$METRICS_PORT" \
  > "$WORK/sc.log" 2>&1 &
SC_PID=$!
PIDS+=("$SC_PID")
wait_listen "$SC_PORT" || { cat "$WORK/sc.log"; fail "4: control plane did not start"; }
"$EXE" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$WORK/n1" --sc "$SC" \
  > "$WORK/n1.log" 2>&1 &
NODE_PID=$!
PIDS+=("$NODE_PID")
wait_listen "$NODE_PORT" || { cat "$WORK/n1.log"; fail "4: data node did not start"; }
for _ in $(seq 1 60); do
  "$EXE" cluster nodes --remote "$SC" 2>/dev/null | grep -q "n1" && break
  sleep 0.2
done
for t in drain-in drain-out; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 --remote "$SC" \
    > /dev/null 2>&1 || { cat "$WORK/sc.log"; fail "4: declaring $t failed"; }
done
for _ in $(seq 1 60); do
  [ -n "$("$EXE" cluster leader --topic drain-in --remote "$SC" 2>/dev/null)" ] && break
  sleep 0.2
done
IN_LEADER="$("$EXE" cluster leader --topic drain-in --remote "$SC" 2>/dev/null)"
[ -n "$IN_LEADER" ] || fail "4: drain-in has no host"

cat > "$WORK/drain.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"drain-job"},
 "spec":{"source":{"type":"group","name":"drain-in","group":"drainers"},
 "topic":{"name":"drain-in"},"transforms":[],"sink":{"type":"stdout"}}}
JSON

run_drain() { # out err -> exit code
  "$EXE" pipeline run --name drain-job --control "$SC" --spec "$WORK/drain.json" --drain \
    > "$1" 2> "$2" &
  local pid=$! i=0
  while [ "$i" -lt 100 ] && kill -0 "$pid" 2>/dev/null; do sleep 0.1; i=$((i + 1)); done
  if kill -0 "$pid" 2>/dev/null; then
    kill -9 "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
    return 124
  fi
  wait "$pid" 2>/dev/null
  return $?
}

printf 'first\nsecond\n' > "$WORK/d1.txt"
"$EXE" produce --topic drain-in --file "$WORK/d1.txt" --remote "$IN_LEADER" > /dev/null 2>&1 ||
  fail "4: producing the first two records failed"
run_drain "$WORK/drain1.out" "$WORK/drain1.err" || { tail -10 "$WORK/drain1.err" >&2; fail "4: first drain run failed or hung"; }
grep -q "first" "$WORK/drain1.out" && grep -q "second" "$WORK/drain1.out" ||
  { cat "$WORK/drain1.out" "$WORK/drain1.err" >&2; fail "4: first drain did not deliver both records"; }

printf 'third\n' > "$WORK/d2.txt"
"$EXE" produce --topic drain-in --file "$WORK/d2.txt" --remote "$IN_LEADER" > /dev/null 2>&1 ||
  fail "4: producing the third record failed"
run_drain "$WORK/drain2.out" "$WORK/drain2.err" || { tail -10 "$WORK/drain2.err" >&2; fail "4: second drain run failed or hung"; }
grep -q "third" "$WORK/drain2.out" || fail "4: second drain missed the new record"
if grep -q "first" "$WORK/drain2.out"; then fail "4: second drain replayed committed records"; fi

run_drain "$WORK/drain3.out" "$WORK/drain3.err" || { tail -10 "$WORK/drain3.err" >&2; fail "4: idle drain run failed or hung"; }
[ ! -s "$WORK/drain3.out" ] || fail "4: idle drain produced output"
pass "4. group drain: bounded pass to HW, commits and exits, next run resumes from committed offsets"

echo "E2E-P109-CRON-BATCH done: $PASS/4"
release
