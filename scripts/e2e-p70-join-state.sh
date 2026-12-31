#!/bin/bash
# E2E-P70-JOIN-STATE: durable join state on spec.state.topic.
#
# Run 1: left HTTP poller yields a@1000; right file has a@1500; window 2000.
#        join emits the match and commits the join buffers + watermark.
#        The run is stopped while the HTTP source is still quiet (not exhausted).
# Then the right file is emptied.
# Run 2: left HTTP poller yields a@3000. Only the restored join state still
#        has right a@1500, so a match with r=1500 proves the state survived
#        the process boundary (without persistence there is no right side).
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p70.XXXXXX)"
PASS=0
SERVER_PID=""
PID=""

fail() { echo "E2E-P70-JOIN-STATE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P70-JOIN-STATE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$PID" ] && kill "$PID" 2>/dev/null || true
  [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/server.py" <<'PY'
import http.server, pathlib, sys
work = pathlib.Path(sys.argv[1])
sent = {}
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        phase = (work / "phase").read_text().strip()
        body = ""
        if phase not in sent:
            sent[phase] = True
            body = '{"id":"a","ts":1000}\n' if phase == "1" else '{"id":"a","ts":3000}\n'
        data = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    def log_message(self, *args):
        pass
srv = http.server.HTTPServer(("127.0.0.1", 0), H)
(work / "port").write_text(str(srv.server_address[1]))
srv.serve_forever()
PY
echo 1 > "$WORK/phase"
python3 "$WORK/server.py" "$WORK" > "$WORK/server.log" 2>&1 &
SERVER_PID=$!
for _ in $(seq 1 50); do
  [ -f "$WORK/port" ] && break
  sleep 0.1
done
PORT="$(cat "$WORK/port" 2>/dev/null || true)"
[ -n "$PORT" ] || { cat "$WORK/server.log" >&2; fail "test HTTP server did not write its port"; }

printf '{"id":"a","ts":1500}\n' > "$WORK/right.jsonl"
cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p70-join-state"},
  "spec": {
    "source": {"type": "http", "url": "http://127.0.0.1:$PORT/left", "interval_ms": 200},
    "sources": {"rights": {"type": "file", "path": "$WORK/right.jsonl"}},
    "topic": {"name": "p70-in"},
    "state": {"topic": "p70-join-state"},
    "transforms": [
      {"type": "join", "right": "rights", "how": "inner",
       "on": "left.payload.id == right.payload.id", "window_ms": 2000,
       "left_key": "payload.id", "right_key": "payload.id",
       "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
      {"type": "mbel-record", "project": {
        "l": "payload.left.ts", "r": "payload.right.ts"
      }}
    ],
    "sink": {"type": "stdout"}
  }
}
JSON

wait_line() { # $1 = output file, $2 = label
  local i=0
  while [ "$i" -lt 60 ]; do
    if [ -s "$1" ]; then
      return 0
    fi
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

# ---- run 1: match a@1000 with a@1500, then stop while the poller is quiet ----
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out1.txt" 2> "$WORK/err1.txt" &
PID=$!
wait_line "$WORK/out1.txt" "run 1" || { kill "$PID" 2>/dev/null || true; tail -10 "$WORK/err1.txt" >&2; fail "run 1 produced no output"; }
grep -q '{"l":1000,"r":1500}' "$WORK/out1.txt" || { cat "$WORK/out1.txt" >&2; kill "$PID" 2>/dev/null || true; fail "run 1 did not emit the join match"; }
# give the loop time to commit the state (sink already flushed before commit)
sleep 0.6
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
pass "run 1 emitted the live join match (l=1000, r=1500) and committed join buffers to the state topic"

# ---- run 2: empty the right file; only restored state has the right row ----
: > "$WORK/right.jsonl"
echo 2 > "$WORK/phase"
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/out2.txt" 2> "$WORK/err2.txt" &
PID=$!
wait_line "$WORK/out2.txt" "run 2" || { kill "$PID" 2>/dev/null || true; tail -10 "$WORK/err2.txt" >&2; fail "run 2 produced no output"; }
grep -q '{"l":3000,"r":1500}' "$WORK/out2.txt" || { cat "$WORK/out2.txt" >&2; kill "$PID" 2>/dev/null || true; fail "run 2 did not match the restored right row"; }
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
pass "run 2 matched left a@3000 with the restored right a@1500 after the right file became empty"

echo "E2E-P70-JOIN-STATE: $PASS passed"
