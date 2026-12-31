#!/bin/bash
# E2E-P131-PIPELINE-TOPIC-BACKLOG: pipeline run publishes known unread records
# for its main topic source. The number is the leader/log end minus the
# consumer's next offset; a failing sink stalls delivery long enough to observe
# the non-zero backlog without a race.
#
#   1. local topic source: 5 records, a failing HTTP sink blocks delivery; the
#      pipeline /metrics gauge `moonflux_pipeline_topic_backlog_records` is 5.
#   2. cluster topic source: the same 5-record topic read through a data node;
#      the gauge is 5, which only works if the fetch reply carried the leader's
#      high-watermark tail.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p131.XXXXXX)"
PASS=0
PIDS=""
RUN_PID=""

stop_run() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$RUN_PID" ] && wait "$RUN_PID" 2>/dev/null || true
  RUN_PID=""
}
fail() { echo "E2E-P131-PIPELINE-TOPIC-BACKLOG FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P131-PIPELINE-TOPIC-BACKLOG PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  stop_run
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
parse_port() { # file marker
  grep -F "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1
}
scrape_metric() { # url name
  python3 - "$1" "$2" <<'PY'
import sys, urllib.request
try:
    body = urllib.request.urlopen(sys.argv[1], timeout=5).read().decode()
except Exception as error:
    print(f"ERR {error}")
    raise SystemExit
for line in body.splitlines():
    if line.startswith(sys.argv[2] + " "):
        print(line.split()[1])
        raise SystemExit
print("MISSING")
PY
}
wait_gauge() { # url name expected
  local i=0 value
  while [ "$i" -lt 200 ]; do
    value="$(scrape_metric "$1" "$2" 2>/dev/null || true)"
    [ "$value" = "$3" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  echo "last $2=$value (wanted $3)" >&2
  return 1
}
produce_n() { # remote-or-empty data-dir-or-empty topic count
  local remote="$1" dir="$2" topic="$3" count="$4" file="$WORK/in.jsonl"
  : > "$file"
  for i in $(seq 1 "$count"); do
    printf 'p-%s\n' "$i" >> "$file"
  done
  if [ -n "$remote" ]; then
    "$EXE" produce --topic "$topic" --file "$file" --remote "$remote" \
      > "$WORK/produce.out" 2>&1
  else
    "$EXE" produce --topic "$topic" --file "$file" --data-dir "$dir" \
      > "$WORK/produce.out" 2>&1
  fi || { cat "$WORK/produce.out" >&2; fail "produce to $topic failed"; }
}

MOCK_PORT="${MOONFLUX_P131_MOCK_PORT:-18141}"
python3 scripts/http_mock.py --port "$MOCK_PORT" --log "$WORK/requests.jsonl" \
  > "$WORK/mock.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/mock.log" "http mock listening" 150 ||
  { cat "$WORK/mock.log" >&2; fail "the failing sink peer did not start"; }

cat > "$WORK/local.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p131-local"},
 "spec":{"source":{"type":"topic","name":"p131-in","from":"beginning"},
  "topic":{"name":"p131-in"},"transforms":[],
  "sink":{"type":"http","url":"http://127.0.0.1:$MOCK_PORT/fail"}}}
JSON
cat > "$WORK/cluster.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p131-cluster"},
 "spec":{"source":{"type":"topic","name":"p131-cluster-in","from":"beginning"},
  "topic":{"name":"p131-cluster-in"},"transforms":[],
  "sink":{"type":"http","url":"http://127.0.0.1:$MOCK_PORT/fail"}}}
JSON

# ---- 1. local topic source -------------------------------------------------
produce_n "" "$WORK/local" p131-in 5
"$EXE" pipeline run --data-dir "$WORK/local" --spec "$WORK/local.json" \
  --metrics-listen 127.0.0.1:0 > "$WORK/local.out" 2> "$WORK/local.err" & RUN_PID=$!
wait_for "$WORK/local.err" "metrics on http://" 150 ||
  { cat "$WORK/local.err" >&2; fail "1: local pipeline metrics did not start"; }
MPORT="$(parse_port "$WORK/local.err" 'metrics on http://')"
[ -n "$MPORT" ] || { cat "$WORK/local.err" >&2; fail "1: could not parse the local metrics port"; }
wait_gauge "http://127.0.0.1:$MPORT/metrics" moonflux_pipeline_topic_backlog_records 5 ||
  { cat "$WORK/local.err" >&2; fail "1: local topic backlog did not equal 5"; }
stop_run
pass "1. local topic source reports five unread records while its sink is failing"

# ---- 2. cluster topic source ----------------------------------------------
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "2: sc did not start"; }
SC="127.0.0.1:$(parse_port "$WORK/sc.log" 'moonflux sc listening')"
"$EXE" spu --id p131-node --listen 127.0.0.1:0 --data-dir "$WORK/spu" \
  --sc "$SC" > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log" >&2; fail "2: spu did not start"; }
NODES=""
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in *p131-node*) break ;; esac
  sleep 0.25
done
case "$NODES" in *p131-node*) ;; *) cat "$WORK/sc.log" >&2; fail "2: spu did not register"; ;; esac
"$EXE" topic create --name p131-cluster-in --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out" >&2; fail "2: topic create failed"; }
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic p131-cluster-in --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log" >&2; fail "2: the topic has no leader"; }
produce_n "$LEADER" "" p131-cluster-in 5
mkdir -p "$WORK/crun"
(
  cd "$WORK/crun" || exit 1
  exec "$EXE" pipeline run --spec "$WORK/cluster.json" --control "$SC" \
    --metrics-listen 127.0.0.1:0 > "$WORK/cluster.out" 2> "$WORK/cluster.err"
) & RUN_PID=$!
wait_for "$WORK/cluster.err" "metrics on http://" 150 ||
  { cat "$WORK/cluster.err" >&2; fail "2: cluster pipeline metrics did not start"; }
CMPORT="$(parse_port "$WORK/cluster.err" 'metrics on http://')"
[ -n "$CMPORT" ] || { cat "$WORK/cluster.err" >&2; fail "2: could not parse the cluster metrics port"; }
wait_gauge "http://127.0.0.1:$CMPORT/metrics" moonflux_pipeline_topic_backlog_records 5 ||
  { cat "$WORK/cluster.err" >&2; fail "2: cluster topic backlog did not equal 5 (missing watermark tail?)"; }
stop_run
pass "2. cluster topic source reads the leader's high-watermark tail and reports five unread records"

echo "E2E-P131-PIPELINE-TOPIC-BACKLOG: $PASS passed"
