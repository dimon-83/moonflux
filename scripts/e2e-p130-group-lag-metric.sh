#!/bin/bash
# E2E-P130-GROUP-LAG-METRIC: the coordinator /metrics exposes the total unread
# records for committed consumer groups, derived from authority at scrape time.
#
#   1. standalone serve: produce 5 records, consume and commit them as a group,
#      produce 3 more, and the gauge `moonflux_group_lag_records` becomes 3
#      (local log end minus committed offset). No group name is a label.
#   2. SC + a registered spu: the same committed offset and a later top-up,
#      but the gauge reads the leader's per-partition LEO reported by the node
#      table; it converges to 3 without the SC opening any data log.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p130.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P130-GROUP-LAG-METRIC FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P130-GROUP-LAG-METRIC PASS: $*"; PASS=$((PASS + 1)); }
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
scrape_metric() { # metrics-url name -> value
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
wait_gauge() { # metrics-url name expected
  local i=0 value
  while [ "$i" -lt 200 ]; do
    value="$(scrape_metric "$1" "$2" 2>/dev/null || true)"
    [ "$value" = "$3" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  echo "last $2=$value (wanted $3)" >&2
  return 1
}
produce_n() { # remote topic prefix count
  local remote="$1" topic="$2" prefix="$3" count="$4" file="$WORK/in.jsonl"
  : > "$file"
  for i in $(seq 1 "$count"); do
    printf '%s-%s\n' "$prefix" "$i" >> "$file"
  done
  "$EXE" produce --topic "$topic" --file "$file" --remote "$remote" \
    > "$WORK/produce.out" 2>&1 ||
    { cat "$WORK/produce.out" >&2; fail "produce to $topic failed"; }
}

# ---- 1. standalone serve -------------------------------------------------
"$EXE" serve --listen 127.0.0.1:0 --metrics-listen 127.0.0.1:0 \
  --data-dir "$WORK/serve" > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log" >&2; fail "1: serve did not start"; }
wait_for "$WORK/serve.log" "metrics on http://" 150 ||
  { cat "$WORK/serve.log" >&2; fail "1: serve metrics did not start"; }
SERVE="127.0.0.1:$(parse_port "$WORK/serve.log" 'moonflux serve listening')"
MPORT="$(parse_port "$WORK/serve.log" 'metrics on http://')"
[ -n "$MPORT" ] || { cat "$WORK/serve.log" >&2; fail "1: could not parse the metrics port"; }

produce_n "$SERVE" lag-in a 5
"$EXE" consume --topic lag-in --group lag-g --member m1 --remote "$SERVE" \
  > "$WORK/serve-consume.out" 2> "$WORK/serve-consume.err" ||
  { cat "$WORK/serve-consume.err" >&2; fail "1: the group consumer did not finish"; }
[ "$(cut -f4 "$WORK/serve-consume.out" | grep -c '^a-')" -eq 5 ] ||
  { cat "$WORK/serve-consume.out" >&2; fail "1: the group consumer did not read the five records"; }
"$EXE" group describe --name lag-g --remote "$SERVE" \
  > "$WORK/serve-group.out" 2>&1 ||
  { cat "$WORK/serve-group.out" >&2; fail "1: group describe failed"; }
grep -q $'committed=5\t' "$WORK/serve-group.out" ||
  { cat "$WORK/serve-group.out" >&2; fail "1: the group did not commit offset 5"; }
produce_n "$SERVE" lag-in b 3
wait_gauge "http://127.0.0.1:$MPORT/metrics" moonflux_group_lag_records 3 ||
  { cat "$WORK/serve.log" >&2; fail "1: serve group lag did not converge to 3"; }
curl -sf "http://127.0.0.1:$MPORT/metrics" > "$WORK/serve-metrics.txt" 2>/dev/null || true
grep -q "moonflux_group_lag_records 3" "$WORK/serve-metrics.txt" ||
  { cat "$WORK/serve-metrics.txt" >&2; fail "1: the service metrics body lacks the lag gauge"; }
! grep -Eq "moonflux_group_lag_records\{[^}]*lag-g" "$WORK/serve-metrics.txt" ||
  { cat "$WORK/serve-metrics.txt" >&2; fail "1: a group name became a metric label"; }
pass "1. serve publishes committed group lag from its local log (5 committed + 3 new -> 3)"

# ---- 2. SC + spu ---------------------------------------------------------
"$EXE" sc --listen 127.0.0.1:0 --metrics-listen 127.0.0.1:0 \
  --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "2: sc did not start"; }
wait_for "$WORK/sc.log" "metrics on http://" 150 ||
  { cat "$WORK/sc.log" >&2; fail "2: sc metrics did not start"; }
SC="127.0.0.1:$(parse_port "$WORK/sc.log" 'moonflux sc listening')"
SCMPORT="$(parse_port "$WORK/sc.log" 'metrics on http://')"
[ -n "$SCMPORT" ] || { cat "$WORK/sc.log" >&2; fail "2: could not parse the SC metrics port"; }
"$EXE" spu --id lag-node --listen 127.0.0.1:0 --data-dir "$WORK/spu" \
  --sc "$SC" > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log" >&2; fail "2: spu did not start"; }
NODES=""
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
  case "$NODES" in *lag-node*) break ;; esac
  sleep 0.25
done
case "$NODES" in *lag-node*) ;; *) cat "$WORK/sc.log" >&2; fail "2: spu did not register"; ;; esac
"$EXE" topic create --name lag-sc --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out" >&2; fail "2: topic create failed"; }
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic lag-sc --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log" >&2; fail "2: lag-sc has no leader"; }
produce_n "$LEADER" lag-sc c 5
"$EXE" consume --topic lag-sc --group lag-sc-g --member m1 --remote "$SC" \
  > "$WORK/sc-consume.out" 2> "$WORK/sc-consume.err" ||
  { cat "$WORK/sc-consume.err" >&2; fail "2: the cluster group consumer did not finish"; }
[ "$(cut -f4 "$WORK/sc-consume.out" | grep -c '^c-')" -eq 5 ] ||
  { cat "$WORK/sc-consume.out" >&2; fail "2: the cluster group did not read five records"; }
"$EXE" group describe --name lag-sc-g --remote "$SC" \
  > "$WORK/sc-group.out" 2>&1 ||
  { cat "$WORK/sc-group.out" >&2; fail "2: group describe failed"; }
grep -q $'committed=5\t' "$WORK/sc-group.out" ||
  { cat "$WORK/sc-group.out" >&2; fail "2: the cluster group did not commit offset 5"; }
produce_n "$LEADER" lag-sc d 3
wait_gauge "http://127.0.0.1:$SCMPORT/metrics" moonflux_group_lag_records 3 ||
  { cat "$WORK/sc.log" >&2; fail "2: SC group lag did not converge to 3"; }
pass "2. SC publishes group lag from the leader's reported per-partition LEO"

echo "E2E-P130-GROUP-LAG-METRIC: $PASS passed"
