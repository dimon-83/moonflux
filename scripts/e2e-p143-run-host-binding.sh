#!/bin/bash
# E2E-P143-RUN-HOST-BINDING: a scheduled task's run report must come from
# the address and data directory its owning worker announced in its beat.
#
#   1. authenticated SC with a scheduled runner: relay-r is owned by worker-a
#      and its run appears with state running; the wide row carries a
#      non-empty address and exactly the worker's data dir.
#   2. an independent probe reports relay-r with a wrong address, and again
#      with the right address but a wrong data_dir: both are refused with code
#      10 naming the worker's announced host, and neither run id appears.
#   3. the same probe with the announced host and data dir is accepted (this
#      binds the host, not the run's identity); a task no worker owns is still
#      accepted with arbitrary placement, and the legitimate run keeps
#      reporting as running afterwards.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/mfs_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p143.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P143_SC_PORT:-19965}"
SPU_PORT="${MOONFLUX_P143_SPU_PORT:-19966}"
TOKEN="root-token-123456"
NODE_TOKEN="node-token-123456"

fail() { echo "E2E-P143-RUN-HOST-BINDING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P143-RUN-HOST-BINDING PASS: $*"; PASS=$((PASS + 1)); }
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
[ -f "$PROBE" ] || { echo "missing $PROBE" >&2; exit 1; }
export MOONFLUX_EXE="$EXE"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
run_list() { "$EXE" run list --remote "$SC" --token "$TOKEN" --wide 2>/dev/null || true; }
report_run() { # id task address data-dir
  python3 "$PROBE" "$SC" --cmd 38 --token "$TOKEN" \
    --payload "run:$1|$2|7|$3|4321|$4|3|0" > "$WORK/probe.out" 2>&1
}
field_of() { # line field-name
  printf '%s\n' "$1" | awk -F'\t' -v k="$2" '{
    for (i = 1; i <= NF; i++) {
      if (index($i, k "=") == 1) { sub("^" k "=", "", $i); print $i }
    }
  }'
}

for port in "$SC_PORT" "$SPU_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
mkdir -p "$WORK/sc"
cat > "$WORK/sc/auth.json" <<'JSON'
{"credentials":[
  {"name":"root","token":"root-token-123456","role":"root"},
  {"name":"runlog-node","token":"node-token-123456","role":"node"}
]}
JSON
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
for t in in-r relay-r.run-log; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 \
    --remote "$SC" --token "$TOKEN" > "$WORK/topic-$t.out" 2>&1 ||
    { cat "$WORK/topic-$t.out"; fail "setup: topic $t create failed"; }
done
cat > "$WORK/set.json" <<'JSON'
{"pipelines":[
 {"pipeline":"relay-r",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-r"},
   "spec":{"source":{"type":"topic","name":"in-r","from":"beginning"},"topic":{"name":"in-r"},
    "transforms":[],"sink":{"type":"stdout"}}}}
]}
JSON
"$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" --token "$TOKEN" \
  > "$WORK/apply.out" 2>&1 || { cat "$WORK/apply.out"; fail "setup: task set apply failed"; }
"$EXE" pipeline apply -f "$WORK/set.json" --set --data-dir "$WORK/w" \
  > "$WORK/apply-local.out" 2>&1 || { cat "$WORK/apply-local.out"; fail "setup: local task set apply failed"; }
# the run-log topic needs a data node before a run can register through the
# cluster; one spu hosts the rf=1 declarations in this gate.
"$EXE" spu --id spu-runlog --listen "127.0.0.1:$SPU_PORT" --data-dir "$WORK/spu" \
  --sc "$SC" --token "$NODE_TOKEN" > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log"; fail "setup: spu did not start"; }
LEADER=""
for _ in $(seq 1 160); do
  LEADER="$("$EXE" cluster leader --topic relay-r.run-log --remote "$SC" --token "$TOKEN" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.1
done
[ -n "$LEADER" ] ||
  { cat "$WORK/spu.log" "$WORK/sc.log"; fail "setup: relay-r.run-log has no leader"; }
"$EXE" runner --data-dir "$WORK/w" --control "$SC" --worker worker-a --token "$TOKEN" \
  > "$WORK/runner.out" 2> "$WORK/runner.err" & PIDS="$PIDS $!"

OWNED=0
for _ in $(seq 1 160); do
  SCHED="$("$EXE" task schedule --remote "$SC" --token "$TOKEN" 2>/dev/null || true)"
  if printf '%s\n' "$SCHED" | grep '^relay-r' | grep -q 'owner=worker-a'; then
    OWNED=1; break
  fi
  sleep 0.1
done
[ "$OWNED" = "1" ] ||
  { printf '%s\n' "$SCHED" >&2; cat "$WORK/runner.err" >&2; fail "1: relay-r was not assigned to worker-a"; }
LEGIT=""
for _ in $(seq 1 160); do
  LEGIT="$(run_list | grep 'task=relay-r' | grep 'state=running' | head -1 || true)"
  [ -n "$LEGIT" ] && break
  sleep 0.1
done
[ -n "$LEGIT" ] ||
  { cat "$WORK/runner.err" >&2; "$EXE" run list --remote "$SC" --token "$TOKEN" --wide >&2 || true; fail "1: the scheduled run did not appear as running"; }
LEGIT_ID="$(printf '%s\n' "$LEGIT" | cut -f1)"
LEGIT_ADDR="$(field_of "$LEGIT" address)"
LEGIT_DIR="$(field_of "$LEGIT" data_dir)"
[ -n "$LEGIT_ADDR" ] ||
  { printf '%s\n' "$LEGIT" >&2; fail "1: the legitimate run did not report an address"; }
[ "$LEGIT_DIR" = "$WORK/w" ] ||
  { printf '%s\n' "$LEGIT" >&2; fail "1: the legitimate run reported data_dir $LEGIT_DIR, expected $WORK/w"; }
pass "1. scheduled relay-r is owned by worker-a and reports state running with address $LEGIT_ADDR and worker data dir $WORK/w"

# ---- 2. wrong host fields are refused by name -----------------------------
if report_run "relay-r@7#9001" relay-r "127.0.0.1:65000" "$WORK/w"; then
  cat "$WORK/probe.out" >&2
  fail "2: a run report with a wrong address was accepted"
fi
grep -q "REFUSED 10:" "$WORK/probe.out" &&
  grep -qF "but its worker worker-a announced '$LEGIT_ADDR'" "$WORK/probe.out" ||
  { cat "$WORK/probe.out" >&2; fail "2: the wrong-address refusal was not code 10 naming the worker's host"; }
if report_run "relay-r@7#9002" relay-r "$LEGIT_ADDR" "/tmp/not-the-worker-dir"; then
  cat "$WORK/probe.out" >&2
  fail "2: a run report with a wrong data_dir was accepted"
fi
grep -q "REFUSED 10:" "$WORK/probe.out" &&
  grep -qF "data dir '/tmp/not-the-worker-dir'" "$WORK/probe.out" ||
  { cat "$WORK/probe.out" >&2; fail "2: the wrong-data-dir refusal was not code 10 by name"; }
RUNS="$(run_list)"
printf '%s\n' "$RUNS" | grep -q '^relay-r@7#9001'$'\t' && fail "2: the wrong-address run entered the run table"
printf '%s\n' "$RUNS" | grep -q '^relay-r@7#9002'$'\t' && fail "2: the wrong-data-dir run entered the run table"
pass "2. reports naming a wrong address or a wrong data_dir for an owned task are refused with code 10 and never enter the table"

# ---- 3. matching host accepted; unowned runs still unbound -----------------
report_run "relay-r@7#9003" relay-r "$LEGIT_ADDR" "$WORK/w" ||
  { cat "$WORK/probe.out" >&2; fail "3: a report matching the announced host and data_dir was refused"; }
grep -q "ACCEPTED" "$WORK/probe.out" ||
  { cat "$WORK/probe.out" >&2; fail "3: the matching report was not accepted"; }
report_run "loose@0#1" loose-task "some-host" "/tmp/local-run" ||
  { cat "$WORK/probe.out" >&2; fail "3: an unowned local run with arbitrary placement was refused"; }
sleep 1.2
RUNS="$(run_list)"
printf '%s\n' "$RUNS" | grep -q '^relay-r@7#9003'$'\t' ||
  { printf '%s\n' "$RUNS" >&2; fail "3: the host-matching run is not in the table"; }
printf '%s\n' "$RUNS" | grep -q '^loose@0#1'$'\t' ||
  { printf '%s\n' "$RUNS" >&2; fail "3: the unowned run is not in the table"; }
printf '%s\n' "$RUNS" | grep "^$LEGIT_ID"$'\t' | grep -q 'state=running' ||
  { printf '%s\n' "$RUNS" >&2; fail "3: the legitimate scheduled run stopped reporting as running"; }
pass "3. a report with the announced host is accepted, an unowned run keeps arbitrary placement, and the real scheduled run keeps reporting"

echo "E2E-P143-RUN-HOST-BINDING: $PASS passed"
