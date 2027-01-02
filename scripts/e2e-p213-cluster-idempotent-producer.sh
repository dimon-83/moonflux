#!/bin/bash
# E2E-P213-CLUSTER-IDEMPOTENT-PRODUCER: C1 on a real cluster.
#
#   1. SC allocates producer identities; a data node refuses InitProducerId
#      and points at the coordinator. A leader accepts v2 batches only for
#      an id/epoch the coordinator currently issues (unknown id and a
#      never-issued epoch are refused), deduplicates retries, rejects a
#      gap, and fences the old epoch immediately after re-init.
#   2. after a controlled leader move, the new leader rebuilds the dedup
#      window from its replicated v2 frames: a retry is still a duplicate,
#      a new sequence continues; the old leader refuses writes.
#   3. after the SC restarts on the same data dir, the producer registry
#      survives (the same id re-inits at the next epoch), and the old
#      epoch is fenced immediately; v1 produce stays available.
#
# C1 is a primitive, not EOS: there is no transaction, read_committed, or
# `pipeline plan` capability declaration here.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/idempotent_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p213.XXXXXX)"
PASS=0
PIDS=""
SC_PID=""
SC=""
SC_PORT=""

fail() { echo "E2E-P213-CLUSTER-IDEMPOTENT-PRODUCER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P213-CLUSTER-IDEMPOTENT-PRODUCER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_log() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
parse_sc_port() { grep -F 'moonflux sc listening' "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1; }

start_sc() { # logfile port(0 = pick)
  "$EXE" sc --listen "127.0.0.1:$2" --data-dir "$WORK/sc" > "$1" 2>&1 &
  SC_PID=$!
  PIDS="$PIDS $SC_PID"
  wait_log "$1" "moonflux sc listening" 200 ||
    { cat "$1" >&2; fail "sc did not start"; }
  if [ "$2" = "0" ]; then
    SC_PORT="$(parse_sc_port "$1")"
    SC="127.0.0.1:$SC_PORT"
  fi
}
start_spu() { # id data-dir logfile
  "$EXE" spu --id "$1" --listen 127.0.0.1:0 --data-dir "$2" --sc "$SC" > "$3" 2>&1 &
  PIDS="$PIDS $!"
  wait_log "$3" "listening on" 200 ||
    { cat "$3" >&2; fail "spu $1 did not start"; }
}
leader_of() { "$EXE" cluster leader --topic eos --partition 0 --remote "$SC" 2>/dev/null || true; }
wait_leader() {
  local out=""
  for _ in $(seq 1 120); do
    out="$(leader_of)"
    [ -n "$out" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
wait_nodes() {
  for _ in $(seq 1 140); do
    local nodes
    nodes="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
    local ok=1
    for want in "$@"; do
      case "$nodes" in *"$want"*) ;; *) ok=0 ;; esac
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
view0() { "$EXE" cluster status --remote "$SC" 2>/dev/null | grep '^    \[0\] ' || true; }
replicas_of() { printf '%s\n' "$1" | sed -E 's/.*replicas=([^ ]+) .*/\1/'; }
wait_offsets() { # leader expected
  local out=""
  for _ in $(seq 1 100); do
    out="$("$EXE" cluster offsets --topic eos --partition 0 --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$2" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
consume_count() { # leader file
  "$EXE" consume --topic eos --partition 0 --from 0 --remote "$1" > "$2" 2> "$2.err" ||
    { cat "$2.err" >&2; fail "consume failed"; }
  wc -l < "$2" | tr -d ' '
}

json_bool() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print("true" if d.get(sys.argv[2]) is True else "false")' "$1" "$2"; }
json_num() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
json_str() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
expect_ok() { [ "$(json_bool "$2" ok)" = "true" ] || fail "$1: expected ok, got $2"; }
expect_err() { # label json code text
  [ "$(json_bool "$2" ok)" = "false" ] || fail "$1: expected refusal, got $2"
  [ "$(json_num "$2" error_code)" = "$3" ] || fail "$1: expected error_code $3, got $2"
  case "$(json_str "$2" error)" in
    *"$4"*) ;;
    *) fail "$1: refusal did not mention '$4': $2" ;;
  esac
}
produce_probe() { # leader extra-args...
  local leader="$1"; shift
  python3 "$PROBE" produce "$leader" --topic eos "$@"
}

# ---- cluster up ----------------------------------------------------------
mkdir -p "$WORK/sc" "$WORK/a" "$WORK/b"
start_sc "$WORK/sc.log" 0 || fail "setup: sc did not start"
start_spu spu-c1-a "$WORK/a" "$WORK/a.log"
start_spu spu-c1-b "$WORK/b" "$WORK/b.log"
wait_nodes spu-c1-a spu-c1-b || { cat "$WORK/sc.log" >&2; fail "setup: nodes did not register"; }
"$EXE" topic create --name eos --partitions 1 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out" >&2; fail "setup: topic create failed"; }
LEADER="$(wait_leader)" || { cat "$WORK/sc.log" >&2; fail "setup: eos has no leader"; }
[ "$(printf '%s\n' "$(view0)" | grep -c 'leader=127\.0\.0\.1:')" -eq 1 ] ||
  { view0 >&2; fail "setup: eos[0] was not placed"; }

# ---- 1. coordinator identity, dedup, gap, immediate epoch fence ----------
SC_HELLO="$(python3 "$PROBE" hello "$SC")" || fail "SC hello failed"
[ $(( $(json_num "$SC_HELLO" caps) & 1 )) -eq 1 ] ||
  fail "SC did not advertise the idempotent-producer capability (bit 0): $SC_HELLO"
NODE_HELLO="$(python3 "$PROBE" hello "$LEADER")" || fail "node hello failed"
[ $(( $(json_num "$NODE_HELLO" caps) & 1 )) -eq 1 ] ||
  fail "data node did not advertise the idempotent-producer capability (bit 0): $NODE_HELLO"

NODE_INIT="$(python3 "$PROBE" init "$LEADER")" || fail "node-init probe failed"
expect_err "node InitProducerId" "$NODE_INIT" 7 "control plane"

UNKNOWN="$(produce_probe "$LEADER" --values x --producer-id 99 --epoch 0 --sequence 0)" ||
  fail "unknown-producer probe failed"
expect_err "unknown producer" "$UNKNOWN" 3 "unknown producer_id"

INIT="$(python3 "$PROBE" init "$SC")" || fail "SC init failed"
expect_ok "SC init" "$INIT"
PID="$(json_num "$INIT" producer_id)"
[ "$PID" = "1" ] && [ "$(json_num "$INIT" producer_epoch)" = "0" ] ||
  fail "first producer identity was not (1, 0): $INIT"

R1="$(produce_probe "$LEADER" --values a,b --producer-id "$PID" --epoch 0 --sequence 0)" ||
  fail "first produce failed"
expect_ok "first produce" "$R1"
[ "$(json_num "$R1" base)" = "0" ] && [ "$(json_num "$R1" count)" = "2" ] ||
  fail "first produce offsets wrong: $R1"

RETRY="$(produce_probe "$LEADER" --values a,b --producer-id "$PID" --epoch 0 --sequence 0)" ||
  fail "retry produce failed"
expect_ok "retry" "$RETRY"
[ "$(json_num "$RETRY" base)" = "0" ] && [ "$(json_num "$RETRY" count)" = "2" ] ||
  fail "retry did not return the original range: $RETRY"
[ "$(wait_offsets "$LEADER" '2 2')" = "2 2" ] ||
  fail "retry changed the replicated offset range"
[ "$(consume_count "$LEADER" "$WORK/l1.txt")" = "2" ] ||
  fail "retry appended a duplicate (log has $(consume_count "$LEADER" "$WORK/l1.txt") records, want 2)"

R2="$(produce_probe "$LEADER" --values c --producer-id "$PID" --epoch 0 --sequence 2)" ||
  fail "second produce failed"
expect_ok "second produce" "$R2"
[ "$(json_num "$R2" base)" = "2" ] || fail "second batch did not start at 2: $R2"

GAP="$(produce_probe "$LEADER" --values d --producer-id "$PID" --epoch 0 --sequence 9)" ||
  fail "gap probe failed"
expect_err "gap" "$GAP" 6 "skips ahead"
[ "$(consume_count "$LEADER" "$WORK/l1.txt")" = "3" ] || fail "gap was appended"

# A never-issued higher epoch is not a way to fence the coordinator.
HIGH="$(produce_probe "$LEADER" --values x --producer-id "$PID" --epoch 5 --sequence 0)" ||
  fail "never-issued-epoch probe failed"
expect_err "never-issued epoch" "$HIGH" 6 "never issued"

REINIT="$(python3 "$PROBE" init "$SC" --producer-id "$PID")" || fail "re-init probe failed"
expect_ok "re-init" "$REINIT"
[ "$(json_num "$REINIT" producer_epoch)" = "1" ] || fail "re-init did not bump to epoch 1: $REINIT"

OLD="$(produce_probe "$LEADER" --values e --producer-id "$PID" --epoch 0 --sequence 3)" ||
  fail "old-epoch probe failed"
expect_err "old epoch" "$OLD" 6 "fenced"
[ "$(consume_count "$LEADER" "$WORK/l1.txt")" = "3" ] || fail "old epoch was appended"

NEW="$(produce_probe "$LEADER" --values d --producer-id "$PID" --epoch 1 --sequence 0)" ||
  fail "new-epoch probe failed"
expect_ok "new epoch" "$NEW"
[ "$(json_num "$NEW" base)" = "3" ] || fail "new epoch did not start at 3: $NEW"
NEXT="$(produce_probe "$LEADER" --values e --producer-id "$PID" --epoch 1 --sequence 1)" ||
  fail "next-sequence probe failed"
expect_ok "next sequence" "$NEXT"
[ "$(json_num "$NEXT" base)" = "4" ] || fail "next sequence did not start at 4: $NEXT"

V1="$(produce_probe "$LEADER" --values old)" || fail "v1 produce failed"
expect_ok "v1 produce" "$V1"
[ "$(json_num "$V1" base)" = "5" ] || fail "v1 produce did not start at 5: $V1"
[ "$(wait_offsets "$LEADER" '6 6')" = "6 6" ] ||
  fail "leg1 records were not replicated to both replicas"
[ "$(consume_count "$LEADER" "$WORK/l1.txt")" = "6" ] ||
  fail "leg1 log count is $(consume_count "$LEADER" "$WORK/l1.txt"), want 6"
pass "1: coordinator identity, dedup, gap/epoch refusal, and v1 regression"

# ---- 2. leader move: new leader rebuilds the dedup window ---------------
VIEW="$(view0)"
REPLICAS="$(replicas_of "$VIEW")"
FOLLOWER=""
for addr in $(printf '%s' "$REPLICAS" | tr ',' ' '); do
  if [ "$addr" != "$LEADER" ]; then FOLLOWER="$addr"; fi
done
[ -n "$FOLLOWER" ] || { printf '%s\n' "$VIEW" >&2; fail "2: could not identify the follower"; }
"$EXE" cluster move-leader --topic eos --partition 0 --to "$FOLLOWER" --wait \
  --remote "$SC" > "$WORK/move.out" 2>&1 ||
  { cat "$WORK/move.out" >&2; fail "2: move-leader --wait did not complete"; }
[ "$(leader_of)" = "$FOLLOWER" ] || fail "2: eos[0] is not led by $FOLLOWER after the move"
NEW_LEADER="$FOLLOWER"

AFTER_RETRY="$(produce_probe "$NEW_LEADER" --values d --producer-id "$PID" --epoch 1 --sequence 0)" ||
  fail "post-move retry probe failed"
expect_ok "post-move retry" "$AFTER_RETRY"
[ "$(json_num "$AFTER_RETRY" base)" = "3" ] && [ "$(json_num "$AFTER_RETRY" count)" = "1" ] ||
  fail "post-move retry lost its original range: $AFTER_RETRY"
[ "$(consume_count "$NEW_LEADER" "$WORK/l2.txt")" = "6" ] ||
  fail "post-move retry appended a duplicate (log has $(consume_count "$NEW_LEADER" "$WORK/l2.txt") records, want 6)"

AFTER_NEW="$(produce_probe "$NEW_LEADER" --values f --producer-id "$PID" --epoch 1 --sequence 2)" ||
  fail "post-move new-sequence probe failed"
expect_ok "post-move new sequence" "$AFTER_NEW"
[ "$(json_num "$AFTER_NEW" base)" = "6" ] || fail "post-move next sequence did not start at 6: $AFTER_NEW"
[ "$(consume_count "$NEW_LEADER" "$WORK/l2.txt")" = "7" ] ||
  fail "post-move log count is $(consume_count "$NEW_LEADER" "$WORK/l2.txt"), want 7"

OLD_LEADER="$(produce_probe "$LEADER" --values z --producer-id "$PID" --epoch 1 --sequence 3)" ||
  fail "old-leader probe failed"
expect_err "old leader write" "$OLD_LEADER" 7 "must go to its leader"
[ "$(wait_offsets "$NEW_LEADER" '7 7')" = "7 7" ] ||
  fail "post-move records were not replicated to both replicas"
pass "2: leader move rebuilds the dedup window; old leader refuses writes"

# ---- 3. SC restart: producer registry and immediate epoch fence ----------
kill -9 "$SC_PID" 2>/dev/null || true
wait "$SC_PID" 2>/dev/null || true
sleep 0.5
start_sc "$WORK/sc2.log" "$SC_PORT" || fail "3: sc did not restart"
NEW_LEADER="$(wait_leader)" || { cat "$WORK/sc2.log" >&2; fail "3: eos has no leader after SC restart"; }

# Wait for the restarted coordinator's placement/lease to settle with a v1
# write (the old path is required to keep working).
READY=""
for _ in $(seq 1 80); do
  READY="$(produce_probe "$NEW_LEADER" --values ready)"
  case "$READY" in *'"ok": true'*) break ;; *) sleep 0.25 ;; esac
done
case "$READY" in *'"ok": true'*) ;; *) fail "3: v1 write never became ready after SC restart: $READY" ;; esac
[ "$(json_num "$READY" base)" = "7" ] || fail "3: post-restart v1 write did not start at 7: $READY"

REINIT2="$(python3 "$PROBE" init "$SC" --producer-id "$PID")" || fail "3: post-restart re-init failed"
expect_ok "post-restart re-init" "$REINIT2"
[ "$(json_num "$REINIT2" producer_epoch)" = "2" ] || fail "3: producer registry did not retain epoch 1: $REINIT2"

OLD2="$(produce_probe "$NEW_LEADER" --values old --producer-id "$PID" --epoch 1 --sequence 3)" ||
  fail "3: post-restart old-epoch probe failed"
expect_err "post-restart old epoch" "$OLD2" 6 "fenced"
[ "$(consume_count "$NEW_LEADER" "$WORK/l3.txt")" = "8" ] ||
  fail "3: post-restart old epoch was appended (log has $(consume_count "$NEW_LEADER" "$WORK/l3.txt"), want 8)"

NEW2="$(produce_probe "$NEW_LEADER" --values g --producer-id "$PID" --epoch 2 --sequence 0)" ||
  fail "3: post-restart new-epoch probe failed"
expect_ok "post-restart new epoch" "$NEW2"
[ "$(json_num "$NEW2" base)" = "8" ] || fail "3: post-restart new epoch did not start at 8: $NEW2"
RETRY2="$(produce_probe "$NEW_LEADER" --values g --producer-id "$PID" --epoch 2 --sequence 0)" ||
  fail "3: post-restart retry probe failed"
expect_ok "post-restart retry" "$RETRY2"
[ "$(json_num "$RETRY2" base)" = "8" ] || fail "3: post-restart retry lost its base: $RETRY2"
[ "$(consume_count "$NEW_LEADER" "$WORK/l3.txt")" = "9" ] ||
  fail "3: post-restart retry appended a duplicate (log has $(consume_count "$NEW_LEADER" "$WORK/l3.txt"), want 9)"
grep -q '"epoch": 2' "$WORK/sc/producers.json" ||
  fail "3: producers.json did not retain producer $PID epoch 2"
pass "3: SC restart keeps the producer registry and fences the old epoch immediately"

echo "E2E-P213-CLUSTER-IDEMPOTENT-PRODUCER: $PASS/3 passed"
