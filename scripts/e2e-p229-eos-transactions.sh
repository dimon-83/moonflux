#!/bin/bash
# E2E-P229-EOS-TRANSACTIONS: C2 transaction coordinator + partition markers.
#
# C2 is a primitive, not EOS: there is still no read_committed (C3), no
# offsets/state in the transaction (C4) and no pipeline opt-in. The gate pins:
#
#   1. standalone serve: begin/add-partitions, transactional MFB v2 data on two
#      participant partitions, coordinator commit, idempotent commit and marker
#      writes, markers not appearing as user records, LSO = first open
#      transaction's first offset and LSO = LEO once markers close the txn.
#   2. abort/timeout/conflict/fencing: timeout abort, commit/abort conflicts,
#      forged markers (open/mismatched/unregistered), data on unregistered
#      partitions or after decision, unknown txn, old producer epoch, marker
#      flags on the produce path, malformed JSON; the old read path still
#      returns aborted data and C1 idempotent produce still works.
#   3. standalone restarts: an open txn survives, a durable commit/abort
#      decision without markers is finished after restart, markers are rebuilt
#      from log frames (LSO returns to LEO), and a corrupt transactions.json is
#      refused by name (never reset).
#   4. cluster: sc owns the coordinator, a data node validates transactional
#      data and markers against it, coordinator commands are refused on a data
#      node and data commands on sc, an unreachable coordinator fails closed
#      (ERR_STORAGE), sc restart keeps open/committed/aborted state, and a
#      re-initialized producer fences the old epoch.
#   5. contract guard: pipeline plan still declares
#      exactly_once=unsupported; transactions=unsupported, and
#      delivery.transactional is refused by name for an unsupported shape (C4 opt-in only).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/txn_probe.py"
PROBE1="$ROOT/scripts/idempotent_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p229.XXXXXX)"
PASS=0
PIDS=""
SERVE_PID=""
SERVE=""
SERVE_PORT=""
SC_PID=""
SC=""
SC_PORT=""

fail() { echo "E2E-P229-EOS-TRANSACTIONS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P229-EOS-TRANSACTIONS PASS: $*"; PASS=$((PASS + 1)); }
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
parse_port() { grep -F "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1; }

start_serve() { # logfile data-dir port(0 = pick)
  "$EXE" serve --listen "127.0.0.1:$3" --data-dir "$2" > "$1" 2>&1 &
  SERVE_PID=$!
  PIDS="$PIDS $SERVE_PID"
  wait_log "$1" "moonflux serve listening" 200 ||
    { cat "$1" >&2; fail "serve did not start"; }
  if [ "$3" = "0" ]; then
    SERVE_PORT="$(parse_port "$1" 'moonflux serve listening')"
  else
    SERVE_PORT="$3"
  fi
  SERVE="127.0.0.1:$SERVE_PORT"
}
stop_serve() {
  if [ -n "$SERVE_PID" ]; then
    kill -9 "$SERVE_PID" 2>/dev/null || true
    wait "$SERVE_PID" 2>/dev/null || true
    SERVE_PID=""
  fi
}

start_sc() { # logfile port(0 = pick)
  "$EXE" sc --listen "127.0.0.1:$2" --data-dir "$WORK/sc" > "$1" 2>&1 &
  SC_PID=$!
  PIDS="$PIDS $SC_PID"
  wait_log "$1" "moonflux sc listening" 200 ||
    { cat "$1" >&2; fail "sc did not start"; }
  if [ "$2" = "0" ]; then
    SC_PORT="$(parse_port "$1" 'moonflux sc listening')"
  else
    SC_PORT="$2"
  fi
  SC="127.0.0.1:$SC_PORT"
}
stop_sc() {
  if [ -n "$SC_PID" ]; then
    kill -9 "$SC_PID" 2>/dev/null || true
    wait "$SC_PID" 2>/dev/null || true
    SC_PID=""
  fi
}
start_spu() { # id data-dir logfile
  "$EXE" spu --id "$1" --listen 127.0.0.1:0 --data-dir "$2" --sc "$SC" > "$3" 2>&1 &
  PIDS="$PIDS $!"
  wait_log "$3" "listening on" 200 ||
    { cat "$3" >&2; fail "spu $1 did not start"; }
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
wait_leader_p() { # topic partition
  local out=""
  for _ in $(seq 1 140); do
    out="$("$EXE" cluster leader --topic "$1" --partition "$2" --remote "$SC" 2>/dev/null || true)"
    [ -n "$out" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}

json_bool() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print("true" if d.get(sys.argv[2]) is True else "false")' "$1" "$2"; }
json_num() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
json_str() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
json_len() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(len(d.get(sys.argv[2], [])))' "$1" "$2"; }
json_at() { python3 -c '
import json,sys
cur=json.loads(sys.argv[1])
for key in sys.argv[2].split("."):
    cur = cur[int(key)] if isinstance(cur, list) else cur.get(key)
print("" if cur is None else cur)
' "$1" "$2"; }
expect_ok() { [ "$(json_bool "$2" ok)" = "true" ] || fail "$1: expected ok, got $2"; }
expect_err() { # label json code text
  [ "$(json_bool "$2" ok)" = "false" ] || fail "$1: expected refusal, got $2"
  [ "$(json_num "$2" error_code)" = "$3" ] || fail "$1: expected error_code $3, got $2"
  case "$(json_str "$2" error)" in
    *"$4"*) ;;
    *) fail "$1: refusal did not mention '$4': $2" ;;
  esac
}
consume_count() { # topic partition remote file
  "$EXE" consume --topic "$1" --partition "$2" --from 0 --remote "$3" > "$4" 2> "$4.err" ||
    { cat "$4.err" >&2; fail "consume $1[$2] failed"; }
  wc -l < "$4" | tr -d ' '
}
# Cluster data commands can race the node's leader lease after an sc restart;
# retry only the lease refusal (ERR_WRONG_ROLE=7), never a semantic refusal.
retry_produce_txn() { # leader topic partition txn_id producer epoch sequence values
  local out=""
  for _ in $(seq 1 80); do
    out="$(python3 "$PROBE" produce "$1" --topic "$2" --partition "$3" --txn-id "$4" \
      --producer-id "$5" --epoch "$6" --sequence "$7" --values "$8")"
    case "$out" in
      *'"ok": true'*) printf '%s' "$out"; return 0 ;;
      *'"error_code": 7'*) sleep 0.25 ;;
      *) printf '%s' "$out"; return 1 ;;
    esac
  done
  printf '%s' "$out"
  return 1
}
retry_marker() { # leader topic partition txn_id kind
  local out=""
  for _ in $(seq 1 80); do
    out="$(python3 "$PROBE" marker "$1" --topic "$2" --partition "$3" --txn-id "$4" --kind "$5")"
    case "$out" in
      *'"ok": true'*) printf '%s' "$out"; return 0 ;;
      *'"error_code": 7'*) sleep 0.25 ;;
      *) printf '%s' "$out"; return 1 ;;
    esac
  done
  printf '%s' "$out"
  return 1
}
retry_logstate() { # leader topic partition
  local out=""
  for _ in $(seq 1 80); do
    out="$(python3 "$PROBE" logstate "$1" --topic "$2" --partition "$3")"
    case "$out" in
      *'"ok": true'*) printf '%s' "$out"; return 0 ;;
      *'"error_code": 7'*) sleep 0.25 ;;
      *) printf '%s' "$out"; return 1 ;;
    esac
  done
  printf '%s' "$out"
  return 1
}

# =========================================================================
# Leg 1: standalone serve, two participants, commit markers and LSO
# =========================================================================
mkdir -p "$WORK/data12"
start_serve "$WORK/serve12.log" "$WORK/data12" 0 || fail "1: serve did not start"
HELLO="$(python3 "$PROBE" hello "$SERVE")" || fail "1: hello probe failed"
expect_ok "1: hello" "$HELLO"
[ $(( $(json_num "$HELLO" caps) & 2 )) -eq 2 ] ||
  fail "1: serve did not advertise the transaction capability bit: $HELLO"
[ $(( $(json_num "$HELLO" caps) & 1 )) -eq 1 ] ||
  fail "1: serve did not advertise the idempotent-producer bit: $HELLO"

INIT="$(python3 "$PROBE1" init "$SERVE")" || fail "1: init probe failed"
expect_ok "1: init" "$INIT"
PID="$(json_num "$INIT" producer_id)"
EPOCH="$(json_num "$INIT" producer_epoch)"
[ "$PID" = "1" ] && [ "$EPOCH" = "0" ] || fail "1: first producer identity was not (1, 0): $INIT"

B1="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "1: begin probe failed"
expect_ok "1: begin" "$B1"
[ "$(json_str "$B1" state)" = "open" ] || fail "1: begin did not create an open transaction: $B1"
T1="$(json_str "$B1" txn_id)"
[ "$T1" = "1" ] || fail "1: first txn_id was not 1: $B1"

ADD1="$(python3 "$PROBE" add "$SERVE" --txn-id "$T1" --producer-id "$PID" --epoch "$EPOCH" --part t:0 --part t:1)" ||
  fail "1: add probe failed"
expect_ok "1: add" "$ADD1"
[ "$(json_len "$ADD1" partitions)" = "2" ] || fail "1: add did not record two participants: $ADD1"
ADD1B="$(python3 "$PROBE" add "$SERVE" --txn-id "$T1" --producer-id "$PID" --epoch "$EPOCH" --part t:0)" ||
  fail "1: duplicate add probe failed"
expect_ok "1: duplicate add" "$ADD1B"
[ "$(json_len "$ADD1B" partitions)" = "2" ] || fail "1: duplicate add changed the participant set: $ADD1B"

P10="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values a,b --producer-id "$PID" --epoch "$EPOCH" --sequence 0 --txn-id "$T1")" ||
  fail "1: txn data probe on t[0] failed"
expect_ok "1: txn data t[0]" "$P10"
[ "$(json_num "$P10" base)" = "0" ] && [ "$(json_num "$P10" count)" = "2" ] ||
  fail "1: txn data t[0] offsets wrong: $P10"
P11="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 1 --values c --producer-id "$PID" --epoch "$EPOCH" --sequence 0 --txn-id "$T1")" ||
  fail "1: txn data probe on t[1] failed"
expect_ok "1: txn data t[1]" "$P11"
[ "$(json_num "$P11" base)" = "0" ] && [ "$(json_num "$P11" count)" = "1" ] ||
  fail "1: txn data t[1] offsets wrong: $P11"

LS0="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "1: logstate t[0] failed"
expect_ok "1: logstate t[0] open" "$LS0"
[ "$(json_num "$LS0" leo)" = "2" ] || fail "1: t[0] LEO was not 2: $LS0"
[ "$(json_num "$LS0" lso)" = "0" ] || fail "1: LSO did not sit at the open txn's first offset 0: $LS0"
[ "$(json_len "$LS0" open)" = "1" ] || fail "1: open txn was not visible in t[0]: $LS0"
[ "$(json_at "$LS0" open.0.txn_id)" = "$T1" ] || fail "1: open txn id wrong: $LS0"
[ "$(json_at "$LS0" open.0.first_offset)" = "0" ] || fail "1: open first_offset wrong: $LS0"
[ "$(json_at "$LS0" open.0.last_offset)" = "2" ] || fail "1: open last_offset wrong: $LS0"
[ "$(json_at "$LS0" open.0.producer_id)" = "$PID" ] || fail "1: open producer_id wrong: $LS0"
[ "$(json_at "$LS0" open.0.producer_epoch)" = "$EPOCH" ] || fail "1: open producer_epoch wrong: $LS0"
[ "$(json_len "$LS0" markers)" = "0" ] || fail "1: markers existed before commit: $LS0"
LS1="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 1)" || fail "1: logstate t[1] failed"
expect_ok "1: logstate t[1] open" "$LS1"
[ "$(json_num "$LS1" leo)" = "1" ] && [ "$(json_num "$LS1" lso)" = "0" ] ||
  fail "1: t[1] LEO/LSO wrong while open: $LS1"

COMMIT1="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T1" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "1: commit probe failed"
expect_ok "1: commit" "$COMMIT1"
[ "$(json_str "$COMMIT1" state)" = "committed" ] || fail "1: commit did not persist committed: $COMMIT1"
[ "$(json_len "$COMMIT1" partitions)" = "2" ] || fail "1: commit reply lost participants: $COMMIT1"
COMMIT1_UPDATED="$(json_num "$COMMIT1" updated_ms)"
COMMIT1B="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T1" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "1: repeat commit probe failed"
expect_ok "1: repeat commit" "$COMMIT1B"
[ "$(json_str "$COMMIT1B" state)" = "committed" ] || fail "1: repeat commit changed state: $COMMIT1B"
[ "$(json_num "$COMMIT1B" updated_ms)" = "$COMMIT1_UPDATED" ] ||
  fail "1: repeat commit rewrote the record: $COMMIT1B vs updated_ms=$COMMIT1_UPDATED"

M10="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T1" --kind commit)" ||
  fail "1: commit marker t[0] failed"
expect_ok "1: commit marker t[0]" "$M10"
[ "$(json_num "$M10" offset)" = "2" ] || fail "1: t[0] commit marker offset was not the LEO 2: $M10"
M10B="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T1" --kind commit)" ||
  fail "1: repeat commit marker t[0] failed"
expect_ok "1: repeat commit marker t[0]" "$M10B"
[ "$(json_num "$M10B" offset)" = "2" ] || fail "1: repeat marker was not idempotent: $M10B"
M11="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 1 --txn-id "$T1" --kind commit)" ||
  fail "1: commit marker t[1] failed"
expect_ok "1: commit marker t[1]" "$M11"
[ "$(json_num "$M11" offset)" = "1" ] || fail "1: t[1] commit marker offset was not its LEO 1: $M11"

LS0A="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "1: logstate t[0] after marker failed"
expect_ok "1: logstate t[0] committed" "$LS0A"
[ "$(json_len "$LS0A" open)" = "0" ] || fail "1: committed txn still open in t[0]: $LS0A"
[ "$(json_len "$LS0A" markers)" = "1" ] || fail "1: t[0] did not see exactly one marker: $LS0A"
[ "$(json_at "$LS0A" markers.0.kind)" = "commit" ] || fail "1: marker kind wrong: $LS0A"
[ "$(json_at "$LS0A" markers.0.txn_id)" = "$T1" ] || fail "1: marker txn id wrong: $LS0A"
[ "$(json_at "$LS0A" markers.0.offset)" = "2" ] || fail "1: marker offset wrong: $LS0A"
[ "$(json_num "$LS0A" lso)" = "2" ] && [ "$(json_num "$LS0A" leo)" = "2" ] ||
  fail "1: LSO/LEO did not advance to 2 after the commit marker: $LS0A"
LS1A="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 1)" || fail "1: logstate t[1] after marker failed"
expect_ok "1: logstate t[1] committed" "$LS1A"
[ "$(json_len "$LS1A" markers)" = "1" ] && [ "$(json_at "$LS1A" markers.0.offset)" = "1" ] &&
  [ "$(json_num "$LS1A" lso)" = "1" ] ||
  fail "1: t[1] marker/LSO wrong: $LS1A"

C0="$(consume_count t 0 "$SERVE" "$WORK/c0.txt")"
C1="$(consume_count t 1 "$SERVE" "$WORK/c1.txt")"
[ "$C0" = "2" ] || fail "1: t[0] user records changed (markers must not be records): $C0"
[ "$C1" = "1" ] || fail "1: t[1] user records changed (markers must not be records): $C1"
grep -qF '"state": "committed"' "$WORK/data12/transactions.json" ||
  fail "1: transactions.json did not persist the commit decision"
pass "1: two participants, durable commit, idempotent markers, LSO advances, markers invisible as records"

# =========================================================================
# Leg 2: abort/timeout/conflict/fencing and produce-path strictness
# =========================================================================
B2="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH" --timeout-ms 400)" ||
  fail "2: begin txn2 failed"
expect_ok "2: begin txn2 (short timeout)" "$B2"
T2="$(json_str "$B2" txn_id)"
[ "$T2" = "2" ] || fail "2: second txn_id was not 2: $B2"
ADD2="$(python3 "$PROBE" add "$SERVE" --txn-id "$T2" --producer-id "$PID" --epoch "$EPOCH" --part t:0)" ||
  fail "2: add txn2 failed"
expect_ok "2: add txn2" "$ADD2"
P20="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values d --producer-id "$PID" --epoch "$EPOCH" --sequence 2 --txn-id "$T2")" ||
  fail "2: txn2 data failed"
expect_ok "2: txn2 data" "$P20"
[ "$(json_num "$P20" base)" = "2" ] || fail "2: txn2 data did not start at 2: $P20"
sleep 0.8
S2="$(python3 "$PROBE" status "$SERVE" --txn-id "$T2")" || fail "2: status txn2 failed"
expect_ok "2: status txn2 after timeout" "$S2"
[ "$(json_str "$S2" state)" = "aborted" ] && [ "$(json_str "$S2" reason)" = "timeout" ] ||
  fail "2: expired txn was not aborted/timeout: $S2"
C2X="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T2" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: commit txn2 probe failed"
expect_err "2: commit timed-out txn" "$C2X" 6 "timeout"
M2C="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T2" --kind commit)" ||
  fail "2: commit marker for aborted txn probe failed"
expect_err "2: commit marker for aborted txn" "$M2C" 6 "commit marker refused"
M2A="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T2" --kind abort)" ||
  fail "2: abort marker txn2 failed"
expect_ok "2: abort marker txn2" "$M2A"
[ "$(json_num "$M2A" offset)" = "3" ] || fail "2: txn2 abort marker offset was not 3: $M2A"
ABORT2="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T2" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: repeat abort txn2 failed"
expect_ok "2: repeat abort txn2" "$ABORT2"
[ "$(json_str "$ABORT2" state)" = "aborted" ] && [ "$(json_str "$ABORT2" reason)" = "timeout" ] ||
  fail "2: repeat abort did not return the original timeout record: $ABORT2"

B3="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH")" || fail "2: begin txn3 failed"
expect_ok "2: begin txn3" "$B3"
T3="$(json_str "$B3" txn_id)"
[ "$T3" = "3" ] || fail "2: third txn_id was not 3: $B3"
expect_ok "2: add txn3" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T3" --producer-id "$PID" --epoch "$EPOCH" --part t:0)"
P30="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values e --producer-id "$PID" --epoch "$EPOCH" --sequence 3 --txn-id "$T3")" ||
  fail "2: txn3 data failed"
expect_ok "2: txn3 data" "$P30"
[ "$(json_num "$P30" base)" = "3" ] || fail "2: txn3 data did not start at 3: $P30"
ABORT3="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T3" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: abort txn3 failed"
expect_ok "2: abort txn3" "$ABORT3"
[ "$(json_str "$ABORT3" state)" = "aborted" ] && [ "$(json_str "$ABORT3" reason)" = "explicit" ] ||
  fail "2: explicit abort did not record aborted/explicit: $ABORT3"
C3X="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T3" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: commit aborted txn probe failed"
expect_err "2: commit aborted txn" "$C3X" 6 "aborted"
ABORT3B="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T3" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: repeat abort txn3 failed"
expect_ok "2: repeat abort txn3" "$ABORT3B"
[ "$(json_str "$ABORT3B" reason)" = "explicit" ] || fail "2: repeat abort changed the record: $ABORT3B"
M3="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T3" --kind abort)" ||
  fail "2: abort marker txn3 failed"
expect_ok "2: abort marker txn3" "$M3"
[ "$(json_num "$M3" offset)" = "4" ] || fail "2: txn3 abort marker offset was not 4: $M3"

B4="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH")" || fail "2: begin txn4 failed"
expect_ok "2: begin txn4" "$B4"
T4="$(json_str "$B4" txn_id)"
[ "$T4" = "4" ] || fail "2: fourth txn_id was not 4: $B4"
expect_ok "2: add txn4" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T4" --producer-id "$PID" --epoch "$EPOCH" --part t:0)"
P40="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values f --producer-id "$PID" --epoch "$EPOCH" --sequence 4 --txn-id "$T4")" ||
  fail "2: txn4 data failed"
expect_ok "2: txn4 data" "$P40"
[ "$(json_num "$P40" base)" = "4" ] || fail "2: txn4 data did not start at 4: $P40"
COMMIT4="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T4" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: commit txn4 failed"
expect_ok "2: commit txn4" "$COMMIT4"
[ "$(json_str "$COMMIT4" state)" = "committed" ] || fail "2: txn4 commit state wrong: $COMMIT4"
P41X="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values g --producer-id "$PID" --epoch "$EPOCH" --sequence 5 --txn-id "$T4")" ||
  fail "2: post-commit data probe failed"
expect_err "2: txn data after commit" "$P41X" 6 "committed"
M4A="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T4" --kind abort)" ||
  fail "2: abort marker for committed txn probe failed"
expect_err "2: abort marker on committed txn" "$M4A" 6 "abort marker refused"
M4C="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T4" --kind commit)" ||
  fail "2: commit marker txn4 failed"
expect_ok "2: commit marker txn4" "$M4C"
[ "$(json_num "$M4C" offset)" = "5" ] || fail "2: txn4 commit marker offset was not 5: $M4C"

B5="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH")" || fail "2: begin txn5 failed"
expect_ok "2: begin txn5" "$B5"
T5="$(json_str "$B5" txn_id)"
[ "$T5" = "5" ] || fail "2: fifth txn_id was not 5: $B5"
expect_ok "2: add txn5" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T5" --producer-id "$PID" --epoch "$EPOCH" --part t:1)"
P50X="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values g --producer-id "$PID" --epoch "$EPOCH" --sequence 5 --txn-id "$T5")" ||
  fail "2: unregistered-partition data probe failed"
expect_err "2: txn data on unregistered partition" "$P50X" 3 "AddPartitions"
ABORT5="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T5" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: abort txn5 failed"
expect_ok "2: abort txn5" "$ABORT5"
M5X="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T5" --kind abort)" ||
  fail "2: unregistered marker probe failed"
expect_err "2: marker on unregistered partition" "$M5X" 3 "participant"
M51="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 1 --txn-id "$T5" --kind abort)" ||
  fail "2: txn5 abort marker on t[1] failed"
expect_ok "2: txn5 abort marker t[1]" "$M51"
[ "$(json_num "$M51" offset)" = "1" ] || fail "2: txn5 abort marker t[1] offset was not 1: $M51"

B6="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH" --timeout-ms 500)" ||
  fail "2: begin txn6 failed"
expect_ok "2: begin txn6" "$B6"
T6="$(json_str "$B6" txn_id)"
[ "$T6" = "6" ] || fail "2: sixth txn_id was not 6: $B6"
expect_ok "2: add txn6" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T6" --producer-id "$PID" --epoch "$EPOCH" --part t:0)"
M6C="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T6" --kind commit)" ||
  fail "2: open-txn marker probe failed"
expect_err "2: marker for open txn" "$M6C" 6 "open"
M6A="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T6" --kind abort)" ||
  fail "2: open-txn abort marker probe failed"
expect_err "2: abort marker for open txn" "$M6A" 6 "open"

UNK="$(python3 "$PROBE" status "$SERVE" --txn-id 999)" || fail "2: unknown status probe failed"
expect_err "2: unknown txn status" "$UNK" 3 "unknown transaction"
UNKM="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id 999 --kind commit)" ||
  fail "2: unknown txn marker probe failed"
expect_err "2: unknown txn marker" "$UNKM" 3 "unknown transaction"

# old producer epoch is fenced immediately after re-initialization
REINIT="$(python3 "$PROBE1" init "$SERVE" --producer-id "$PID")" || fail "2: re-init failed"
expect_ok "2: re-init" "$REINIT"
[ "$(json_num "$REINIT" producer_epoch)" = "1" ] || fail "2: re-init did not bump epoch to 1: $REINIT"
BEGIN_OLD="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: old-epoch begin probe failed"
expect_err "2: old-epoch begin" "$BEGIN_OLD" 6 "fenced"
PROD_OLD="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values x --producer-id "$PID" --epoch "$EPOCH" --sequence 5 --txn-id "$T6")" ||
  fail "2: old-epoch data probe failed"
expect_err "2: old-epoch txn data" "$PROD_OLD" 6 "fenced"
COMMIT_OLD="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T6" --producer-id "$PID" --epoch "$EPOCH")" ||
  fail "2: old-epoch commit probe failed"
expect_err "2: old-epoch commit" "$COMMIT_OLD" 6 "fenced"
COMMIT_NEW="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T6" --producer-id "$PID" --epoch 1)" ||
  fail "2: new-epoch commit probe failed"
expect_err "2: new epoch committing old-epoch txn" "$COMMIT_NEW" 6 "belongs to producer epoch"
sleep 0.8
S6="$(python3 "$PROBE" status "$SERVE" --txn-id "$T6")" || fail "2: status txn6 failed"
expect_ok "2: status txn6 timeout" "$S6"
[ "$(json_str "$S6" state)" = "aborted" ] && [ "$(json_str "$S6" reason)" = "timeout" ] ||
  fail "2: fenced txn6 did not time out to aborted/timeout: $S6"
M6AB="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T6" --kind abort)" ||
  fail "2: txn6 abort marker failed"
expect_ok "2: txn6 abort marker" "$M6AB"
[ "$(json_num "$M6AB" offset)" = "5" ] || fail "2: txn6 abort marker offset was not 5: $M6AB"

# strict wire input + marker flags on the produce path
RAW_JSON="$(python3 "$PROBE" raw "$SERVE" --cmd 56 --payload 'not-json')" || fail "2: raw malformed JSON probe failed"
expect_err "2: malformed begin JSON" "$RAW_JSON" 3 "not valid JSON"
RAW_KEYS="$(python3 "$PROBE" raw "$SERVE" --cmd 56 --payload '{"producer_id":1,"producer_epoch":1,"bogus":1}')" ||
  fail "2: raw unknown-field probe failed"
expect_err "2: begin unknown field" "$RAW_KEYS" 3 "unknown field"
RAW_KIND="$(python3 "$PROBE" raw "$SERVE" --cmd 61 --payload '{"topic":"t","partition":0,"txn_id":"4","kind":"maybe"}')" ||
  fail "2: raw marker-kind probe failed"
expect_err "2: unknown marker kind" "$RAW_KIND" 3 "commit"
RAW_PART="$(python3 "$PROBE" raw "$SERVE" --cmd 62 --payload '{"topic":"t","partition":-1}')" ||
  fail "2: raw negative-partition probe failed"
expect_err "2: negative partition" "$RAW_PART" 3 "non-negative"
BAD_TMO="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID" --epoch 1 --timeout-ms -1)" ||
  fail "2: negative-timeout probe failed"
expect_err "2: negative timeout" "$BAD_TMO" 3 "timeout_ms"
BAD_PROD="$(python3 "$PROBE" begin "$SERVE" --producer-id 99 --epoch 0)" || fail "2: unknown-producer probe failed"
expect_err "2: begin unknown producer" "$BAD_PROD" 3 "unknown producer_id"

FLAG_MARKER="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values x --producer-id "$PID" --epoch 1 --sequence 0 --txn-id "$T4" --txn-flags 2)" ||
  fail "2: marker-flags produce probe failed"
expect_err "2: marker flags on produce" "$FLAG_MARKER" 3 "CMD_TXN_MARKER"
FLAG_UNKNOWN="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values x --producer-id "$PID" --epoch 1 --sequence 0 --txn-id "$T4" --txn-flags 8)" ||
  fail "2: unknown-flags produce probe failed"
expect_err "2: unknown txn flags on produce" "$FLAG_UNKNOWN" 3 "txn_flags"
FLAG_NOID="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values x --producer-id "$PID" --epoch 1 --sequence 0 --txn-id "" --txn-flags 1)" ||
  fail "2: data-without-txn-id probe failed"
expect_err "2: transactional batch without txn_id" "$FLAG_NOID" 3 "txn_id"
FLAG_STRAY="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values x --producer-id "$PID" --epoch 1 --sequence 0 --txn-id "$T4" --txn-flags 0)" ||
  fail "2: stray-txn-id probe failed"
expect_err "2: txn_id on a non-transactional batch" "$FLAG_STRAY" 3 "non-transactional"
UNKN_TXN="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values x --producer-id "$PID" --epoch 1 --sequence 0 --txn-id 999)" ||
  fail "2: unknown-txn data probe failed"
expect_err "2: txn data for unknown txn" "$UNKN_TXN" 3 "unknown transaction"

# C1 non-transactional v2 path still works after re-init, and the old read
# path still returns every data record (including aborted/committed data):
# read_committed is C3, not C2.
C1D="$(python3 "$PROBE1" produce "$SERVE" --topic t --partition 0 --values z --producer-id "$PID" --epoch 1 --sequence 0)" ||
  fail "2: C1 v2 produce failed"
expect_ok "2: C1 v2 produce" "$C1D"
[ "$(json_num "$C1D" base)" = "5" ] || fail "2: C1 v2 produce did not start at 5: $C1D"
C1DR="$(python3 "$PROBE1" produce "$SERVE" --topic t --partition 0 --values z --producer-id "$PID" --epoch 1 --sequence 0)" ||
  fail "2: C1 v2 retry failed"
expect_ok "2: C1 v2 retry" "$C1DR"
[ "$(json_num "$C1DR" base)" = "5" ] || fail "2: C1 v2 retry was not a duplicate: $C1DR"
[ "$(consume_count t 0 "$SERVE" "$WORK/c2.txt")" = "6" ] ||
  fail "2: old read path lost aborted/committed records or exposed markers (got $(consume_count t 0 "$SERVE" "$WORK/c2.txt"), want 6)"

LSF="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "2: final logstate t[0] failed"
expect_ok "2: final logstate t[0]" "$LSF"
[ "$(json_num "$LSF" leo)" = "6" ] || fail "2: final t[0] LEO was not 6: $LSF"
[ "$(json_num "$LSF" lso)" = "6" ] || fail "2: final t[0] LSO did not return to LEO 6: $LSF"
[ "$(json_len "$LSF" open)" = "0" ] || fail "2: final t[0] still had open transactions: $LSF"
[ "$(json_len "$LSF" markers)" = "5" ] || fail "2: final t[0] marker count wrong: $LSF"
[ "$(json_at "$LSF" markers.0.kind)" = "commit" ] && [ "$(json_at "$LSF" markers.0.offset)" = "2" ] ||
  fail "2: first t[0] marker wrong: $LSF"
[ "$(json_at "$LSF" markers.1.kind)" = "abort" ] && [ "$(json_at "$LSF" markers.1.offset)" = "3" ] ||
  fail "2: second t[0] marker wrong: $LSF"
[ "$(json_at "$LSF" markers.2.kind)" = "abort" ] && [ "$(json_at "$LSF" markers.2.offset)" = "4" ] ||
  fail "2: third t[0] marker wrong: $LSF"
[ "$(json_at "$LSF" markers.3.kind)" = "commit" ] && [ "$(json_at "$LSF" markers.3.offset)" = "5" ] ||
  fail "2: fourth t[0] marker wrong: $LSF"
[ "$(json_at "$LSF" markers.4.kind)" = "abort" ] && [ "$(json_at "$LSF" markers.4.offset)" = "5" ] ||
  fail "2: fifth t[0] marker wrong: $LSF"
LSF1="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 1)" || fail "2: final logstate t[1] failed"
expect_ok "2: final logstate t[1]" "$LSF1"
[ "$(json_num "$LSF1" lso)" = "1" ] && [ "$(json_len "$LSF1" markers)" = "2" ] ||
  fail "2: final t[1] LSO/markers wrong: $LSF1"
pass "2: timeout/explicit abort, conflicts, forged markers, epoch fencing, strict produce flags, old read path unchanged"

# =========================================================================
# Leg 3: standalone restarts — open txn, durable decision without marker,
#        corrupt state document
# =========================================================================
stop_serve
mkdir -p "$WORK/data3"
start_serve "$WORK/serve3.log" "$WORK/data3" 0 || fail "3: serve did not start"
INIT3="$(python3 "$PROBE1" init "$SERVE")" || fail "3: init failed"
expect_ok "3: init" "$INIT3"
PID3="$(json_num "$INIT3" producer_id)"
EP3="$(json_num "$INIT3" producer_epoch)"

B31="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID3" --epoch "$EP3")" || fail "3: begin txn1 failed"
expect_ok "3: begin txn1" "$B31"
T31="$(json_str "$B31" txn_id)"
expect_ok "3: add txn1" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T31" --producer-id "$PID3" --epoch "$EP3" --part t:0)"
P310="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values a,b --producer-id "$PID3" --epoch "$EP3" --sequence 0 --txn-id "$T31")" ||
  fail "3: txn1 data failed"
expect_ok "3: txn1 data" "$P310"
stop_serve
start_serve "$WORK/serve3b.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not restart (open txn)"
LS3A="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "3: logstate after restart failed"
expect_ok "3: logstate after restart" "$LS3A"
[ "$(json_num "$LS3A" leo)" = "2" ] && [ "$(json_num "$LS3A" lso)" = "0" ] &&
  [ "$(json_len "$LS3A" open)" = "1" ] && [ "$(json_at "$LS3A" open.0.txn_id)" = "$T31" ] ||
  fail "3: open txn did not survive the restart as log-derived state: $LS3A"
S31="$(python3 "$PROBE" status "$SERVE" --txn-id "$T31")" || fail "3: status after restart failed"
expect_ok "3: status open txn after restart" "$S31"
[ "$(json_str "$S31" state)" = "open" ] || fail "3: open txn did not stay open after restart: $S31"
C31="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T31" --producer-id "$PID3" --epoch "$EP3")" ||
  fail "3: commit after restart failed"
expect_ok "3: commit after restart" "$C31"
[ "$(json_str "$C31" state)" = "committed" ] || fail "3: commit after restart was not committed: $C31"
M31="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T31" --kind commit)" ||
  fail "3: marker after restart failed"
expect_ok "3: marker after restart" "$M31"
[ "$(json_num "$M31" offset)" = "2" ] || fail "3: marker after restart offset was not 2: $M31"
LS3B="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "3: logstate after commit failed"
expect_ok "3: logstate after commit" "$LS3B"
[ "$(json_num "$LS3B" lso)" = "2" ] && [ "$(json_len "$LS3B" open)" = "0" ] ||
  fail "3: LSO did not advance after the post-restart commit marker: $LS3B"

# committed decision durable, marker missing, crash before marker
B32="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID3" --epoch "$EP3")" || fail "3: begin txn2 failed"
expect_ok "3: begin txn2" "$B32"
T32="$(json_str "$B32" txn_id)"
expect_ok "3: add txn2" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T32" --producer-id "$PID3" --epoch "$EP3" --part t:0)"
P320="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values c,d --producer-id "$PID3" --epoch "$EP3" --sequence 2 --txn-id "$T32")" ||
  fail "3: txn2 data failed"
expect_ok "3: txn2 data" "$P320"
[ "$(json_num "$P320" base)" = "2" ] || fail "3: txn2 data did not start at 2: $P320"
C32="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T32" --producer-id "$PID3" --epoch "$EP3")" ||
  fail "3: commit txn2 failed"
expect_ok "3: commit txn2" "$C32"
LS3C="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "3: logstate before missing-marker restart failed"
expect_ok "3: logstate before missing-marker restart" "$LS3C"
# the log has no marker yet: the partition view still shows txn2 open and LSO 2
[ "$(json_num "$LS3C" lso)" = "2" ] && [ "$(json_len "$LS3C" open)" = "1" ] &&
  [ "$(json_at "$LS3C" open.0.txn_id)" = "$T32" ] ||
  fail "3: a committed txn without a marker must still hold LSO at 2: $LS3C"
stop_serve
start_serve "$WORK/serve3c.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not restart (missing marker)"
S32="$(python3 "$PROBE" status "$SERVE" --txn-id "$T32")" || fail "3: status txn2 after restart failed"
expect_ok "3: status txn2 after restart" "$S32"
[ "$(json_str "$S32" state)" = "committed" ] || fail "3: committed decision was lost across restart: $S32"
[ "$(json_len "$S32" partitions)" = "1" ] || fail "3: participants were lost across restart: $S32"
C32R="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T32" --producer-id "$PID3" --epoch "$EP3")" ||
  fail "3: idempotent commit after restart failed"
expect_ok "3: idempotent commit after restart" "$C32R"
[ "$(json_str "$C32R" state)" = "committed" ] && [ "$(json_len "$C32R" partitions)" = "1" ] ||
  fail "3: commit retry after restart did not return the durable decision: $C32R"
M32="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T32" --kind commit)" ||
  fail "3: recovery marker txn2 failed"
expect_ok "3: recovery marker txn2" "$M32"
[ "$(json_num "$M32" offset)" = "4" ] || fail "3: txn2 recovery marker offset was not 4: $M32"
LS3D="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "3: logstate after recovery marker failed"
expect_ok "3: logstate after recovery marker" "$LS3D"
[ "$(json_num "$LS3D" lso)" = "4" ] && [ "$(json_len "$LS3D" open)" = "0" ] &&
  [ "$(json_len "$LS3D" markers)" = "2" ] ||
  fail "3: recovery marker did not close txn2 and advance LSO to 4: $LS3D"

# aborted decision durable, marker missing, crash
B33="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID3" --epoch "$EP3")" || fail "3: begin txn3 failed"
expect_ok "3: begin txn3" "$B33"
T33="$(json_str "$B33" txn_id)"
expect_ok "3: add txn3" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T33" --producer-id "$PID3" --epoch "$EP3" --part t:0)"
P330="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values e --producer-id "$PID3" --epoch "$EP3" --sequence 4 --txn-id "$T33")" ||
  fail "3: txn3 data failed"
expect_ok "3: txn3 data" "$P330"
[ "$(json_num "$P330" base)" = "4" ] || fail "3: txn3 data did not start at 4: $P330"
A33="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T33" --producer-id "$PID3" --epoch "$EP3")" ||
  fail "3: abort txn3 failed"
expect_ok "3: abort txn3" "$A33"
stop_serve
start_serve "$WORK/serve3d.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not restart (aborted no marker)"
S33="$(python3 "$PROBE" status "$SERVE" --txn-id "$T33")" || fail "3: status txn3 after restart failed"
expect_ok "3: status txn3 after restart" "$S33"
[ "$(json_str "$S33" state)" = "aborted" ] && [ "$(json_str "$S33" reason)" = "explicit" ] ||
  fail "3: aborted decision was lost across restart: $S33"
C33X="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T33" --producer-id "$PID3" --epoch "$EP3")" ||
  fail "3: commit aborted txn3 probe failed"
expect_err "3: commit aborted txn after restart" "$C33X" 6 "aborted"
M33="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T33" --kind abort)" ||
  fail "3: recovery abort marker txn3 failed"
expect_ok "3: recovery abort marker txn3" "$M33"
[ "$(json_num "$M33" offset)" = "5" ] || fail "3: txn3 abort marker offset was not 5: $M33"
LS3E="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "3: final logstate failed"
expect_ok "3: final logstate" "$LS3E"
[ "$(json_num "$LS3E" lso)" = "5" ] && [ "$(json_num "$LS3E" leo)" = "5" ] &&
  [ "$(json_len "$LS3E" open)" = "0" ] && [ "$(json_len "$LS3E" markers)" = "3" ] ||
  fail "3: final logstate after txn3 recovery wrong: $LS3E"
[ "$(consume_count t 0 "$SERVE" "$WORK/c3.txt")" = "5" ] ||
  fail "3: old read path lost records across restarts: $(consume_count t 0 "$SERVE" "$WORK/c3.txt")"

# corrupt state: refused by name, never silently reset
stop_serve
cp "$WORK/data3/transactions.json" "$WORK/transactions.good.json"
printf '{not json' > "$WORK/data3/transactions.json"
start_serve "$WORK/serve3e.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not start with corrupt txn state"
CORRUPT_S="$(python3 "$PROBE" status "$SERVE" --txn-id "$T31")" || fail "3: corrupt status probe failed"
expect_err "3: corrupt transactions.json status" "$CORRUPT_S" 4 "corrupt"
CORRUPT_B="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PID3" --epoch "$EP3")" ||
  fail "3: corrupt begin probe failed"
expect_err "3: corrupt transactions.json begin" "$CORRUPT_B" 4 "corrupt"
CORRUPT_M="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T31" --kind commit)" ||
  fail "3: corrupt marker probe failed"
expect_err "3: corrupt transactions.json marker" "$CORRUPT_M" 4 "corrupt"
grep -qF '{not json' "$WORK/data3/transactions.json" ||
  fail "3: corrupt transactions.json was silently rewritten"
cp "$WORK/transactions.good.json" "$WORK/data3/transactions.json"
pass "3: open/committed/aborted state survives restarts, markers finish durable decisions, corrupt state refused"

# =========================================================================
# Leg 4: cluster — sc coordinator, data-node validation, fail-closed
# =========================================================================
stop_serve
mkdir -p "$WORK/sc" "$WORK/spu"
start_sc "$WORK/sc.log" 0 || fail "4: sc did not start"
start_spu spu-txn "$WORK/spu" "$WORK/spu.log"
wait_nodes spu-txn || { cat "$WORK/sc.log" >&2; fail "4: spu did not register"; }
"$EXE" topic create --name tx --partitions 2 --replication-factor 1 --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out" >&2; fail "4: topic create failed"; }
L0="$(wait_leader_p tx 0)" || { cat "$WORK/sc.log" >&2; fail "4: tx[0] has no leader"; }
L1="$(wait_leader_p tx 1)" || { cat "$WORK/sc.log" >&2; fail "4: tx[1] has no leader"; }
[ -n "$L0" ] && [ -n "$L1" ] || fail "4: missing leaders"
SC_HELLO="$(python3 "$PROBE" hello "$SC")" || fail "4: sc hello failed"
expect_ok "4: sc hello" "$SC_HELLO"
[ $(( $(json_num "$SC_HELLO" caps) & 2 )) -eq 2 ] ||
  fail "4: sc did not advertise the transaction capability bit: $SC_HELLO"
NODE_HELLO="$(python3 "$PROBE" hello "$L0")" || fail "4: data node hello failed"
expect_ok "4: data node hello" "$NODE_HELLO"
[ $(( $(json_num "$NODE_HELLO" caps) & 2 )) -eq 2 ] ||
  fail "4: data node did not advertise the transaction capability bit: $NODE_HELLO"

# role boundaries before any payload semantics
NODE_BEGIN="$(python3 "$PROBE" begin "$L0" --producer-id 1 --epoch 0)" || fail "4: node begin probe failed"
expect_err "4: coordinator command on data node" "$NODE_BEGIN" 7 "control plane"
NODE_STATUS="$(python3 "$PROBE" status "$L0" --txn-id 1)" || fail "4: node status probe failed"
expect_err "4: txn status on data node" "$NODE_STATUS" 7 "control plane"
SC_MARKER="$(python3 "$PROBE" marker "$SC" --topic tx --partition 0 --txn-id 1 --kind commit)" ||
  fail "4: sc marker probe failed"
expect_err "4: marker on sc" "$SC_MARKER" 7 "partition leader"
SC_LOGSTATE="$(python3 "$PROBE" logstate "$SC" --topic tx --partition 0)" || fail "4: sc logstate probe failed"
expect_err "4: logstate on sc" "$SC_LOGSTATE" 7 "partition leader"

INIT4="$(python3 "$PROBE1" init "$SC")" || fail "4: sc init failed"
expect_ok "4: sc init" "$INIT4"
PID4="$(json_num "$INIT4" producer_id)"
EP4="$(json_num "$INIT4" producer_epoch)"
[ "$PID4" = "1" ] && [ "$EP4" = "0" ] || fail "4: first cluster producer identity wrong: $INIT4"

B41="$(python3 "$PROBE" begin "$SC" --producer-id "$PID4" --epoch "$EP4")" || fail "4: sc begin failed"
expect_ok "4: sc begin" "$B41"
T41="$(json_str "$B41" txn_id)"
[ "$T41" = "1" ] || fail "4: cluster first txn_id was not 1: $B41"
ADD41="$(python3 "$PROBE" add "$SC" --txn-id "$T41" --producer-id "$PID4" --epoch "$EP4" --part tx:0 --part tx:1)" ||
  fail "4: sc add failed"
expect_ok "4: sc add" "$ADD41"
[ "$(json_len "$ADD41" partitions)" = "2" ] || fail "4: cluster add did not record two participants: $ADD41"
P410="$(retry_produce_txn "$L0" tx 0 "$T41" "$PID4" "$EP4" 0 a,b)" || fail "4: cluster txn data tx[0] failed"
expect_ok "4: cluster txn data tx[0]" "$P410"
[ "$(json_num "$P410" base)" = "0" ] && [ "$(json_num "$P410" count)" = "2" ] ||
  fail "4: cluster txn data tx[0] offsets wrong: $P410"
P411="$(retry_produce_txn "$L1" tx 1 "$T41" "$PID4" "$EP4" 0 c)" || fail "4: cluster txn data tx[1] failed"
expect_ok "4: cluster txn data tx[1]" "$P411"
[ "$(json_num "$P411" base)" = "0" ] && [ "$(json_num "$P411" count)" = "1" ] ||
  fail "4: cluster txn data tx[1] offsets wrong: $P411"
LS40="$(retry_logstate "$L0" tx 0)" || fail "4: cluster logstate tx[0] failed"
expect_ok "4: cluster logstate tx[0] open" "$LS40"
[ "$(json_num "$LS40" leo)" = "2" ] && [ "$(json_num "$LS40" lso)" = "0" ] &&
  [ "$(json_len "$LS40" open)" = "1" ] && [ "$(json_at "$LS40" open.0.txn_id)" = "$T41" ] ||
  fail "4: cluster txn did not show open at LSO 0: $LS40"
S41="$(python3 "$PROBE" status "$SC" --txn-id "$T41")" || fail "4: sc status failed"
expect_ok "4: sc status" "$S41"
[ "$(json_str "$S41" state)" = "open" ] || fail "4: sc status not open: $S41"

C41="$(python3 "$PROBE" commit "$SC" --txn-id "$T41" --producer-id "$PID4" --epoch "$EP4")" ||
  fail "4: sc commit failed"
expect_ok "4: sc commit" "$C41"
[ "$(json_str "$C41" state)" = "committed" ] || fail "4: sc commit did not persist committed: $C41"
M410="$(retry_marker "$L0" tx 0 "$T41" commit)" || fail "4: cluster marker tx[0] failed"
expect_ok "4: cluster marker tx[0]" "$M410"
[ "$(json_num "$M410" offset)" = "2" ] || fail "4: cluster tx[0] marker offset wrong: $M410"
M410B="$(retry_marker "$L0" tx 0 "$T41" commit)" || fail "4: cluster repeat marker tx[0] failed"
expect_ok "4: cluster repeat marker tx[0]" "$M410B"
[ "$(json_num "$M410B" offset)" = "2" ] || fail "4: cluster repeat marker not idempotent: $M410B"
M411="$(retry_marker "$L1" tx 1 "$T41" commit)" || fail "4: cluster marker tx[1] failed"
expect_ok "4: cluster marker tx[1]" "$M411"
[ "$(json_num "$M411" offset)" = "1" ] || fail "4: cluster tx[1] marker offset wrong: $M411"
LS41="$(retry_logstate "$L0" tx 0)" || fail "4: cluster logstate after commit failed"
expect_ok "4: cluster logstate after commit" "$LS41"
[ "$(json_num "$LS41" lso)" = "2" ] && [ "$(json_num "$LS41" leo)" = "2" ] &&
  [ "$(json_len "$LS41" open)" = "0" ] && [ "$(json_len "$LS41" markers)" = "1" ] ||
  fail "4: cluster tx[0] did not close at LSO 2: $LS41"
LS411="$(retry_logstate "$L1" tx 1)" || fail "4: cluster logstate tx[1] after commit failed"
expect_ok "4: cluster logstate tx[1] after commit" "$LS411"
[ "$(json_num "$LS411" lso)" = "1" ] && [ "$(json_len "$LS411" markers)" = "1" ] ||
  fail "4: cluster tx[1] did not close at LSO 1: $LS411"
[ "$("$EXE" consume --topic tx --partition 0 --from 0 --remote "$L0" 2> "$WORK/c40.err" | wc -l | tr -d ' ')" = "2" ] ||
  fail "4: cluster tx[0] records wrong (markers must not be records)"
[ "$("$EXE" consume --topic tx --partition 1 --from 0 --remote "$L1" 2> "$WORK/c41.err" | wc -l | tr -d ' ')" = "1" ] ||
  fail "4: cluster tx[1] records wrong"

# coordinator unreachable: transactional data and markers fail closed
B42="$(python3 "$PROBE" begin "$SC" --producer-id "$PID4" --epoch "$EP4")" || fail "4: sc begin txn2 failed"
expect_ok "4: sc begin txn2" "$B42"
T42="$(json_str "$B42" txn_id)"
expect_ok "4: sc add txn2" "$(python3 "$PROBE" add "$SC" --txn-id "$T42" --producer-id "$PID4" --epoch "$EP4" --part tx:0)"
open_marker="$(python3 "$PROBE" marker "$L0" --topic tx --partition 0 --txn-id "$T42" --kind commit)" ||
  fail "4: cluster open-marker probe failed"
expect_err "4: cluster marker for open txn" "$open_marker" 6 "open"
stop_sc
DOWN_P="$(retry_produce_txn "$L0" tx 0 "$T42" "$PID4" "$EP4" 2 d)" || true
expect_err "4: txn data with sc down" "$DOWN_P" 4 "producer epoch check"
DOWN_M="$(python3 "$PROBE" marker "$L0" --topic tx --partition 0 --txn-id "$T42" --kind commit)" ||
  fail "4: marker-with-sc-down probe failed"
expect_err "4: marker with sc down" "$DOWN_M" 4 "unreachable"
start_sc "$WORK/sc2.log" "$SC_PORT" || fail "4: sc did not restart"
L0="$(wait_leader_p tx 0)" || { cat "$WORK/sc2.log" >&2; fail "4: tx[0] has no leader after sc restart"; }
L1="$(wait_leader_p tx 1)" || { cat "$WORK/sc2.log" >&2; fail "4: tx[1] has no leader after sc restart"; }
S42="$(python3 "$PROBE" status "$SC" --txn-id "$T42")" || fail "4: status txn2 before write failed"
expect_ok "4: status txn2 after sc restart" "$S42"
[ "$(json_str "$S42" state)" = "open" ] || fail "4: open cluster txn did not survive sc restart: $S42"
P420="$(retry_produce_txn "$L0" tx 0 "$T42" "$PID4" "$EP4" 2 d)" || fail "4: post-restart txn data failed: $P420"
expect_ok "4: post-restart txn data" "$P420"
[ "$(json_num "$P420" base)" = "2" ] || fail "4: post-restart txn data did not start at 2: $P420"
C42="$(python3 "$PROBE" commit "$SC" --txn-id "$T42" --producer-id "$PID4" --epoch "$EP4")" ||
  fail "4: commit txn2 after sc restart failed"
expect_ok "4: commit txn2 after sc restart" "$C42"
M420="$(retry_marker "$L0" tx 0 "$T42" commit)" || fail "4: txn2 marker failed"
expect_ok "4: txn2 marker" "$M420"
[ "$(json_num "$M420" offset)" = "3" ] || fail "4: txn2 marker offset was not 3: $M420"
LS42="$(retry_logstate "$L0" tx 0)" || fail "4: logstate after txn2 failed"
expect_ok "4: logstate after txn2" "$LS42"
[ "$(json_num "$LS42" lso)" = "3" ] && [ "$(json_num "$LS42" leo)" = "3" ] && [ "$(json_len "$LS42" open)" = "0" ] ||
  fail "4: tx[0] LSO/LEO after txn2 wrong: $LS42"

# committed decision without marker, then sc restart
B43="$(python3 "$PROBE" begin "$SC" --producer-id "$PID4" --epoch "$EP4")" || fail "4: sc begin txn3 failed"
expect_ok "4: sc begin txn3" "$B43"
T43="$(json_str "$B43" txn_id)"
expect_ok "4: sc add txn3" "$(python3 "$PROBE" add "$SC" --txn-id "$T43" --producer-id "$PID4" --epoch "$EP4" --part tx:1)"
P431="$(retry_produce_txn "$L1" tx 1 "$T43" "$PID4" "$EP4" 1 e)" || fail "4: txn3 data failed"
expect_ok "4: txn3 data" "$P431"
[ "$(json_num "$P431" base)" = "1" ] || fail "4: txn3 data did not start at 1: $P431"
C43="$(python3 "$PROBE" commit "$SC" --txn-id "$T43" --producer-id "$PID4" --epoch "$EP4")" ||
  fail "4: commit txn3 failed"
expect_ok "4: commit txn3" "$C43"
stop_sc
start_sc "$WORK/sc3.log" "$SC_PORT" || fail "4: sc did not restart (missing marker)"
L0="$(wait_leader_p tx 0)" || { cat "$WORK/sc3.log" >&2; fail "4: tx[0] has no leader after sc restart 2"; }
L1="$(wait_leader_p tx 1)" || { cat "$WORK/sc3.log" >&2; fail "4: tx[1] has no leader after sc restart 2"; }
S43="$(python3 "$PROBE" status "$SC" --txn-id "$T43")" || fail "4: status txn3 after sc restart failed"
expect_ok "4: status txn3 after sc restart" "$S43"
[ "$(json_str "$S43" state)" = "committed" ] || fail "4: committed cluster decision lost across sc restart: $S43"
[ "$(json_len "$S43" partitions)" = "1" ] || fail "4: cluster participants lost across sc restart: $S43"
M431="$(retry_marker "$L1" tx 1 "$T43" commit)" || fail "4: recovery marker txn3 failed"
expect_ok "4: recovery marker txn3" "$M431"
[ "$(json_num "$M431" offset)" = "2" ] || fail "4: txn3 recovery marker offset was not 2: $M431"
LS431="$(retry_logstate "$L1" tx 1)" || fail "4: logstate tx[1] after txn3 failed"
expect_ok "4: logstate tx[1] after txn3" "$LS431"
[ "$(json_num "$LS431" lso)" = "2" ] && [ "$(json_num "$LS431" leo)" = "2" ] && [ "$(json_len "$LS431" markers)" = "2" ] ||
  fail "4: tx[1] LSO/LEO after txn3 recovery wrong: $LS431"

# re-initialized producer fences old epoch; new epoch can begin/commit a new txn
REINIT4="$(python3 "$PROBE1" init "$SC" --producer-id "$PID4")" || fail "4: sc re-init failed"
expect_ok "4: sc re-init" "$REINIT4"
[ "$(json_num "$REINIT4" producer_epoch)" = "1" ] || fail "4: sc re-init did not bump epoch to 1: $REINIT4"
OLD_BEGIN="$(python3 "$PROBE" begin "$SC" --producer-id "$PID4" --epoch "$EP4")" || fail "4: old-epoch begin probe failed"
expect_err "4: cluster old-epoch begin" "$OLD_BEGIN" 6 "fenced"
OLD_COMMIT="$(python3 "$PROBE" commit "$SC" --txn-id "$T43" --producer-id "$PID4" --epoch "$EP4")" ||
  fail "4: old-epoch commit probe failed"
expect_err "4: cluster old-epoch commit" "$OLD_COMMIT" 6 "fenced"
NEW_COMMIT_OLD="$(python3 "$PROBE" commit "$SC" --txn-id "$T43" --producer-id "$PID4" --epoch 1)" ||
  fail "4: new-epoch commit of old txn probe failed"
expect_err "4: cluster new epoch adopting old txn" "$NEW_COMMIT_OLD" 6 "belongs to producer epoch"

B44="$(python3 "$PROBE" begin "$SC" --producer-id "$PID4" --epoch 1)" || fail "4: new-epoch begin failed"
expect_ok "4: new-epoch begin" "$B44"
T44="$(json_str "$B44" txn_id)"
expect_ok "4: add txn4" "$(python3 "$PROBE" add "$SC" --txn-id "$T44" --producer-id "$PID4" --epoch 1 --part tx:0)"
P440="$(retry_produce_txn "$L0" tx 0 "$T44" "$PID4" 1 0 f)" || fail "4: txn4 data failed"
expect_ok "4: txn4 data" "$P440"
[ "$(json_num "$P440" base)" = "3" ] || fail "4: txn4 data did not start at 3: $P440"
C44="$(python3 "$PROBE" commit "$SC" --txn-id "$T44" --producer-id "$PID4" --epoch 1)" ||
  fail "4: commit txn4 failed"
expect_ok "4: commit txn4" "$C44"
[ "$(json_str "$C44" state)" = "committed" ] || fail "4: txn4 commit state wrong: $C44"
M440="$(retry_marker "$L0" tx 0 "$T44" commit)" || fail "4: txn4 marker failed"
expect_ok "4: txn4 marker" "$M440"
[ "$(json_num "$M440" offset)" = "4" ] || fail "4: txn4 marker offset was not 4: $M440"
LS44="$(retry_logstate "$L0" tx 0)" || fail "4: final cluster logstate failed"
expect_ok "4: final cluster logstate" "$LS44"
[ "$(json_num "$LS44" lso)" = "4" ] && [ "$(json_num "$LS44" leo)" = "4" ] &&
  [ "$(json_len "$LS44" open)" = "0" ] && [ "$(json_len "$LS44" markers)" = "3" ] ||
  fail "4: cluster final tx[0] state wrong: $LS44"
[ "$(consume_count tx 0 "$L0" "$WORK/c4final.txt")" = "4" ] ||
  fail "4: cluster old read path record count changed: $(consume_count tx 0 "$L0" "$WORK/c4final.txt")"
pass "4: cluster coordinator/markers, role boundaries, SC-down fail-closed, sc restart recovery, epoch fencing"

# =========================================================================
# Leg 5: contract guard — C2 is not EOS and pipeline opt-in does not exist
# =========================================================================
python3 - "$WORK" <<'PY'
import json
import sys

work = sys.argv[1]
single = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "txn-sem"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "txn-sem-events"},
        "sink": {"type": "stdout"},
    },
}
json.dump(single, open(work + "/single.json", "w"))
refuse = json.loads(json.dumps(single))
refuse["metadata"]["name"] = "txn-sem-refuse"
refuse["spec"]["topic"]["name"] = "txn-sem-refuse-events"
refuse["spec"]["state"] = {"topic": "txn-sem-refuse-state"}
refuse["spec"]["delivery"] = {"transactional": True}
json.dump(refuse, open(work + "/refuse.json", "w"))
PY
printf '{"v":1}\n' > "$WORK/in.txt"
"$EXE" pipeline plan -f "$WORK/single.json" --data-dir "$WORK/plan-data" > "$WORK/single.plan" 2>&1 ||
  { cat "$WORK/single.plan" >&2; fail "5: pipeline plan failed"; }
grep -qxF "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off" "$WORK/single.plan" ||
  fail "5: pipeline plan no longer declares at-least-once / unsupported EOS+transactions: $(grep '^semantics:' "$WORK/single.plan" || true)"
if "$EXE" pipeline apply -f "$WORK/refuse.json" --data-dir "$WORK/refuse-data" > "$WORK/refuse.out" 2>&1; then
  fail "5: delivery.transactional was accepted"
fi
grep -qF '$.spec.delivery.transactional: [unsupported-transactional]' "$WORK/refuse.out" ||
  fail "5: delivery.transactional refusal did not name the unsupported shape: $(cat "$WORK/refuse.out")"
grep -qF 'transactional mode supports only a topic or group source' "$WORK/refuse.out" ||
  fail "5: delivery.transactional refusal did not name the source/sink boundary: $(cat "$WORK/refuse.out")"
pass "5: contract guard — default EOS/transactions still unsupported; delivery.transactional opt-in refuses unsupported shapes"

echo "E2E-P229-EOS-TRANSACTIONS: $PASS passed"
