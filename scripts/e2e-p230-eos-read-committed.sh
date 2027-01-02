#!/bin/bash
# E2E-P230-EOS-READ-COMMITTED: C3 opt-in read_committed visibility.
#
# C3 is a visibility primitive, not EOS: offsets/state/output are still not
# one transaction (C4). The gate pins:
#
#   1. standalone serve: --read-committed / CMD_FETCH_READ_COMMITTED hide open
#      transactions, expose committed data only after the commit marker, skip
#      aborted data, never return markers, stop at LSO, and leave the old
#      uncommitted and HW-bounded (--committed) reads unchanged.
#   2. LSO bound, window progress: non-transactional records at/past LSO are
#      held; windows over hidden records advance scan_end without skipping
#      visible records; two concurrent readers at different offsets see a
#      consistent visible set.
#   3. standalone restarts (and local --data-dir read): open/committed/aborted
#      visibility survives restarts, a committed decision without a marker
#      stays hidden until the marker arrives, and the local CLI read agrees.
#   4. cluster + leader move: read_committed on a new leader rebuilds the same
#      visibility from replicated frames; open txn data stays hidden across
#      moves and becomes visible only after its commit marker.
#   5. state replay uses the committed view: state migrate --dry-run loads
#      non-transactional and committed transactional state, never open/aborted
#      transactional state.
#   6. contract guard: pipeline plan still declares EOS/transactions
#      unsupported and delivery.transactional is refused by name for an unsupported shape (C4 opt-in only).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/txn_probe.py"
PROBE1="$ROOT/scripts/idempotent_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p230.XXXXXX)"
PASS=0
PIDS=""
SERVE_PID=""
SERVE=""
SERVE_PORT=""
SC_PID=""
SC=""
SC_PORT=""

fail() { echo "E2E-P230-EOS-READ-COMMITTED FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P230-EOS-READ-COMMITTED PASS: $*"; PASS=$((PASS + 1)); }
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
spu_addr() { grep -o '127\.0\.0\.1:[0-9]*' "$1" | head -1; }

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
wait_offsets() { # leader topic partition expected
  local out=""
  for _ in $(seq 1 100); do
    out="$("$EXE" cluster offsets --topic "$2" --partition "$3" --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$4" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
wait_visible() { # leader topic partition expected_values
  local out=""
  for _ in $(seq 1 120); do
    out="$(python3 "$PROBE" fetch-rc "$1" --topic "$2" --partition "$3" --from 0 --max 100)"
    [ "$(json_values "$out")" = "$4" ] && { printf '%s' "$out"; return 0; }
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
json_values() { python3 -c '
import json,sys
d=json.loads(sys.argv[1])
print(",".join(e.get("value","") for e in d.get("entries",[])))
' "$1"; }
json_offsets() { python3 -c '
import json,sys
d=json.loads(sys.argv[1])
print(",".join(str(e.get("offset","")) for e in d.get("entries",[])))
' "$1"; }
expect_ok() { [ "$(json_bool "$2" ok)" = "true" ] || fail "$1: expected ok, got $2"; }
expect_err() { # label json code text
  [ "$(json_bool "$2" ok)" = "false" ] || fail "$1: expected refusal, got $2"
  [ "$(json_num "$2" error_code)" = "$3" ] || fail "$1: expected error_code $3, got $2"
  case "$(json_str "$2" error)" in
    *"$4"*) ;;
    *) fail "$1: refusal did not mention '$4': $2" ;;
  esac
}
expect_values() { # label json expected-values
  [ "$(json_bool "$2" ok)" = "true" ] || fail "$1: expected ok, got $2"
  [ "$(json_values "$2")" = "$3" ] || fail "$1: visible values were '$(json_values "$2")', want '$3': $2"
}
consume_vals() { # topic partition remote outfile extra-flags...
  local topic=$1 part=$2 remote=$3 out=$4
  shift 4
  "$EXE" consume --topic "$topic" --partition "$part" --from 0 --remote "$remote" "$@" > "$out" 2> "$out.err" ||
    { cat "$out.err" >&2; fail "consume $topic[$part] failed"; }
  cut -f4 "$out" | paste -sd, -
}
fetch_rc() { python3 "$PROBE" fetch-rc "$@"; }

# =========================================================================
# Leg 1: standalone serve visibility basics and old read modes
# =========================================================================
mkdir -p "$WORK/data1"
start_serve "$WORK/serve1.log" "$WORK/data1" 0 || fail "1: serve did not start"
HELLO="$(python3 "$PROBE" hello "$SERVE")" || fail "1: hello failed"
expect_ok "1: hello" "$HELLO"
[ $(( $(json_num "$HELLO" caps) & 4 )) -eq 4 ] ||
  fail "1: serve did not advertise read_committed (bit 2): $HELLO"
[ $(( $(json_num "$HELLO" caps) & 3 )) -eq 3 ] ||
  fail "1: serve lost the C1/C2 capability bits: $HELLO"
INIT1="$(python3 "$PROBE1" init "$SERVE")" || fail "1: init failed"
expect_ok "1: init" "$INIT1"
P1="$(json_num "$INIT1" producer_id)"
E1="$(json_num "$INIT1" producer_epoch)"

N0="$(python3 "$PROBE1" produce "$SERVE" --topic t1 --partition 0 --values n0)" || fail "1: n0 produce failed"
expect_ok "1: n0" "$N0"
[ "$(json_num "$N0" base)" = "0" ] || fail "1: n0 not at 0: $N0"
B1="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P1" --epoch "$E1")" || fail "1: begin failed"
expect_ok "1: begin" "$B1"
T1="$(json_str "$B1" txn_id)"
expect_ok "1: add" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T1" --producer-id "$P1" --epoch "$E1" --part t1:0)"
P10="$(python3 "$PROBE" produce "$SERVE" --topic t1 --partition 0 --values a1,a2 --producer-id "$P1" --epoch "$E1" --sequence 0 --txn-id "$T1")" ||
  fail "1: txn data failed"
expect_ok "1: txn data" "$P10"
[ "$(json_num "$P10" base)" = "1" ] && [ "$(json_num "$P10" count)" = "2" ] ||
  fail "1: txn data offsets wrong: $P10"
N1="$(python3 "$PROBE1" produce "$SERVE" --topic t1 --partition 0 --values n1)" || fail "1: n1 produce failed"
expect_ok "1: n1" "$N1"
[ "$(json_num "$N1" base)" = "3" ] || fail "1: n1 not at 3: $N1"
LS1="$(python3 "$PROBE" logstate "$SERVE" --topic t1 --partition 0)" || fail "1: logstate failed"
expect_ok "1: logstate" "$LS1"
[ "$(json_num "$LS1" leo)" = "4" ] && [ "$(json_num "$LS1" lso)" = "1" ] &&
  [ "$(json_len "$LS1" open)" = "1" ] && [ "$(json_at "$LS1" open.0.txn_id)" = "$T1" ] ||
  fail "1: LSO/open state while txn1 open wrong: $LS1"

RC_OPEN="$(fetch_rc "$SERVE" --topic t1 --partition 0 --from 0 --max 100)" || fail "1: read_committed fetch failed"
expect_values "1: open txn hidden" "$RC_OPEN" "n0"
[ "$(json_num "$RC_OPEN" scan_end)" = "1" ] || fail "1: scan_end did not stop at LSO 1: $RC_OPEN"
[ "$(json_num "$RC_OPEN" high_watermark)" = "4" ] || fail "1: high_watermark wrong: $RC_OPEN"
[ "$(json_offsets "$RC_OPEN")" = "0" ] || fail "1: hidden records leaked into offsets: $RC_OPEN"
[ "$(consume_vals t1 0 "$SERVE" "$WORK/rc-open.txt" --read-committed)" = "n0" ] ||
  fail "1: CLI --read-committed did not hide the open transaction"
[ "$(consume_vals t1 0 "$SERVE" "$WORK/old-open.txt")" = "n0,a1,a2,n1" ] ||
  fail "1: old uncommitted read changed"
[ "$(consume_vals t1 0 "$SERVE" "$WORK/hw-open.txt" --committed)" = "n0,a1,a2,n1" ] ||
  fail "1: HW-bounded --committed read changed"
if "$EXE" consume --topic t1 --partition 0 --remote "$SERVE" --committed --read-committed > "$WORK/both.out" 2>&1; then
  fail "1: --committed and --read-committed were accepted together"
fi
grep -qF "different opt-in read modes" "$WORK/both.out" ||
  fail "1: mixed read-mode refusal did not name the modes: $(cat "$WORK/both.out")"

# A durable commit decision alone does not expose anything: the marker is the
# visibility point.
C1="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T1" --producer-id "$P1" --epoch "$E1")" || fail "1: commit failed"
expect_ok "1: commit" "$C1"
[ "$(json_str "$C1" state)" = "committed" ] || fail "1: commit state wrong: $C1"
RC_NO_MARK="$(fetch_rc "$SERVE" --topic t1 --partition 0 --from 0 --max 100)" || fail "1: fetch after commit failed"
expect_values "1: committed decision without marker still hidden" "$RC_NO_MARK" "n0"
[ "$(json_num "$RC_NO_MARK" scan_end)" = "1" ] || fail "1: LSO moved before the commit marker: $RC_NO_MARK"
M1="$(python3 "$PROBE" marker "$SERVE" --topic t1 --partition 0 --txn-id "$T1" --kind commit)" || fail "1: marker failed"
expect_ok "1: marker" "$M1"
[ "$(json_num "$M1" offset)" = "4" ] || fail "1: commit marker offset wrong: $M1"
RC_COMMITTED="$(fetch_rc "$SERVE" --topic t1 --partition 0 --from 0 --max 100)" || fail "1: fetch after marker failed"
expect_values "1: committed txn visible" "$RC_COMMITTED" "n0,a1,a2,n1"
[ "$(json_offsets "$RC_COMMITTED")" = "0,1,2,3" ] || fail "1: committed offsets wrong: $RC_COMMITTED"
[ "$(json_num "$RC_COMMITTED" scan_end)" = "4" ] || fail "1: scan_end after commit marker was not LEO 4: $RC_COMMITTED"
[ "$(consume_vals t1 0 "$SERVE" "$WORK/rc-commit.txt" --read-committed)" = "n0,a1,a2,n1" ] ||
  fail "1: CLI --read-committed did not show committed data"

# Aborted transaction: data skipped, still readable through the old path.
B2="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P1" --epoch "$E1")" || fail "1: begin txn2 failed"
expect_ok "1: begin txn2" "$B2"
T2="$(json_str "$B2" txn_id)"
expect_ok "1: add txn2" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T2" --producer-id "$P1" --epoch "$E1" --part t1:0)"
P20="$(python3 "$PROBE" produce "$SERVE" --topic t1 --partition 0 --values bad1,bad2 --producer-id "$P1" --epoch "$E1" --sequence 2 --txn-id "$T2")" ||
  fail "1: txn2 data failed"
expect_ok "1: txn2 data" "$P20"
[ "$(json_num "$P20" base)" = "4" ] || fail "1: txn2 data base wrong: $P20"
A2="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T2" --producer-id "$P1" --epoch "$E1")" || fail "1: abort failed"
expect_ok "1: abort" "$A2"
M2="$(python3 "$PROBE" marker "$SERVE" --topic t1 --partition 0 --txn-id "$T2" --kind abort)" || fail "1: abort marker failed"
expect_ok "1: abort marker" "$M2"
[ "$(json_num "$M2" offset)" = "6" ] || fail "1: abort marker offset wrong: $M2"
RC_ABORT="$(fetch_rc "$SERVE" --topic t1 --partition 0 --from 0 --max 100)" || fail "1: fetch after abort failed"
expect_values "1: aborted data skipped" "$RC_ABORT" "n0,a1,a2,n1"
[ "$(json_num "$RC_ABORT" scan_end)" = "6" ] || fail "1: scan_end did not advance past aborted data to LEO 6: $RC_ABORT"
[ "$(json_len "$RC_ABORT" entries)" = "4" ] || fail "1: markers became entries: $RC_ABORT"
[ "$(consume_vals t1 0 "$SERVE" "$WORK/old-abort.txt")" = "n0,a1,a2,n1,bad1,bad2" ] ||
  fail "1: old read path lost aborted data"
[ "$(consume_vals t1 0 "$SERVE" "$WORK/rc-abort.txt" --read-committed)" = "n0,a1,a2,n1" ] ||
  fail "1: CLI --read-committed returned aborted data"
LS1F="$(python3 "$PROBE" logstate "$SERVE" --topic t1 --partition 0)" || fail "1: final logstate failed"
expect_ok "1: final logstate" "$LS1F"
[ "$(json_num "$LS1F" leo)" = "6" ] && [ "$(json_num "$LS1F" lso)" = "6" ] &&
  [ "$(json_len "$LS1F" open)" = "0" ] && [ "$(json_len "$LS1F" markers)" = "2" ] &&
  [ "$(json_at "$LS1F" markers.0.kind)" = "commit" ] && [ "$(json_at "$LS1F" markers.0.offset)" = "4" ] &&
  [ "$(json_at "$LS1F" markers.1.kind)" = "abort" ] && [ "$(json_at "$LS1F" markers.1.offset)" = "6" ] ||
  fail "1: final transaction view wrong: $LS1F"
pass "1: serve read_committed hides open/aborted data, commits at the marker, old modes unchanged"

# =========================================================================
# Leg 2: LSO bound, window progress across hidden records, concurrent readers
# =========================================================================
INIT2="$(python3 "$PROBE1" init "$SERVE")" || fail "2: init failed"
expect_ok "2: init" "$INIT2"
P2="$(json_num "$INIT2" producer_id)"
E2="$(json_num "$INIT2" producer_epoch)"

# t2: open txn at 0,1; a non-transactional record at 2 is held by LSO 0.
B3="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P2" --epoch "$E2")" || fail "2: begin C failed"
expect_ok "2: begin C" "$B3"
T3="$(json_str "$B3" txn_id)"
expect_ok "2: add C" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T3" --producer-id "$P2" --epoch "$E2" --part t2:0)"
P30="$(python3 "$PROBE" produce "$SERVE" --topic t2 --partition 0 --values c1,c2 --producer-id "$P2" --epoch "$E2" --sequence 0 --txn-id "$T3")" ||
  fail "2: txn C data failed"
expect_ok "2: txn C data" "$P30"
LATE="$(python3 "$PROBE1" produce "$SERVE" --topic t2 --partition 0 --values late)" || fail "2: late non-txn produce failed"
expect_ok "2: late non-txn" "$LATE"
[ "$(json_num "$LATE" base)" = "2" ] || fail "2: late record not at 2: $LATE"
RC_HELD="$(fetch_rc "$SERVE" --topic t2 --partition 0 --from 0 --max 100)" || fail "2: held fetch failed"
expect_values "2: non-txn past LSO held" "$RC_HELD" ""
[ "$(json_num "$RC_HELD" scan_end)" = "0" ] || fail "2: from 0 below LSO 0 must not advance: $RC_HELD"
[ "$(json_num "$RC_HELD" high_watermark)" = "3" ] || fail "2: high_watermark wrong for t2: $RC_HELD"
[ "$(consume_vals t2 0 "$SERVE" "$WORK/old-t2.txt")" = "c1,c2,late" ] ||
  fail "2: old read path did not see the open txn and held record"
RC_PAST="$(fetch_rc "$SERVE" --topic t2 --partition 0 --from 2 --max 100)" || fail "2: fetch from 2 failed"
expect_values "2: from past LSO hidden" "$RC_PAST" ""
[ "$(json_num "$RC_PAST" scan_end)" = "2" ] || fail "2: from past LSO must not advance: $RC_PAST"
C3="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T3" --producer-id "$P2" --epoch "$E2")" || fail "2: commit C failed"
expect_ok "2: commit C" "$C3"
expect_ok "2: marker C" "$(python3 "$PROBE" marker "$SERVE" --topic t2 --partition 0 --txn-id "$T3" --kind commit)"
RC_RELEASED="$(fetch_rc "$SERVE" --topic t2 --partition 0 --from 0 --max 100)" || fail "2: released fetch failed"
expect_values "2: LSO release exposes txn + held non-txn" "$RC_RELEASED" "c1,c2,late"
[ "$(json_num "$RC_RELEASED" scan_end)" = "3" ] || fail "2: scan_end after release wrong: $RC_RELEASED"

# t3: five aborted records at 0..4, abort marker at 5 (no offset), then a
# non-transactional record that shares offset 5. Windows of 2 raw records
# advance across the hidden prefix and still return the visible tail.
B4="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P2" --epoch "$E2")" || fail "2: begin D failed"
expect_ok "2: begin D" "$B4"
T4="$(json_str "$B4" txn_id)"
expect_ok "2: add D" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T4" --producer-id "$P2" --epoch "$E2" --part t3:0)"
P40="$(python3 "$PROBE" produce "$SERVE" --topic t3 --partition 0 --values d0,d1,d2,d3,d4 --producer-id "$P2" --epoch "$E2" --sequence 0 --txn-id "$T4")" ||
  fail "2: txn D data failed"
expect_ok "2: txn D data" "$P40"
A4="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T4" --producer-id "$P2" --epoch "$E2")" || fail "2: abort D failed"
expect_ok "2: abort D" "$A4"
M4="$(python3 "$PROBE" marker "$SERVE" --topic t3 --partition 0 --txn-id "$T4" --kind abort)" || fail "2: marker D failed"
expect_ok "2: marker D" "$M4"
[ "$(json_num "$M4" offset)" = "5" ] || fail "2: abort marker D offset wrong: $M4"
N5="$(python3 "$PROBE1" produce "$SERVE" --topic t3 --partition 0 --values n5)" || fail "2: n5 produce failed"
expect_ok "2: n5" "$N5"
[ "$(json_num "$N5" base)" = "5" ] || fail "2: n5 not at 5: $N5"
W1="$(fetch_rc "$SERVE" --topic t3 --partition 0 --from 0 --max 2)" || fail "2: t3 window 1 failed"
expect_values "2: t3 window 1 hidden" "$W1" ""
[ "$(json_num "$W1" scan_end)" = "2" ] || fail "2: t3 window 1 scan_end wrong: $W1"
W2="$(fetch_rc "$SERVE" --topic t3 --partition 0 --from 2 --max 2)" || fail "2: t3 window 2 failed"
expect_values "2: t3 window 2 hidden" "$W2" ""
[ "$(json_num "$W2" scan_end)" = "4" ] || fail "2: t3 window 2 scan_end wrong: $W2"
W3="$(fetch_rc "$SERVE" --topic t3 --partition 0 --from 4 --max 2)" || fail "2: t3 window 3 failed"
expect_values "2: t3 window 3 visible" "$W3" "n5"
[ "$(json_offsets "$W3")" = "5" ] || fail "2: t3 visible offset wrong: $W3"
[ "$(json_num "$W3" scan_end)" = "6" ] || fail "2: t3 window 3 scan_end wrong: $W3"
W4="$(fetch_rc "$SERVE" --topic t3 --partition 0 --from 0 --max 100)" || fail "2: t3 full window failed"
expect_values "2: t3 aborted prefix skipped" "$W4" "n5"
[ "$(json_num "$W4" scan_end)" = "6" ] || fail "2: t3 full scan_end wrong: $W4"
[ "$(consume_vals t3 0 "$SERVE" "$WORK/old-t3.txt")" = "d0,d1,d2,d3,d4,n5" ] ||
  fail "2: old read path lost aborted t3 records"
[ "$(consume_vals t3 0 "$SERVE" "$WORK/rc-t3.txt" --read-committed)" = "n5" ] ||
  fail "2: CLI --read-committed did not skip the aborted prefix"

# t4: visible 0..3, aborted x at 4, abort marker at 5. Two concurrent readers
# starting at 0 and 2 see disjoint, consistent windows of the same log.
V4="$(python3 "$PROBE1" produce "$SERVE" --topic t4 --partition 0 --values v0,v1,v2,v3)" || fail "2: t4 visible produce failed"
expect_ok "2: t4 visible" "$V4"
[ "$(json_num "$V4" base)" = "0" ] || fail "2: t4 visible base wrong: $V4"
B5="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P2" --epoch "$E2")" || fail "2: begin E failed"
expect_ok "2: begin E" "$B5"
T5="$(json_str "$B5" txn_id)"
expect_ok "2: add E" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T5" --producer-id "$P2" --epoch "$E2" --part t4:0)"
P50="$(python3 "$PROBE" produce "$SERVE" --topic t4 --partition 0 --values x --producer-id "$P2" --epoch "$E2" --sequence 0 --txn-id "$T5")" ||
  fail "2: txn E data failed"
expect_ok "2: txn E data" "$P50"
A5="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T5" --producer-id "$P2" --epoch "$E2")" || fail "2: abort E failed"
expect_ok "2: abort E" "$A5"
M5="$(python3 "$PROBE" marker "$SERVE" --topic t4 --partition 0 --txn-id "$T5" --kind abort)" || fail "2: marker E failed"
expect_ok "2: marker E" "$M5"
[ "$(json_num "$M5" offset)" = "5" ] || fail "2: abort marker E offset wrong: $M5"
fetch_rc "$SERVE" --topic t4 --partition 0 --from 0 --max 2 > "$WORK/ra.json" &
RA_PID=$!
PIDS="$PIDS $RA_PID"
fetch_rc "$SERVE" --topic t4 --partition 0 --from 2 --max 100 > "$WORK/rb.json" &
RB_PID=$!
PIDS="$PIDS $RB_PID"
wait "$RA_PID" || fail "2: concurrent reader A failed"
wait "$RB_PID" || fail "2: concurrent reader B failed"
RA="$(cat "$WORK/ra.json")"
RB="$(cat "$WORK/rb.json")"
expect_values "2: concurrent reader A" "$RA" "v0,v1"
[ "$(json_num "$RA" scan_end)" = "2" ] || fail "2: reader A scan_end wrong: $RA"
expect_values "2: concurrent reader B" "$RB" "v2,v3"
[ "$(json_num "$RB" scan_end)" = "5" ] || fail "2: reader B scan_end wrong: $RB"
[ "$(consume_vals t4 0 "$SERVE" "$WORK/old-t4.txt")" = "v0,v1,v2,v3,x" ] ||
  fail "2: old read path lost t4 aborted data"
[ "$(consume_vals t4 0 "$SERVE" "$WORK/rc-t4.txt" --read-committed)" = "v0,v1,v2,v3" ] ||
  fail "2: CLI --read-committed t4 visibility wrong"
pass "2: LSO bound holds non-transactional records, windows advance across hidden records, concurrent readers agree"

# =========================================================================
# Leg 3: standalone restarts and the local --data-dir read
# =========================================================================
stop_serve
mkdir -p "$WORK/data3"
start_serve "$WORK/serve3.log" "$WORK/data3" 0 || fail "3: serve did not start"
INIT3="$(python3 "$PROBE1" init "$SERVE")" || fail "3: init failed"
expect_ok "3: init" "$INIT3"
P3="$(json_num "$INIT3" producer_id)"
E3="$(json_num "$INIT3" producer_epoch)"
N3="$(python3 "$PROBE1" produce "$SERVE" --topic t --partition 0 --values n0)" || fail "3: n0 failed"
expect_ok "3: n0" "$N3"
B31="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P3" --epoch "$E3")" || fail "3: begin A failed"
expect_ok "3: begin A" "$B31"
T31="$(json_str "$B31" txn_id)"
expect_ok "3: add A" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T31" --producer-id "$P3" --epoch "$E3" --part t:0)"
P310="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values a1,a2 --producer-id "$P3" --epoch "$E3" --sequence 0 --txn-id "$T31")" ||
  fail "3: txn A data failed"
expect_ok "3: txn A data" "$P310"
stop_serve
# Local read of the same data dir: the CLI agrees with the wire view.
LOCAL_RC="$("$EXE" consume --topic t --data-dir "$WORK/data3" --read-committed 2> "$WORK/local-rc.err" | cut -f4 | paste -sd, -)"
[ "$LOCAL_RC" = "n0" ] || fail "3: local --read-committed did not hide the open txn (got '$LOCAL_RC')"
LOCAL_OLD="$("$EXE" consume --topic t --data-dir "$WORK/data3" 2> "$WORK/local-old.err" | cut -f4 | paste -sd, -)"
[ "$LOCAL_OLD" = "n0,a1,a2" ] || fail "3: local old read changed (got '$LOCAL_OLD')"
start_serve "$WORK/serve3b.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not restart (open txn)"
RC3A="$(fetch_rc "$SERVE" --topic t --partition 0 --from 0 --max 100)" || fail "3: fetch after restart failed"
expect_values "3: open txn stays hidden after restart" "$RC3A" "n0"
[ "$(json_num "$RC3A" scan_end)" = "1" ] || fail "3: LSO after restart wrong: $RC3A"
S31="$(python3 "$PROBE" logstate "$SERVE" --topic t --partition 0)" || fail "3: logstate after restart failed"
expect_ok "3: logstate after restart" "$S31"
[ "$(json_num "$S31" lso)" = "1" ] && [ "$(json_len "$S31" open)" = "1" ] && [ "$(json_at "$S31" open.0.txn_id)" = "$T31" ] ||
  fail "3: open transaction did not survive restart: $S31"

# A committed decision without a marker still holds visibility across restart.
C31="$(python3 "$PROBE" commit "$SERVE" --txn-id "$T31" --producer-id "$P3" --epoch "$E3")" || fail "3: commit A failed"
expect_ok "3: commit A" "$C31"
stop_serve
start_serve "$WORK/serve3c.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not restart (missing marker)"
RC3B="$(fetch_rc "$SERVE" --topic t --partition 0 --from 0 --max 100)" || fail "3: fetch before marker failed"
expect_values "3: committed decision without marker stays hidden" "$RC3B" "n0"
[ "$(json_num "$RC3B" scan_end)" = "1" ] || fail "3: LSO moved before marker after restart: $RC3B"
M31="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T31" --kind commit)" || fail "3: marker A failed"
expect_ok "3: marker A" "$M31"
[ "$(json_num "$M31" offset)" = "3" ] || fail "3: marker A offset wrong: $M31"
RC3C="$(fetch_rc "$SERVE" --topic t --partition 0 --from 0 --max 100)" || fail "3: fetch after marker failed"
expect_values "3: marker exposes committed txn after restart" "$RC3C" "n0,a1,a2"
[ "$(json_num "$RC3C" scan_end)" = "3" ] || fail "3: scan_end after marker wrong: $RC3C"

# Open txn B across a restart, then abort it.
B32="$(python3 "$PROBE" begin "$SERVE" --producer-id "$P3" --epoch "$E3")" || fail "3: begin B failed"
expect_ok "3: begin B" "$B32"
T32="$(json_str "$B32" txn_id)"
expect_ok "3: add B" "$(python3 "$PROBE" add "$SERVE" --txn-id "$T32" --producer-id "$P3" --epoch "$E3" --part t:0)"
P320="$(python3 "$PROBE" produce "$SERVE" --topic t --partition 0 --values b1 --producer-id "$P3" --epoch "$E3" --sequence 2 --txn-id "$T32")" ||
  fail "3: txn B data failed"
expect_ok "3: txn B data" "$P320"
[ "$(json_num "$P320" base)" = "3" ] || fail "3: txn B data base wrong: $P320"
stop_serve
start_serve "$WORK/serve3d.log" "$WORK/data3" "$SERVE_PORT" || fail "3: serve did not restart (open B)"
RC3D="$(fetch_rc "$SERVE" --topic t --partition 0 --from 0 --max 100)" || fail "3: fetch open B failed"
expect_values "3: open B hidden after restart" "$RC3D" "n0,a1,a2"
[ "$(json_num "$RC3D" scan_end)" = "3" ] || fail "3: LSO with open B after restart wrong: $RC3D"
A32="$(python3 "$PROBE" abort "$SERVE" --txn-id "$T32" --producer-id "$P3" --epoch "$E3")" || fail "3: abort B failed"
expect_ok "3: abort B" "$A32"
M32="$(python3 "$PROBE" marker "$SERVE" --topic t --partition 0 --txn-id "$T32" --kind abort)" || fail "3: marker B failed"
expect_ok "3: marker B" "$M32"
[ "$(json_num "$M32" offset)" = "4" ] || fail "3: marker B offset wrong: $M32"
RC3E="$(fetch_rc "$SERVE" --topic t --partition 0 --from 0 --max 100)" || fail "3: final fetch failed"
expect_values "3: aborted B skipped, prior committed data intact" "$RC3E" "n0,a1,a2"
[ "$(json_num "$RC3E" scan_end)" = "4" ] || fail "3: final scan_end wrong: $RC3E"
[ "$(consume_vals t 0 "$SERVE" "$WORK/old-t.txt")" = "n0,a1,a2,b1" ] ||
  fail "3: old read path lost b1 after abort"
[ "$(consume_vals t 0 "$SERVE" "$WORK/rc-t.txt" --read-committed)" = "n0,a1,a2" ] ||
  fail "3: CLI --read-committed after abort wrong"

# Retention/compaction boundary: an open transaction's LSO lowers the storage
# floor (the log itself must not delete above the stable offset). Start a
# fresh broker with roll + retention enabled.
stop_serve
mkdir -p "$WORK/data-ret"
MOONFLUX_ROLL_BYTES=40 MOONFLUX_RETAIN_BYTES=1 MOONFLUX_RETAIN_MS=1   start_serve "$WORK/serve-ret.log" "$WORK/data-ret" 0 || fail "3: retention serve did not start"
INITR="$(python3 "$PROBE1" init "$SERVE")" || fail "3: retention init failed"
expect_ok "3: retention init" "$INITR"
PR="$(json_num "$INITR" producer_id)"
ER="$(json_num "$INITR" producer_epoch)"
NR="$(python3 "$PROBE1" produce "$SERVE" --topic ret --partition 0 --values n0)" || fail "3: ret n0 failed"
expect_ok "3: ret n0" "$NR"
BR="$(python3 "$PROBE" begin "$SERVE" --producer-id "$PR" --epoch "$ER")" || fail "3: ret begin failed"
expect_ok "3: ret begin" "$BR"
TR="$(json_str "$BR" txn_id)"
expect_ok "3: ret add" "$(python3 "$PROBE" add "$SERVE" --txn-id "$TR" --producer-id "$PR" --epoch "$ER" --part ret:0)"
PR0="$(python3 "$PROBE" produce "$SERVE" --topic ret --partition 0 --values a1,a2 --producer-id "$PR" --epoch "$ER" --sequence 0 --txn-id "$TR")" ||
  fail "3: ret txn data failed"
expect_ok "3: ret txn data" "$PR0"
# The maintenance pass runs on the housekeeping cadence; wait for the floor to
# be lowered to LSO (bounded), then prove the open txn still holds visibility.
wait_log "$WORK/serve-ret.log" "lowered to LSO 1" 80 ||
  { tail -30 "$WORK/serve-ret.log" >&2; fail "3: retention did not lower its floor to the open transaction's LSO"; }
LSR="$(python3 "$PROBE" logstate "$SERVE" --topic ret --partition 0)" || fail "3: ret logstate failed"
expect_ok "3: ret logstate" "$LSR"
[ "$(json_num "$LSR" lso)" = "1" ] && [ "$(json_len "$LSR" open)" = "1" ] ||
  fail "3: retention changed the open transaction state: $LSR"
# Retention dropped the segment below the lowered floor (the non-transactional
# prefix), so starting below the retained first offset is a structured refusal.
RCR0="$(fetch_rc "$SERVE" --topic ret --partition 0 --from 0 --max 100)" || fail "3: ret fetch from 0 failed"
expect_err "3: read below retained prefix" "$RCR0" 4 "OffsetOutOfRange"
RCR="$(fetch_rc "$SERVE" --topic ret --partition 0 --from 1 --max 100)" || fail "3: ret fetch from LSO failed"
expect_values "3: retention kept open txn hidden" "$RCR" ""
[ "$(json_num "$RCR" scan_end)" = "1" ] || fail "3: retained open txn LSO wrong: $RCR"
OLDR="$("$EXE" consume --topic ret --partition 0 --from 1 --remote "$SERVE" 2> "$WORK/old-ret.err" | cut -f4 | paste -sd, -)"
case "$OLDR" in
  *"a1,a2"*) ;;
  *) fail "3: retention removed the open transaction's data (old read from 1: '$OLDR')" ;;
esac
stop_serve
pass "3: visibility survives restarts; committed-without-marker holds LSO; local read agrees; retention floor respects LSO"

# =========================================================================
# Leg 4: cluster + leader move (visibility rebuilt from replicated frames)
# =========================================================================
stop_serve
mkdir -p "$WORK/sc" "$WORK/spu-a" "$WORK/spu-b"
start_sc "$WORK/sc.log" 0 || fail "4: sc did not start"
start_spu spu-c3-a "$WORK/spu-a" "$WORK/spu-a.log"
start_spu spu-c3-b "$WORK/spu-b" "$WORK/spu-b.log"
wait_nodes spu-c3-a spu-c3-b || { cat "$WORK/sc.log" >&2; fail "4: spus did not register"; }
A_ADDR="$(spu_addr "$WORK/spu-a.log")"
B_ADDR="$(spu_addr "$WORK/spu-b.log")"
[ -n "$A_ADDR" ] && [ -n "$B_ADDR" ] || fail "4: could not parse spu addresses"
for t in rct state-src state-dst; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 2 --remote "$SC" > "$WORK/create-$t.out" 2>&1 ||
    { cat "$WORK/create-$t.out" >&2; fail "4: topic create $t failed"; }
done
L="$(wait_leader_p rct 0)" || { cat "$WORK/sc.log" >&2; fail "4: rct has no leader"; }
SRC_L="$(wait_leader_p state-src 0)" || fail "4: state-src has no leader"
DST_L="$(wait_leader_p state-dst 0)" || fail "4: state-dst has no leader"
SC_HELLO="$(python3 "$PROBE" hello "$SC")" || fail "4: sc hello failed"
expect_ok "4: sc hello" "$SC_HELLO"
[ $(( $(json_num "$SC_HELLO" caps) & 4 )) -eq 4 ] || fail "4: sc did not advertise read_committed: $SC_HELLO"
NODE_HELLO="$(python3 "$PROBE" hello "$L")" || fail "4: node hello failed"
expect_ok "4: node hello" "$NODE_HELLO"
[ $(( $(json_num "$NODE_HELLO" caps) & 4 )) -eq 4 ] || fail "4: node did not advertise read_committed: $NODE_HELLO"
INIT4="$(python3 "$PROBE1" init "$SC")" || fail "4: sc init failed"
expect_ok "4: sc init" "$INIT4"
P4="$(json_num "$INIT4" producer_id)"
E4="$(json_num "$INIT4" producer_epoch)"

N40="$(python3 "$PROBE1" produce "$L" --topic rct --partition 0 --values n0)" || fail "4: cluster n0 failed"
expect_ok "4: cluster n0" "$N40"
B41="$(python3 "$PROBE" begin "$SC" --producer-id "$P4" --epoch "$E4")" || fail "4: sc begin failed"
expect_ok "4: sc begin" "$B41"
T41="$(json_str "$B41" txn_id)"
expect_ok "4: sc add" "$(python3 "$PROBE" add "$SC" --txn-id "$T41" --producer-id "$P4" --epoch "$E4" --part rct:0)"
P410="$(python3 "$PROBE" produce "$L" --topic rct --partition 0 --values a1,a2 --producer-id "$P4" --epoch "$E4" --sequence 0 --txn-id "$T41")" ||
  fail "4: cluster txn data failed"
expect_ok "4: cluster txn data" "$P410"
[ "$(json_num "$P410" base)" = "1" ] || fail "4: cluster txn data base wrong: $P410"
RC4A="$(fetch_rc "$L" --topic rct --partition 0 --from 0 --max 100)" || fail "4: cluster read_committed failed"
expect_values "4: cluster open txn hidden" "$RC4A" "n0"
[ "$(json_num "$RC4A" scan_end)" = "1" ] || fail "4: cluster scan_end wrong: $RC4A"
[ "$(consume_vals rct 0 "$L" "$WORK/old-rct.txt")" = "n0,a1,a2" ] ||
  fail "4: cluster old read changed"
C41="$(python3 "$PROBE" commit "$SC" --txn-id "$T41" --producer-id "$P4" --epoch "$E4")" || fail "4: sc commit failed"
expect_ok "4: sc commit" "$C41"
M410="$(python3 "$PROBE" marker "$L" --topic rct --partition 0 --txn-id "$T41" --kind commit)" || fail "4: cluster marker failed"
expect_ok "4: cluster marker" "$M410"
[ "$(json_num "$M410" offset)" = "3" ] || fail "4: cluster marker offset wrong: $M410"
# Identify the follower and wait until the replicated log itself yields the
# committed view there (marker replicated, not just data offsets).
FOLLOWER="$B_ADDR"
[ "$L" = "$B_ADDR" ] && FOLLOWER="$A_ADDR"
ORIGINAL="$L"
FVIEW="$(wait_visible "$FOLLOWER" rct 0 "n0,a1,a2")" || { cat "$WORK/sc.log" >&2; fail "4: follower never showed committed view: $FVIEW"; }
"$EXE" cluster move-leader --topic rct --partition 0 --to "$FOLLOWER" --wait --remote "$SC" > "$WORK/move1.out" 2>&1 ||
  { cat "$WORK/move1.out" >&2; fail "4: move-leader failed"; }
L2="$(wait_leader_p rct 0)" || fail "4: rct has no leader after move"
[ "$L2" = "$FOLLOWER" ] || fail "4: leader did not move to $FOLLOWER (got $L2)"
RC4B="$(fetch_rc "$L2" --topic rct --partition 0 --from 0 --max 100)" || fail "4: new-leader read_committed failed"
expect_values "4: committed view rebuilt on new leader" "$RC4B" "n0,a1,a2"
[ "$(json_num "$RC4B" scan_end)" = "3" ] || fail "4: new-leader scan_end wrong: $RC4B"

# Open transaction on the new leader; move back while it is still open.
B42="$(python3 "$PROBE" begin "$SC" --producer-id "$P4" --epoch "$E4")" || fail "4: begin B failed"
expect_ok "4: begin B" "$B42"
T42="$(json_str "$B42" txn_id)"
expect_ok "4: add B" "$(python3 "$PROBE" add "$SC" --txn-id "$T42" --producer-id "$P4" --epoch "$E4" --part rct:0)"
P420="$(python3 "$PROBE" produce "$L2" --topic rct --partition 0 --values b1 --producer-id "$P4" --epoch "$E4" --sequence 2 --txn-id "$T42")" ||
  fail "4: txn B data on new leader failed"
expect_ok "4: txn B data" "$P420"
[ "$(json_num "$P420" base)" = "3" ] || fail "4: txn B data base wrong: $P420"
RC4C="$(fetch_rc "$L2" --topic rct --partition 0 --from 0 --max 100)" || fail "4: fetch open B on new leader failed"
expect_values "4: open B hidden on new leader" "$RC4C" "n0,a1,a2"
[ "$(json_num "$RC4C" scan_end)" = "3" ] || fail "4: open B scan_end wrong on new leader: $RC4C"
[ "$(consume_vals rct 0 "$L2" "$WORK/old-rct2.txt")" = "n0,a1,a2,b1" ] ||
  fail "4: old read on new leader lost open B data"
# Wait until b1 is replicated to the original node before moving leadership
# back, so the moved leader must rebuild LSO = 3 from its own log frames.
[ "$(wait_offsets "$L2" rct 0 '4 4')" = "4 4" ] || fail "4: b1 was not replicated before moving back"
"$EXE" cluster move-leader --topic rct --partition 0 --to "$ORIGINAL" --wait --remote "$SC" > "$WORK/move2.out" 2>&1 ||
  { cat "$WORK/move2.out" >&2; fail "4: move-leader back failed"; }
L3="$(wait_leader_p rct 0)" || fail "4: rct has no leader after moving back"
[ "$L3" = "$ORIGINAL" ] || fail "4: leader did not move back to $ORIGINAL (got $L3)"
RC4D="$(fetch_rc "$L3" --topic rct --partition 0 --from 0 --max 100)" || fail "4: moved-back leader read_committed failed"
expect_values "4: open B still hidden on moved-back leader" "$RC4D" "n0,a1,a2"
[ "$(json_num "$RC4D" scan_end)" = "3" ] || fail "4: moved-back scan_end wrong: $RC4D"
[ "$(consume_vals rct 0 "$L3" "$WORK/old-rct3.txt")" = "n0,a1,a2,b1" ] ||
  fail "4: old read after moving back lost b1"
A42="$(python3 "$PROBE" abort "$SC" --txn-id "$T42" --producer-id "$P4" --epoch "$E4")" || fail "4: abort B failed"
expect_ok "4: abort B" "$A42"
M42="$(python3 "$PROBE" marker "$L3" --topic rct --partition 0 --txn-id "$T42" --kind abort)" || fail "4: marker B failed"
expect_ok "4: marker B" "$M42"
[ "$(json_num "$M42" offset)" = "4" ] || fail "4: marker B offset wrong: $M42"
RC4E="$(fetch_rc "$L3" --topic rct --partition 0 --from 0 --max 100)" || fail "4: final cluster fetch failed"
expect_values "4: aborted B skipped after moves" "$RC4E" "n0,a1,a2"
[ "$(json_num "$RC4E" scan_end)" = "4" ] || fail "4: final cluster scan_end wrong: $RC4E"
RC4F="$(fetch_rc "$L3" --topic rct --partition 0 --from 2 --max 100)" || fail "4: mid-log cluster fetch failed"
expect_values "4: mid-log read_committed" "$RC4F" "a2"
[ "$(json_offsets "$RC4F")" = "2" ] || fail "4: mid-log offsets wrong: $RC4F"

# A committed decision whose marker was never written before a leader move:
# the new leader still holds LSO at the open transaction's first offset; after
# leadership moves, the client completes it with CMD_TXN_MARKER on the new
# leader (C2 markers are client-driven; promotion does not handshake marker
# catch-up).
B43="$(python3 "$PROBE" begin "$SC" --producer-id "$P4" --epoch "$E4")" || fail "4: begin C failed"
expect_ok "4: begin C" "$B43"
T43="$(json_str "$B43" txn_id)"
expect_ok "4: add C" "$(python3 "$PROBE" add "$SC" --txn-id "$T43" --producer-id "$P4" --epoch "$E4" --part rct:0)"
P430="$(python3 "$PROBE" produce "$L3" --topic rct --partition 0 --values f1 --producer-id "$P4" --epoch "$E4" --sequence 3 --txn-id "$T43")" ||
  fail "4: txn C data failed"
expect_ok "4: txn C data" "$P430"
[ "$(json_num "$P430" base)" = "4" ] || fail "4: txn C data base wrong: $P430"
C43="$(python3 "$PROBE" commit "$SC" --txn-id "$T43" --producer-id "$P4" --epoch "$E4")" || fail "4: commit C failed"
expect_ok "4: commit C" "$C43"
[ "$(json_str "$C43" state)" = "committed" ] || fail "4: commit C state wrong: $C43"
[ "$(wait_offsets "$L3" rct 0 '5 5')" = "5 5" ] || fail "4: txn C data was not replicated before moving"
"$EXE" cluster move-leader --topic rct --partition 0 --to "$FOLLOWER" --wait --remote "$SC" > "$WORK/move3.out" 2>&1 ||
  { cat "$WORK/move3.out" >&2; fail "4: move-leader (missing marker) failed"; }
L4="$(wait_leader_p rct 0)" || fail "4: rct has no leader after move 3"
[ "$L4" = "$FOLLOWER" ] || fail "4: leader move 3 did not reach $FOLLOWER (got $L4)"
RC4G="$(fetch_rc "$L4" --topic rct --partition 0 --from 0 --max 100)" || fail "4: new-leader fetch (missing marker) failed"
expect_values "4: committed decision without marker hidden on new leader" "$RC4G" "n0,a1,a2"
[ "$(json_num "$RC4G" scan_end)" = "4" ] || fail "4: missing-marker scan_end wrong on new leader: $RC4G"
LS4C="$(python3 "$PROBE" logstate "$L4" --topic rct --partition 0)" || fail "4: logstate (missing marker) failed"
expect_ok "4: logstate (missing marker)" "$LS4C"
[ "$(json_num "$LS4C" lso)" = "4" ] && [ "$(json_len "$LS4C" open)" = "1" ] &&
  [ "$(json_at "$LS4C" open.0.txn_id)" = "$T43" ] ||
  fail "4: new leader did not rebuild the open transaction at LSO 4: $LS4C"
M43="$(python3 "$PROBE" marker "$L4" --topic rct --partition 0 --txn-id "$T43" --kind commit)" || fail "4: marker C on new leader failed"
expect_ok "4: marker C on new leader" "$M43"
[ "$(json_num "$M43" offset)" = "5" ] || fail "4: marker C offset wrong: $M43"
RC4H="$(fetch_rc "$L4" --topic rct --partition 0 --from 0 --max 100)" || fail "4: final new-leader fetch failed"
expect_values "4: marker written on new leader exposes committed txn" "$RC4H" "n0,a1,a2,f1"
[ "$(json_num "$RC4H" scan_end)" = "5" ] || fail "4: final new-leader scan_end wrong: $RC4H"
[ "$(consume_vals rct 0 "$L4" "$WORK/old-rct4.txt")" = "n0,a1,a2,b1,f1" ] ||
  fail "4: old read path on new leader changed"
pass "4: read_committed survives leader moves; open/aborted data hidden and old read unchanged; missing marker completed on the new leader"

# =========================================================================
# Leg 5: state replay uses the committed view
# =========================================================================
printf 'v1\n' > "$WORK/state-v1.txt"
"$EXE" produce --topic state-src --partition 0 --file "$WORK/state-v1.txt" --key k1 --remote "$SRC_L" > "$WORK/state-k1.out" 2>&1 ||
  { cat "$WORK/state-k1.out" >&2; fail "5: state k1 produce failed"; }
BS1="$(python3 "$PROBE" begin "$SC" --producer-id "$P4" --epoch "$E4")" || fail "5: begin S1 failed"
expect_ok "5: begin S1" "$BS1"
TS1="$(json_str "$BS1" txn_id)"
expect_ok "5: add S1" "$(python3 "$PROBE" add "$SC" --txn-id "$TS1" --producer-id "$P4" --epoch "$E4" --part state-src:0)"
PS1="$(python3 "$PROBE" produce "$SRC_L" --topic state-src --partition 0 --key k2 --values bad-open --producer-id "$P4" --epoch "$E4" --sequence 0 --txn-id "$TS1")" ||
  fail "5: transactional state record failed"
expect_ok "5: transactional state record" "$PS1"
[ "$(json_num "$PS1" base)" = "1" ] || fail "5: state transactional record base wrong: $PS1"
LS_SRC="$(python3 "$PROBE" logstate "$SRC_L" --topic state-src --partition 0)" || fail "5: state logstate failed"
expect_ok "5: state logstate" "$LS_SRC"
[ "$(json_num "$LS_SRC" lso)" = "1" ] && [ "$(json_len "$LS_SRC" open)" = "1" ] ||
  fail "5: state topic open txn did not hold LSO at 1: $LS_SRC"
DRY_OPEN="$("$EXE" state migrate --from-topic state-src --to-topic state-dst --remote "$SC" --dry-run 2>&1)" ||
  fail "5: state migrate dry-run (open) failed: $DRY_OPEN"
case "$DRY_OPEN" in
  *"1 operator key(s)"*) ;;
  *) fail "5: state replay loaded an open transactional record: $DRY_OPEN" ;;
esac
CS1="$(python3 "$PROBE" commit "$SC" --txn-id "$TS1" --producer-id "$P4" --epoch "$E4")" || fail "5: commit S1 failed"
expect_ok "5: commit S1" "$CS1"
MS1="$(python3 "$PROBE" marker "$SRC_L" --topic state-src --partition 0 --txn-id "$TS1" --kind commit)" || fail "5: marker S1 failed"
expect_ok "5: marker S1" "$MS1"
[ "$(json_num "$MS1" offset)" = "2" ] || fail "5: marker S1 offset wrong: $MS1"
DRY_COMMIT="$("$EXE" state migrate --from-topic state-src --to-topic state-dst --remote "$SC" --dry-run 2>&1)" ||
  fail "5: state migrate dry-run (commit) failed: $DRY_COMMIT"
case "$DRY_COMMIT" in
  *"2 operator key(s)"*) ;;
  *) fail "5: state replay did not load the committed transactional record: $DRY_COMMIT" ;;
esac
BS2="$(python3 "$PROBE" begin "$SC" --producer-id "$P4" --epoch "$E4")" || fail "5: begin S2 failed"
expect_ok "5: begin S2" "$BS2"
TS2="$(json_str "$BS2" txn_id)"
expect_ok "5: add S2" "$(python3 "$PROBE" add "$SC" --txn-id "$TS2" --producer-id "$P4" --epoch "$E4" --part state-src:0)"
PS2="$(python3 "$PROBE" produce "$SRC_L" --topic state-src --partition 0 --key k3 --values bad-abort --producer-id "$P4" --epoch "$E4" --sequence 1 --txn-id "$TS2")" ||
  fail "5: aborted state record failed"
expect_ok "5: aborted state record" "$PS2"
[ "$(json_num "$PS2" base)" = "2" ] || fail "5: aborted state record base wrong: $PS2"
AS2="$(python3 "$PROBE" abort "$SC" --txn-id "$TS2" --producer-id "$P4" --epoch "$E4")" || fail "5: abort S2 failed"
expect_ok "5: abort S2" "$AS2"
MS2="$(python3 "$PROBE" marker "$SRC_L" --topic state-src --partition 0 --txn-id "$TS2" --kind abort)" || fail "5: marker S2 failed"
expect_ok "5: marker S2" "$MS2"
[ "$(json_num "$MS2" offset)" = "3" ] || fail "5: marker S2 offset wrong: $MS2"
DRY_ABORT="$("$EXE" state migrate --from-topic state-src --to-topic state-dst --remote "$SC" --dry-run 2>&1)" ||
  fail "5: state migrate dry-run (abort) failed: $DRY_ABORT"
case "$DRY_ABORT" in
  *"2 operator key(s)"*) ;;
  *) fail "5: state replay loaded an aborted transactional record: $DRY_ABORT" ;;
esac
pass "5: state replay loads non-transactional and committed state, never open/aborted transactional state"

# =========================================================================
# Leg 6: contract guard — C3 is not EOS and pipeline opt-in does not exist
# =========================================================================
python3 - "$WORK" <<'PY'
import json
import sys

work = sys.argv[1]
single = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "rc-sem"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "rc-sem-events"},
        "sink": {"type": "stdout"},
    },
}
json.dump(single, open(work + "/single.json", "w"))
refuse = json.loads(json.dumps(single))
refuse["metadata"]["name"] = "rc-sem-refuse"
refuse["spec"]["topic"]["name"] = "rc-sem-refuse-events"
refuse["spec"]["state"] = {"topic": "rc-sem-refuse-state"}
refuse["spec"]["delivery"] = {"transactional": True}
json.dump(refuse, open(work + "/refuse.json", "w"))
PY
printf '{"v":1}\n' > "$WORK/in.txt"
"$EXE" pipeline plan -f "$WORK/single.json" --data-dir "$WORK/plan-data" > "$WORK/single.plan" 2>&1 ||
  { cat "$WORK/single.plan" >&2; fail "6: pipeline plan failed"; }
grep -qxF "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off" "$WORK/single.plan" ||
  fail "6: pipeline plan no longer declares at-least-once / unsupported EOS+transactions: $(grep '^semantics:' "$WORK/single.plan" || true)"
if "$EXE" pipeline apply -f "$WORK/refuse.json" --data-dir "$WORK/refuse-data" > "$WORK/refuse.out" 2>&1; then
  fail "6: delivery.transactional was accepted"
fi
grep -qF '$.spec.delivery.transactional: [unsupported-transactional]' "$WORK/refuse.out" ||
  fail "6: delivery.transactional refusal did not name the unsupported shape: $(cat "$WORK/refuse.out")"
grep -qF 'transactional mode supports only a topic or group source' "$WORK/refuse.out" ||
  fail "6: delivery.transactional refusal did not name the source/sink boundary: $(cat "$WORK/refuse.out")"
pass "6: contract guard — default EOS/transactions still unsupported; delivery.transactional opt-in refuses unsupported shapes"

echo "E2E-P230-EOS-READ-COMMITTED: $PASS passed"
