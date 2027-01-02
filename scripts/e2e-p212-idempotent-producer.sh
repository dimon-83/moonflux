#!/bin/bash
# E2E-P212-IDEMPOTENT-PRODUCER: C1's first slice — MFB v2 idempotent
# production on standalone `serve`.
#
#   1. a retry of the same (producer_id, epoch, base_sequence) returns the
#      original base offset and appends nothing; a gap is refused by name;
#      a re-initialized epoch fences the old epoch immediately; v1 produce
#      is unchanged.
#   2. a serve restart rebuilds the dedup window from the v2 frames in the
#      partition log; a retry after restart is still a duplicate, and the
#      coordinator still fences the old epoch.
#   3. unknown producer ids and a corrupt producers.json are refused by
#      name instead of silently resetting identities.
#
# C1 is a primitive, not EOS: no transaction, read_committed, or
# `pipeline plan` capability is declared here.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/idempotent_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p212.XXXXXX)"
PASS=0
PIDS=""
SERVE_PID=""
SERVE=""

fail() { echo "E2E-P212-IDEMPOTENT-PRODUCER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P212-IDEMPOTENT-PRODUCER PASS: $*"; PASS=$((PASS + 1)); }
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

start_serve() {
  "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/data" > "$WORK/serve.log" 2>&1 &
  SERVE_PID=$!
  PIDS="$PIDS $SERVE_PID"
  wait_log "$WORK/serve.log" "moonflux serve listening" 150 ||
    { cat "$WORK/serve.log" >&2; fail "serve did not start"; }
  SERVE="127.0.0.1:$(parse_port "$WORK/serve.log" 'moonflux serve listening')"
}
stop_serve() {
  if [ -n "$SERVE_PID" ]; then
    kill -9 "$SERVE_PID" 2>/dev/null || true
    wait "$SERVE_PID" 2>/dev/null || true
    SERVE_PID=""
  fi
}

json_bool() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print("true" if d.get(sys.argv[2]) is True else "false")' "$1" "$2"; }
json_num() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
json_str() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }

expect_ok() { # label json
  [ "$(json_bool "$2" ok)" = "true" ] || fail "$1: expected ok, got $2"
}
expect_err() { # label json code text
  [ "$(json_bool "$2" ok)" = "false" ] || fail "$1: expected refusal, got $2"
  [ "$(json_num "$2" error_code)" = "$3" ] || fail "$1: expected error_code $3, got $2"
  case "$(json_str "$2" error)" in
    *"$4"*) ;;
    *) fail "$1: refusal did not mention '$4': $2" ;;
  esac
}
consume_count() { # topic file
  "$EXE" consume --topic "$1" --remote "$SERVE" > "$2" 2> "$2.err" ||
    { cat "$2.err" >&2; fail "consume $1 failed"; }
  wc -l < "$2" | tr -d ' '
}

start_serve

# ---- 1. dedup, ordering, epoch fence, v1 regression ----------------------
HELLO="$(python3 "$PROBE" hello "$SERVE")" || fail "hello probe failed"
[ $(( $(json_num "$HELLO" caps) & 1 )) -eq 1 ] ||
  fail "serve did not advertise the idempotent-producer capability (bit 0): $HELLO"
INIT="$(python3 "$PROBE" init "$SERVE")" || fail "init probe failed"
expect_ok "init" "$INIT"
[ "$(json_num "$INIT" producer_id)" = "1" ] || fail "first producer id was not 1: $INIT"
[ "$(json_num "$INIT" producer_epoch)" = "0" ] || fail "first epoch was not 0: $INIT"

R1="$(python3 "$PROBE" produce "$SERVE" --topic t --values a,b --producer-id 1 --epoch 0 --sequence 0)" ||
  fail "first produce failed"
expect_ok "first produce" "$R1"
[ "$(json_num "$R1" base)" = "0" ] && [ "$(json_num "$R1" count)" = "2" ] ||
  fail "first produce offsets wrong: $R1"

RETRY="$(python3 "$PROBE" produce "$SERVE" --topic t --values a,b --producer-id 1 --epoch 0 --sequence 0)" ||
  fail "retry produce failed"
expect_ok "retry" "$RETRY"
[ "$(json_num "$RETRY" base)" = "0" ] && [ "$(json_num "$RETRY" count)" = "2" ] ||
  fail "retry did not return the original range: $RETRY"
[ "$(consume_count t "$WORK/l1.txt")" = "2" ] ||
  fail "retry appended a duplicate (log has $(consume_count t "$WORK/l1.txt") records, want 2)"

R2="$(python3 "$PROBE" produce "$SERVE" --topic t --values c --producer-id 1 --epoch 0 --sequence 2)" ||
  fail "second produce failed"
expect_ok "second produce" "$R2"
[ "$(json_num "$R2" base)" = "2" ] || fail "second batch did not start at 2: $R2"

DUP0="$(python3 "$PROBE" produce "$SERVE" --topic t --values a,b --producer-id 1 --epoch 0 --sequence 0)" ||
  fail "window duplicate probe failed"
expect_ok "window duplicate" "$DUP0"
[ "$(json_num "$DUP0" base)" = "0" ] || fail "window duplicate lost its base: $DUP0"
[ "$(consume_count t "$WORK/l1.txt")" = "3" ] ||
  fail "window duplicate was appended (log has $(consume_count t "$WORK/l1.txt") records, want 3)"

GAP="$(python3 "$PROBE" produce "$SERVE" --topic t --values d --producer-id 1 --epoch 0 --sequence 9)" ||
  fail "gap probe failed"
expect_err "gap" "$GAP" 6 "skips ahead"
[ "$(consume_count t "$WORK/l1.txt")" = "3" ] || fail "gap was appended"

REINIT="$(python3 "$PROBE" init "$SERVE" --producer-id 1)" || fail "re-init probe failed"
expect_ok "re-init" "$REINIT"
[ "$(json_num "$REINIT" producer_epoch)" = "1" ] || fail "re-init did not bump to epoch 1: $REINIT"

OLD="$(python3 "$PROBE" produce "$SERVE" --topic t --values e --producer-id 1 --epoch 0 --sequence 3)" ||
  fail "old-epoch probe failed"
expect_err "old epoch" "$OLD" 6 "fenced"
[ "$(consume_count t "$WORK/l1.txt")" = "3" ] || fail "old epoch was appended"

NEW="$(python3 "$PROBE" produce "$SERVE" --topic t --values d --producer-id 1 --epoch 1 --sequence 0)" ||
  fail "new-epoch probe failed"
expect_ok "new epoch" "$NEW"
[ "$(json_num "$NEW" base)" = "3" ] || fail "new epoch did not start at 3: $NEW"

V1="$(python3 "$PROBE" produce "$SERVE" --topic t --values old)" || fail "v1 produce failed"
expect_ok "v1 produce" "$V1"
[ "$(json_num "$V1" base)" = "4" ] || fail "v1 produce did not start at 4: $V1"
[ "$(consume_count t "$WORK/l1.txt")" = "5" ] ||
  fail "leg1 log count is $(consume_count t "$WORK/l1.txt"), want 5"
pass "1: retry dedup, window, gap/epoch refusal, and v1 regression"

# ---- 2. restart: window recovered from v2 frames, registry persists -----
stop_serve
start_serve
RETRY_AFTER="$(python3 "$PROBE" produce "$SERVE" --topic t --values d --producer-id 1 --epoch 1 --sequence 0)" ||
  fail "post-restart retry probe failed"
expect_ok "post-restart retry" "$RETRY_AFTER"
[ "$(json_num "$RETRY_AFTER" base)" = "3" ] || fail "post-restart retry lost its base: $RETRY_AFTER"
[ "$(consume_count t "$WORK/l2.txt")" = "5" ] ||
  fail "post-restart retry appended a duplicate (log has $(consume_count t "$WORK/l2.txt") records, want 5)"

NEXT="$(python3 "$PROBE" produce "$SERVE" --topic t --values f --producer-id 1 --epoch 1 --sequence 1)" ||
  fail "post-restart new sequence probe failed"
expect_ok "post-restart new sequence" "$NEXT"
[ "$(json_num "$NEXT" base)" = "5" ] || fail "post-restart next sequence did not start at 5: $NEXT"
[ "$(consume_count t "$WORK/l2.txt")" = "6" ] ||
  fail "post-restart log count is $(consume_count t "$WORK/l2.txt"), want 6"

OLD_AFTER="$(python3 "$PROBE" produce "$SERVE" --topic t --values g --producer-id 1 --epoch 0 --sequence 2)" ||
  fail "post-restart old-epoch probe failed"
expect_err "post-restart old epoch" "$OLD_AFTER" 6 "fenced"
grep -q '"epoch": 1' "$WORK/data/producers.json" ||
  fail "producers.json did not retain producer 1 epoch 1"
pass "2: restart rebuilds the window from v2 frames and keeps the epoch fence"

# ---- 3. unknown identity and corrupt registry fail closed ----------------
UNKNOWN="$(python3 "$PROBE" produce "$SERVE" --topic t --values h --producer-id 99 --epoch 0 --sequence 0)" ||
  fail "unknown-producer probe failed"
expect_err "unknown producer" "$UNKNOWN" 3 "unknown producer_id"
printf 'not-json\n' > "$WORK/data/producers.json"
CORRUPT="$(python3 "$PROBE" init "$SERVE")" || fail "corrupt-registry probe failed"
[ "$(json_bool "$CORRUPT" ok)" = "false" ] || fail "corrupt registry was not refused: $CORRUPT"
case "$(json_str "$CORRUPT" error)" in
  *corrupt*) ;;
  *) fail "corrupt registry refusal did not name the file: $CORRUPT" ;;
esac
V1_AFTER="$(python3 "$PROBE" produce "$SERVE" --topic t --values still-old)" ||
  fail "v1 produce after registry corruption failed"
expect_ok "v1 after corruption" "$V1_AFTER"
pass "3: unknown producer ids and a corrupt registry fail closed while v1 stays available"

echo "E2E-P212-IDEMPOTENT-PRODUCER: $PASS/3 passed"
