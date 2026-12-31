#!/bin/bash
# E2E-P173-WS-PUSH: WebSocket server-push subscription role (README 261).
# External authenticated subscribers connect to ws-push; the server reads one
# Moonflux topic and sends each record value as one WS message.
#
#   1. local backlog: --from beginning sends the existing records in order.
#   2. live fanout: default --from end does not replay old records; two
#      subscribers connected before the write both receive the new records.
#   3. wrong secret -> 401, inbound data frame -> 1008 close, and malformed
#      --frame/--from/missing-secret invocations are refused.
#   4. --frame text sends opcode 1 messages.
#   5. cluster mode reads a declared topic through --control and pushes it.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p173.XXXXXX)"
PUSH_BACKLOG="${MOONFLUX_P173_PUSH_BACKLOG_PORT:-20070}"
PUSH_LIVE="${MOONFLUX_P173_PUSH_LIVE_PORT:-20071}"
PUSH_TEXT="${MOONFLUX_P173_PUSH_TEXT_PORT:-20072}"
SC_PORT="${MOONFLUX_P173_SC_PORT:-20073}"
SPU_PORT="${MOONFLUX_P173_SPU_PORT:-20074}"
PUSH_CLUSTER="${MOONFLUX_P173_PUSH_CLUSTER_PORT:-20075}"
PUSH_OFFSET="${MOONFLUX_P173_PUSH_OFFSET_PORT:-20076}"
SECRET="ws-push-secret"
PASS=0
PIDS=""
STARTED_PID=""

fail() { echo "E2E-P173-WS-PUSH FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P173-WS-PUSH PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in $PIDS; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the subscriber"
for port in "$PUSH_BACKLOG" "$PUSH_LIVE" "$PUSH_TEXT" "$SC_PORT" "$SPU_PORT" "$PUSH_CLUSTER" "$PUSH_OFFSET"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use"
  fi
done

wait_for() { # file regex [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qE "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_log() { # file fixed-text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
start_push() { # port name args...
  local port="$1" name="$2"
  shift 2
  "$EXE" ws-push --listen "127.0.0.1:$port" --secret "$SECRET" "$@" \
    > "$WORK/$name.out" 2> "$WORK/$name.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  wait_log "$WORK/$name.out" "ws-push listening" ||
    { cat "$WORK/$name.out" >&2; cat "$WORK/$name.err" >&2; fail "$name never listened"; }
  STARTED_PID="$pid"
}
start_client() { # port name count -> pid
  local port="$1" name="$2" count="$3"
  python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$port" --path /ws \
    --token "$SECRET" --count "$count" --timeout 10 \
    > "$WORK/$name.client" 2> "$WORK/$name.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  wait_log "$WORK/$name.client" "handshake_ok" ||
    { cat "$WORK/$name.client" >&2; cat "$WORK/$name.err" >&2; fail "$name did not handshake"; }
  STARTED_PID="$pid"
}
produce_local() { # topic file data-dir
  "$EXE" produce --topic "$1" --file "$2" --data-dir "$3" \
    > "$WORK/produce-$1.out" 2>&1 ||
    { cat "$WORK/produce-$1.out" >&2; fail "local produce to $1 failed"; }
}
message_texts() { # client-log out-file
  grep '^message ' "$1" | sed 's/.*text=//' > "$2" || true
}

# ---- 1. local backlog from beginning -----------------------------------
printf 'alpha\nbeta\ngamma\n' > "$WORK/backlog.in"
produce_local ws-backlog "$WORK/backlog.in" "$WORK/data-backlog"
start_push "$PUSH_BACKLOG" push-backlog \
  --topic ws-backlog --data-dir "$WORK/data-backlog" --from beginning
PUSH_BACKLOG_PID="$STARTED_PID"
python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$PUSH_BACKLOG" --token "$SECRET" \
  --count 3 --timeout 10 > "$WORK/backlog.client" 2> "$WORK/backlog.err" ||
  { cat "$WORK/backlog.client" >&2; cat "$WORK/backlog.err" >&2; fail "backlog subscriber failed"; }
[ "$(grep -c '^message 2 ' "$WORK/backlog.client")" -eq 3 ] ||
  fail "backlog did not arrive as three binary frames: $(cat "$WORK/backlog.client")"
message_texts "$WORK/backlog.client" "$WORK/backlog.got"
printf 'alpha\nbeta\ngamma\n' > "$WORK/backlog.want"
diff -u "$WORK/backlog.want" "$WORK/backlog.got" ||
  fail "backlog order/content wrong: $(cat "$WORK/backlog.got")"
pass "1. ws-push with --from beginning sent the three existing records in order as binary frames"

# ---- 2. live fanout at the current end ---------------------------------
printf 'old-one\nold-two\n' > "$WORK/old.in"
produce_local ws-live "$WORK/old.in" "$WORK/data-live"
start_push "$PUSH_LIVE" push-live \
  --topic ws-live --data-dir "$WORK/data-live"
PUSH_LIVE_PID="$STARTED_PID"
start_client "$PUSH_LIVE" live-a 2
CLIENT_A="$STARTED_PID"
start_client "$PUSH_LIVE" live-b 2
CLIENT_B="$STARTED_PID"
printf 'fresh-one\nfresh-two\n' > "$WORK/fresh.in"
produce_local ws-live "$WORK/fresh.in" "$WORK/data-live"
wait "$CLIENT_A" || { cat "$WORK/live-a.client" >&2; cat "$WORK/live-a.err" >&2; fail "subscriber A failed"; }
wait "$CLIENT_B" || { cat "$WORK/live-b.client" >&2; cat "$WORK/live-b.err" >&2; fail "subscriber B failed"; }
for name in live-a live-b; do
  message_texts "$WORK/$name.client" "$WORK/$name.got"
  printf 'fresh-one\nfresh-two\n' > "$WORK/$name.want"
  diff -u "$WORK/$name.want" "$WORK/$name.got" ||
    fail "$name saw the wrong stream (old records replayed or fanout missed): $(cat "$WORK/$name.client")"
done
pass "2. default --from end did not replay old records and both live subscribers received the two new records"

# ---- 3. auth, inbound-data refusal, and flag validation ----------------
python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$PUSH_LIVE" --token "wrong-secret" \
  --count 1 --expect-reject > "$WORK/wrong.out" 2>&1 ||
  fail "wrong secret did not observe a rejection: $(cat "$WORK/wrong.out")"
grep -q '^rejected 401$' "$WORK/wrong.out" ||
  fail "wrong secret did not get 401: $(cat "$WORK/wrong.out")"
python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$PUSH_LIVE" --token "$SECRET" \
  --send-data --timeout 5 > "$WORK/misuse.out" 2>&1 ||
  fail "the inbound-data refusal leg failed: $(cat "$WORK/misuse.out")"
grep -q '^close 1008$' "$WORK/misuse.out" ||
  fail "inbound data did not close with 1008: $(cat "$WORK/misuse.out")"
kill -0 "$PUSH_LIVE_PID" 2>/dev/null || fail "ws-push died after a refused subscriber"
if env -u MOONFLUX_WS_SECRET "$EXE" ws-push --listen "127.0.0.1:$PUSH_LIVE" \
  --topic ws-live --data-dir "$WORK/data-live" --secret "$SECRET" --frame json \
  > "$WORK/bad-frame.out" 2>&1; then
  fail "an invalid --frame was accepted"
fi
grep -qF -- "--frame must be binary or text" "$WORK/bad-frame.out" ||
  fail "invalid --frame refusal is missing: $(cat "$WORK/bad-frame.out")"
if env -u MOONFLUX_WS_SECRET "$EXE" ws-push --listen "127.0.0.1:$PUSH_LIVE" \
  --topic ws-live --data-dir "$WORK/data-live" --secret "$SECRET" --from eventually \
  > "$WORK/bad-from.out" 2>&1; then
  fail "an invalid --from was accepted"
fi
grep -qF -- "--from must be end, beginning or offset:<n>" "$WORK/bad-from.out" ||
  fail "invalid --from refusal is missing: $(cat "$WORK/bad-from.out")"
if env -u MOONFLUX_WS_SECRET "$EXE" ws-push --listen "127.0.0.1:$PUSH_LIVE" \
  --topic ws-live --data-dir "$WORK/data-live" > "$WORK/no-secret.out" 2>&1; then
  fail "ws-push ran without a shared secret"
fi
grep -qF "ws-push requires a shared secret" "$WORK/no-secret.out" ||
  fail "missing-secret refusal is missing: $(cat "$WORK/no-secret.out")"
pass "3. wrong secret 401, inbound data 1008, and invalid --frame/--from/missing-secret are refused"

# ---- 4. text frames -----------------------------------------------------
printf 'text-one\ntext-two\n' > "$WORK/text.in"
produce_local ws-text "$WORK/text.in" "$WORK/data-text"
start_push "$PUSH_TEXT" push-text \
  --topic ws-text --data-dir "$WORK/data-text" --from beginning --frame text
PUSH_TEXT_PID="$STARTED_PID"
python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$PUSH_TEXT" --token "$SECRET" \
  --count 2 --timeout 10 > "$WORK/text.client" 2> "$WORK/text.err" ||
  { cat "$WORK/text.client" >&2; cat "$WORK/text.err" >&2; fail "text subscriber failed"; }
[ "$(grep -c '^message 1 ' "$WORK/text.client")" -eq 2 ] ||
  fail "text mode did not use text opcode for both messages: $(cat "$WORK/text.client")"
message_texts "$WORK/text.client" "$WORK/text.got"
printf 'text-one\ntext-two\n' > "$WORK/text.want"
diff -u "$WORK/text.want" "$WORK/text.got" ||
  fail "text fanout content wrong: $(cat "$WORK/text.got")"
pass "4. --frame text sent both record values as text frames"

# ---- 5. cluster topic through --control --------------------------------
"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc-data" \
  > "$WORK/sc.out" 2> "$WORK/sc.err" &
SC_PID=$!
PIDS="$PIDS $SC_PID"
wait_log "$WORK/sc.out" "listening" || { cat "$WORK/sc.out" >&2; cat "$WORK/sc.err" >&2; fail "SC never listened"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$SPU_PORT" \
  --data-dir "$WORK/spu-data" --sc "127.0.0.1:$SC_PORT" \
  > "$WORK/spu.out" 2> "$WORK/spu.err" &
SPU_PID=$!
PIDS="$PIDS $SPU_PID"
wait_log "$WORK/spu.out" "listening" || { cat "$WORK/spu.out" >&2; cat "$WORK/spu.err" >&2; fail "SPU never listened"; }
"$EXE" topic create --name ws-cluster --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out" >&2; fail "cluster topic create failed"; }
LEADER=""
for _ in $(seq 1 80); do
  LEADER="$("$EXE" cluster leader --topic ws-cluster --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.out" >&2; cat "$WORK/sc.err" >&2; cat "$WORK/spu.err" >&2; fail "cluster topic never got a leader"; }
printf 'cluster-one\ncluster-two\n' > "$WORK/cluster.in"
"$EXE" produce --topic ws-cluster --file "$WORK/cluster.in" --remote "$LEADER" \
  > "$WORK/cluster.produce" 2>&1 ||
  { cat "$WORK/cluster.produce" >&2; fail "cluster produce failed"; }
start_push "$PUSH_CLUSTER" push-cluster \
  --topic ws-cluster --control "127.0.0.1:$SC_PORT" --from beginning
PUSH_CLUSTER_PID="$STARTED_PID"
python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$PUSH_CLUSTER" --token "$SECRET" \
  --count 2 --timeout 10 > "$WORK/cluster.client" 2> "$WORK/cluster.err" ||
  { cat "$WORK/cluster.client" >&2; cat "$WORK/cluster.err" >&2; fail "cluster subscriber failed"; }
message_texts "$WORK/cluster.client" "$WORK/cluster.got"
printf 'cluster-one\ncluster-two\n' > "$WORK/cluster.want"
diff -u "$WORK/cluster.want" "$WORK/cluster.got" ||
  fail "cluster fanout content wrong: $(cat "$WORK/cluster.got")"
pass "5. --control read the declared cluster topic through its leader and pushed both records"

# ---- 6. explicit --from offset:N ----------------------------------------
printf 'off-zero\noff-one\noff-two\n' > "$WORK/offset.in"
produce_local ws-offset "$WORK/offset.in" "$WORK/data-offset"
start_push "$PUSH_OFFSET" push-offset \
  --topic ws-offset --data-dir "$WORK/data-offset" --from offset:1
PUSH_OFFSET_PID="$STARTED_PID"
python3 "$ROOT/scripts/ws_subscribe_client.py" --port "$PUSH_OFFSET" --token "$SECRET" \
  --count 2 --timeout 10 > "$WORK/offset.client" 2> "$WORK/offset.err" ||
  { cat "$WORK/offset.client" >&2; cat "$WORK/offset.err" >&2; fail "offset subscriber failed"; }
message_texts "$WORK/offset.client" "$WORK/offset.got"
printf 'off-one\noff-two\n' > "$WORK/offset.want"
diff -u "$WORK/offset.want" "$WORK/offset.got" ||
  fail "offset:1 did not start at the second record: $(cat "$WORK/offset.got")"
pass "6. --from offset:1 skipped the first record and pushed the remaining two"

echo "E2E-P173-WS-PUSH: $PASS passed"
