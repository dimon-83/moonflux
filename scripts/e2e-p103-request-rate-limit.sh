#!/bin/bash
# E2E-P103-REQUEST-RATE-LIMIT: hub-level application-frame load shedding.
#
#   1. `serve --max-rps 2`: the first two commands pass, a burst of further
#      commands gets a structured ERR_OVERLOADED (code 11) reply, and the
#      server logs "request refused at rate limit (2/s".
#   2. after a refill pause a later command succeeds (the connection/hub is
#      not wedged).
#   3. without --max-rps the limiter is off: the same burst is not shed.
#   4. an invalid --max-rps value is refused by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p103.XXXXXX)"
PASS=0
PIDS=""
fail() { echo "E2E-P103-REQUEST-RATE-LIMIT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P103-REQUEST-RATE-LIMIT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  # start_serve runs inside a command substitution, so its `PIDS="$PIDS $!"`
  # updates a subshell copy and never reaches this shell. Reap by the gate's
  # own work path as well: that catches the servers the pid list misses.
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh"
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

start_serve() { # logfile, data-dir, extra args...
  local log="$1" dir="$2"; shift 2
  "$EXE" serve --listen 127.0.0.1:0 --data-dir "$dir" "$@" > "$log" 2>&1 &
  PIDS="$PIDS $!"
  local i=0
  while [ "$i" -lt 80 ]; do grep -q "moonflux serve listening" "$log" 2>/dev/null && break; sleep 0.1; i=$((i + 1)); done
  grep -q "moonflux serve listening" "$log" || { cat "$log" >&2; fail "serve did not start"; }
  grep "moonflux serve listening" "$log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1
}

PORT="$(start_serve "$WORK/limited.log" "$WORK/limited" --max-rps 2)"
OK=0; SHED=0
for i in 1 2 3 4 5 6; do
  if "$EXE" topic list --remote "127.0.0.1:$PORT" > "$WORK/t$i.out" 2>&1; then
    OK=$((OK + 1))
  elif grep -q "code 11" "$WORK/t$i.out" && grep -q "request rate limit exceeded" "$WORK/t$i.out"; then
    SHED=$((SHED + 1))
  else
    cat "$WORK/t$i.out" >&2; fail "1: unexpected failure on request $i (neither ok nor structured overload)"
  fi
done
[ "$OK" -ge 1 ] || fail "1: no request succeeded at all"
[ "$SHED" -ge 1 ] || fail "1: burst over --max-rps 2 was not shed"
grep -q "request refused at rate limit (2/s" "$WORK/limited.log" ||
  { cat "$WORK/limited.log" >&2; fail "1: server did not log the rate-limit refusal"; }
pass "1. --max-rps 2 passed early requests and shed the burst with code 11 + server log"

sleep 1.5
"$EXE" topic list --remote "127.0.0.1:$PORT" > "$WORK/after.out" 2>&1 ||
  { cat "$WORK/after.out" >&2; fail "2: a request after the refill wait was still shed"; }
pass "2. after a refill pause the limiter admits requests again"

PORT2="$(start_serve "$WORK/open.log" "$WORK/open")"
for i in 1 2 3 4 5 6; do
  "$EXE" topic list --remote "127.0.0.1:$PORT2" > "$WORK/o$i.out" 2>&1 ||
    { cat "$WORK/o$i.out" >&2; fail "3: request $i failed with the limiter off"; }
done
pass "3. without --max-rps the limiter is off (same burst all succeed)"

if "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" --max-rps nope \
  > "$WORK/bad.out" 2>&1; then
  fail "4: invalid --max-rps was accepted"
fi
grep -q -- "--max-rps expects a non-negative integer" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "4: refusal lacks its reason"; }
pass "4. invalid --max-rps is refused by name"

echo "E2E-P103-REQUEST-RATE-LIMIT: $PASS passed"
