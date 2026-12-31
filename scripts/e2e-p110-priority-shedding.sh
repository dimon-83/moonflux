#!/bin/bash
# E2E-P110-PRIORITY-SHEDDING: reserved global capacity for high-priority
# credentials (auth.json `priority: "high"` + serve `--max-rps-reserve N`).
#
#   1. with --max-rps 2 --max-rps-reserve 1: a normal credential may spend
#      the non-reserved surplus, then is shed (code 11) while one token is
#      still reserved; a high-priority credential may spend that token; the
#      bucket refills and normal traffic is admitted again.
#   2. an unknown credential priority is refused at startup by name.
#   3. a reserve above --max-rps is refused at startup by name.
#   4. a reserve without a positive --max-rps is refused at startup by name.
#
# The sequence runs over already-authenticated connections through the
# independent Python protocol probe: connection setup/auth is not charged,
# and the requests are sent back-to-back so the token bucket cannot refill
# between the two normal requests.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p110.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P110-PRIORITY-SHEDDING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P110-PRIORITY-SHEDDING PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

mkdir -p "$WORK/auth"
cat > "$WORK/auth/auth.json" <<'JSON'
{"credentials":[
  {"name":"low","token":"low-secret-1234","role":"root","priority":"normal"},
  {"name":"high","token":"high-secret-1234","role":"root","priority":"high"}
]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/auth" \
  --max-rps 2 --max-rps-reserve 1 > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do
  grep -q "moonflux serve listening" "$WORK/serve.log" 2>/dev/null && break
  sleep 0.1
done
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "setup: serve did not start"; }
grep -q "authentication ENABLED" "$WORK/serve.log" || { cat "$WORK/serve.log" >&2; fail "setup: auth is not enabled"; }

python3 - "$PORT" "$ROOT/scripts" <<'PY' || fail "1: the reserved-capacity sequence behaved wrongly"
import sys, time
sys.dont_write_bytecode = True
sys.path.insert(0, sys.argv[2])
import mfs_probe as p

port = int(sys.argv[1])
CMD_TOPIC_LIST = 16

def connect(token):
    s = p.connect("127.0.0.1:%d" % port, None, None, None)
    s.sendall(p.frame(p.CMD_HELLO, 0, (1).to_bytes(4, "big") + (0).to_bytes(4, "big")))
    cmd, _ = p.recv_frame(s)
    if cmd != p.CMD_WELCOME:
        raise SystemExit("setup: handshake failed")
    s.sendall(p.frame(p.CMD_AUTH, 0, token.encode()))
    cmd, reply = p.recv_frame(s)
    if cmd == p.CMD_ERR:
        raise SystemExit("setup: auth failed: %s" % (p.decode_error(reply),))
    return s

def call(s, rid):
    s.sendall(p.frame(CMD_TOPIC_LIST, rid, b""))
    cmd, reply = p.recv_frame(s)
    if cmd == p.CMD_ERR:
        return p.decode_error(reply)
    return None

low = connect("low-secret-1234")
high = connect("high-secret-1234")
try:
    # Bucket starts at 2. A normal request may spend the surplus (2 -> 1).
    if call(low, 1) is not None:
        raise SystemExit("1a: normal traffic was shed while the bucket was full")
    # One token is reserved: normal needs 2, so it is shed at 1.
    err = call(low, 2)
    if err is None or err[0] != 11:
        raise SystemExit("1b: normal traffic consumed the reserved token: %r" % (err,))
    # The high-priority credential may spend the reserved token.
    if call(high, 3) is not None:
        raise SystemExit("1c: high-priority traffic could not spend the reserved token")
    # Let the bucket refill; normal traffic is admitted again.
    time.sleep(1.2)
    if call(low, 4) is not None:
        raise SystemExit("1d: normal traffic was not admitted after the refill")
finally:
    low.close()
    high.close()
PY
grep -q "request refused at rate limit" "$WORK/serve.log" ||
  { cat "$WORK/serve.log" >&2; fail "1e: the shed request was not logged by the hub"; }
pass "1. normal stops at the reserve, high spends it, refill restores normal traffic"

# ---- 2. invalid credential priority -------------------------------------
mkdir -p "$WORK/bad-priority"
cat > "$WORK/bad-priority/auth.json" <<'JSON'
{"credentials":[{"name":"eve","token":"eve-secret-1234","role":"root","priority":"urgent"}]}
JSON
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad-priority" > "$WORK/bad-priority.log" 2>&1 &
BAD=$!
for _ in $(seq 1 80); do kill -0 "$BAD" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$BAD" 2>/dev/null; then
  kill -9 "$BAD" 2>/dev/null; wait "$BAD" 2>/dev/null || true
  fail "2: an unknown credential priority was accepted"
fi
wait "$BAD" 2>/dev/null || true
grep -q "priority must be" "$WORK/bad-priority.log" ||
  { cat "$WORK/bad-priority.log" >&2; fail "2: the invalid-priority refusal lacks its reason"; }
pass "2. an unknown credential priority is refused at startup by name"

# ---- 3. reserve greater than the rate cap -------------------------------
mkdir -p "$WORK/bad-reserve"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad-reserve" \
  --max-rps 2 --max-rps-reserve 3 > "$WORK/bad-reserve.log" 2>&1 &
BAD=$!
for _ in $(seq 1 80); do kill -0 "$BAD" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$BAD" 2>/dev/null; then
  kill -9 "$BAD" 2>/dev/null; wait "$BAD" 2>/dev/null || true
  fail "3: a reserve above --max-rps was accepted"
fi
wait "$BAD" 2>/dev/null || true
grep -q "must not exceed --max-rps" "$WORK/bad-reserve.log" ||
  { cat "$WORK/bad-reserve.log" >&2; fail "3: the reserve-cap refusal lacks its reason"; }
pass "3. a reserve above --max-rps is refused at startup by name"

# ---- 4. reserve without a positive rate cap ------------------------------
mkdir -p "$WORK/bad-reserve-only"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad-reserve-only" \
  --max-rps-reserve 1 > "$WORK/bad-reserve-only.log" 2>&1 &
BAD=$!
for _ in $(seq 1 80); do kill -0 "$BAD" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$BAD" 2>/dev/null; then
  kill -9 "$BAD" 2>/dev/null; wait "$BAD" 2>/dev/null || true
  fail "4: a reserve without --max-rps was accepted"
fi
wait "$BAD" 2>/dev/null || true
grep -q "requires --max-rps" "$WORK/bad-reserve-only.log" ||
  { cat "$WORK/bad-reserve-only.log" >&2; fail "4: the reserve-without-cap refusal lacks its reason"; }
pass "4. a reserve without a positive --max-rps is refused at startup by name"

echo "E2E-P110-PRIORITY-SHEDDING: $PASS passed"
