#!/bin/bash
# E2E-P105-PREFIX-CHAIN: a SYNC_ACK with a matching tail anchor but a
# divergent prefix digest is rejected (the last frame can match while an
# earlier frame differs).
#
#   1. RF=2 events: 2 records (one frame) replicated, HW/LEO 2 2.
#   2. Follower stops; leader writes frames [2,4) and [4,7): LEO 7, HW 2.
#   3. A forged SYNC_ACK from the follower's address reports leo=7 with the
#      leader's real last-frame identity (base 4, count 3, frame CRC) but a
#      wrong prefix chain digest. The tail anchor matches; the chain does
#      not, so the leader logs "content chain mismatch" and HW stays 2.
#      Without chain verification this ack would jump HW to 7.
#   4. The real follower restarts, pulls the missing frames, acks with the
#      matching chain, and HW reaches 7 7 with bytes identical.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p105.XXXXXX)"
PASS=0
SC_PORT="${MOONFLUX_P105_SC_PORT:-19841}"
A_PORT="${MOONFLUX_P105_A_PORT:-19842}"
B_PORT="${MOONFLUX_P105_B_PORT:-19843}"
A_PID=""; B_PID=""; SC_PID=""
fail() { echo "E2E-P105-PREFIX-CHAIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P105-PREFIX-CHAIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $A_PID $B_PID $SC_PID; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() {
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.1; i=$((i + 1)); done
  return 1
}
wait_offsets() {
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster offsets --topic events --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$2" ] && return 0
    sleep 0.25
  done
  return 1
}
parts() { cat "$1"/topics/events/partition-0/*.log 2>/dev/null; }
produce_file() {
  "$EXE" produce --topic events --file "$2" --remote "$1" > "$WORK/produce.out" 2>&1 ||
    { cat "$WORK/produce.out" >&2; fail "produce to $1 failed"; }
}

"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
wait_for "$WORK/sc.log" "moonflux sc listening" || { cat "$WORK/sc.log" >&2; fail "setup: sc did not start"; }
"$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/spu-a" --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-a.log" 2>&1 &
A_PID=$!
"$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/spu-b" --sc "127.0.0.1:$SC_PORT" > "$WORK/spu-b.log" 2>&1 &
B_PID=$!
for _ in $(seq 1 80); do
  "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q spu-a &&
    "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q spu-b && break
  sleep 0.25
done
"$EXE" topic create --name events --partitions 1 --replication-factor 2 --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out" >&2; fail "setup: topic create failed"; }
LEADER=""
for _ in $(seq 1 80); do
  LEADER="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log" >&2; fail "setup: no leader"; }
if [ "$LEADER" = "127.0.0.1:$A_PORT" ]; then
  L_DIR="$WORK/spu-a"; L_LOG="$WORK/spu-a.log"; F_DIR="$WORK/spu-b"; F_LOG="$WORK/spu-b.log"; F_PORT="$B_PORT"; F_ADDR="127.0.0.1:$B_PORT"; F_PID="$B_PID"; F_DIR_IS_A=0
else
  L_DIR="$WORK/spu-b"; L_LOG="$WORK/spu-b.log"; F_DIR="$WORK/spu-a"; F_LOG="$WORK/spu-a.log"; F_PORT="$A_PORT"; F_ADDR="127.0.0.1:$A_PORT"; F_PID="$A_PID"; F_DIR_IS_A=1
fi

printf 'L0\nL1\n' > "$WORK/f1.txt"
produce_file "$LEADER" "$WORK/f1.txt"
wait_offsets "$LEADER" "2 2" || fail "1: HW/LEO did not reach 2 2"
cmp -s <(parts "$L_DIR") <(parts "$F_DIR") || fail "1: replicas do not match"
pass "1. two records replicated as one frame; HW/LEO 2 2"

# ---- 2. stop the follower, leader writes two more frames ----
kill -9 "$F_PID" 2>/dev/null; wait "$F_PID" 2>/dev/null || true
printf 'L2\nL3\n' > "$WORK/f2.txt"
printf 'L4\nL5\nL6\n' > "$WORK/f3.txt"
produce_file "$LEADER" "$WORK/f2.txt"
produce_file "$LEADER" "$WORK/f3.txt"
wait_offsets "$LEADER" "2 7" || fail "2: leader did not reach HW=2 LEO=7 while follower was down"
pass "2. leader wrote two more frames to LEO 7; HW stayed 2"

# ---- 3. forged ack: real last-frame anchor + wrong chain digest ----
python3 - "$L_DIR" "$F_ADDR" > "$WORK/ack.hex" <<'PY' || fail "3: could not build forged ack"
import glob, sys
log_dir, from_addr = sys.argv[1], sys.argv[2]
def uleb(v):
    out = bytearray()
    while True:
        b = v & 0x7f; v >>= 7
        if v: out.append(b | 0x80)
        else: out.append(b); return bytes(out)
def field(s):
    b = s.encode(); return uleb(len(b)) + b
files = sorted(glob.glob(log_dir + "/topics/events/partition-0/*.log"))
data = b"".join(open(f, "rb").read() for f in files)
off = 0; last = None
while off < len(data):
    assert data[off:off+3] == b"MFB", ("bad magic at", off)
    blen = int.from_bytes(data[off+4:off+8], "big")
    base = int.from_bytes(data[off+8:off+16], "big", signed=True)
    crc = int.from_bytes(data[off+16:off+20], "big")
    count = int.from_bytes(data[off+20:off+24], "big")
    last = (base, count, crc)
    off += 8 + blen
assert last is not None, "empty leader log"
base, count, crc = last
leo = base + count
payload = (field("events") + uleb(0) + field(from_addr) +
           leo.to_bytes(8, "big", signed=True) +
           base.to_bytes(8, "big", signed=True) + uleb(count) +
           crc.to_bytes(4, "big") +
           (0).to_bytes(8, "big", signed=True) +
           (0xDEADBEEF).to_bytes(4, "big"))
print(payload.hex())
PY
mv "$WORK/ack.hex" "$WORK/ack_payload.txt"
PAYLOAD="$(cat "$WORK/ack_payload.txt")"
python3 "$ROOT/scripts/mfs_probe.py" "$LEADER" --cmd 12 --payload "$PAYLOAD" > "$WORK/probe.out" 2>&1 ||
  { cat "$WORK/probe.out" >&2; fail "3: leader refused the forged ack at the protocol level (expected an accepted frame with current offsets)"; }
wait_for "$L_LOG" "content chain mismatch" 80 || { tail -10 "$L_LOG" >&2; fail "3: leader did not log the chain mismatch"; }
OFF="$("$EXE" cluster offsets --topic events --remote "$LEADER" 2>&1)" || fail "3: offsets failed"
[ "$OFF" = "2 7" ] || { echo "offsets: $OFF" >&2; fail "3: forged matching-tail ack advanced HW (expected 2 7)"; }
pass "3. matching tail anchor + wrong chain digest was rejected; HW stayed 2"

# ---- 4. real follower returns and catches up with a matching chain ----
if [ "$F_DIR_IS_A" = "1" ]; then
  "$EXE" spu --id spu-a --listen "127.0.0.1:$F_PORT" --data-dir "$F_DIR" --sc "127.0.0.1:$SC_PORT" > "$F_LOG" 2>&1 &
  A_PID=$!
else
  "$EXE" spu --id spu-b --listen "127.0.0.1:$F_PORT" --data-dir "$F_DIR" --sc "127.0.0.1:$SC_PORT" > "$F_LOG" 2>&1 &
  B_PID=$!
fi
CONVERGED=0
for _ in $(seq 1 100); do
  if cmp -s <(parts "$L_DIR") <(parts "$F_DIR"); then CONVERGED=1; break; fi
  sleep 0.25
done
[ "$CONVERGED" = "1" ] || fail "4: replicas did not converge byte-for-byte"
wait_offsets "$LEADER" "7 7" || fail "4: HW did not reach 7 7 after the real follower caught up"
"$EXE" consume --topic events --remote "$LEADER" > "$WORK/read.out" 2>/dev/null || fail "4: consume failed"
grep -q $'\tL0' "$WORK/read.out" && grep -q $'\tL6' "$WORK/read.out" ||
  { cat "$WORK/read.out" >&2; fail "4: leader records not all readable"; }
pass "4. real follower caught up; replicas identical and HW/LEO reached 7 7"

echo "E2E-P105-PREFIX-CHAIN: $PASS passed"
