#!/bin/bash
# Probe (needs a previous build, so not in gates.sh): mixed-version
# replication. Build an older checkout's moonflux.exe and pass it as <old-cli>:
#   1. NEW leader + OLD follower: produce until HW/LEO match, files identical
#   2. OLD leader + NEW follower: same
# It exercises the additive sync request/response capability negotiation
# (new followers only send the prefix-chain ack tail to new leaders; a new
# follower whose leader predates CMD_SYNC_DIGEST logs the fallback and keeps
# using the record-level probe). MOONFLUX_EXPECT_DIGEST_FALLBACK=1 asserts
# that fallback was actually taken in scenario 2.
#
# Both scenarios must swap the right side back: scenario 1 leaves the
# follower on the OLD binary, so scenario 2 restores the follower to NEW
# before putting the leader on OLD. (Before 2026-12-30 it did not, and the
# "OLD leader + NEW follower" case was really OLD+OLD.)
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OLD="${1:?usage: scripts/check-mixed-version.sh <old-cli> [new-cli]}"
NEW="${2:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$OLD" ] || { echo "old cli not executable: $OLD" >&2; exit 2; }
[ -x "$NEW" ] || { echo "new cli not executable: $NEW" >&2; exit 2; }
W=$(mktemp -d /tmp/mf-mixed.XXXX)
SC=19861; A=19862; B=19863
PIDS=""
cleanup(){ for p in $PIDS; do kill -9 $p 2>/dev/null; wait $p 2>/dev/null; done; }
trap 'cleanup; rm -rf "$W"' EXIT
wait_log(){ for _ in $(seq 1 80); do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.1; done; return 1; }
$NEW sc --listen 127.0.0.1:$SC --data-dir $W/sc > $W/sc.log 2>&1 & PIDS="$PIDS $!"
wait_log $W/sc.log "moonflux sc listening" || { cat $W/sc.log; exit 1; }
$NEW spu --id spu-a --listen 127.0.0.1:$A --data-dir $W/a --sc 127.0.0.1:$SC > $W/a.log 2>&1 & PA=$!; PIDS="$PIDS $PA"
$NEW spu --id spu-b --listen 127.0.0.1:$B --data-dir $W/b --sc 127.0.0.1:$SC > $W/b.log 2>&1 & PB=$!; PIDS="$PIDS $PB"
for _ in $(seq 1 80); do $NEW cluster nodes --remote 127.0.0.1:$SC 2>/dev/null | grep -q spu-a && $NEW cluster nodes --remote 127.0.0.1:$SC 2>/dev/null | grep -q spu-b && break; sleep 0.25; done
$NEW topic create --name events --partitions 1 --replication-factor 2 --remote 127.0.0.1:$SC >/dev/null || { echo "topic create failed"; exit 1; }
L=""; for _ in $(seq 1 80); do L=$($NEW cluster leader --topic events --remote 127.0.0.1:$SC 2>/dev/null || true); [ -n "$L" ] && break; sleep 0.25; done
echo "leader=$L"
# scenario A: restart follower with OLD binary
if [ "$L" = "127.0.0.1:$A" ]; then F_DIR=$W/b; F_PORT=$B; F_PID=$PB; F_ID=spu-b; else F_DIR=$W/a; F_PORT=$A; F_PID=$PA; F_ID=spu-a; fi
printf 'm0\nm1\n' > $W/in1
$NEW produce --topic events --file $W/in1 --remote "$L" >/dev/null || { echo "initial produce failed"; exit 1; }
for _ in $(seq 1 80); do out=$($NEW cluster offsets --topic events --remote "$L" 2>/dev/null || true); [ "$out" = "2 2" ] && break; sleep 0.25; done
echo "initial offsets=$out"
echo "--- scenario A: NEW leader + OLD follower"
kill -9 $F_PID 2>/dev/null; wait $F_PID 2>/dev/null || true
$OLD spu --id $F_ID --listen 127.0.0.1:$F_PORT --data-dir $F_DIR --sc 127.0.0.1:$SC > $F_DIR.log 2>&1 & NEWF=$!; PIDS="$PIDS $NEWF"
sleep 1
printf 'm2\nm3\n' > $W/in2
$NEW produce --topic events --file $W/in2 --remote "$L" >/dev/null || { echo "A produce failed"; exit 1; }
OK=0; for _ in $(seq 1 100); do out=$($NEW cluster offsets --topic events --remote "$L" 2>/dev/null || true); [ "$out" = "4 4" ] && OK=1 && break; sleep 0.25; done
echo "A offsets=$out ok=$OK"
if ! cmp -s <(cat $W/a/topics/events/partition-0/*.log) <(cat $W/b/topics/events/partition-0/*.log); then echo "A bytes differ"; tail -5 $F_DIR.log; exit 1; fi
echo "A bytes match"
# Put the follower back on the NEW binary: B must be OLD leader + NEW
# follower, not OLD+OLD (the follower was OLD for scenario A).
kill -9 $NEWF 2>/dev/null; wait $NEWF 2>/dev/null || true
$NEW spu --id $F_ID --listen 127.0.0.1:$F_PORT --data-dir $F_DIR --sc 127.0.0.1:$SC >> $F_DIR.log 2>&1 & NEWF2=$!; PIDS="$PIDS $NEWF2"
sleep 1
# scenario B: restart leader with OLD binary while follower NEW
if [ "$L" = "127.0.0.1:$A" ]; then OLD_PID=$PA; OLD_DIR=$W/a; OLD_PORT=$A; OLD_ID=spu-a; OLD_LOG=$W/a.log; else OLD_PID=$PB; OLD_DIR=$W/b; OLD_PORT=$B; OLD_ID=spu-b; OLD_LOG=$W/b.log; fi
echo "--- scenario B: OLD leader + NEW follower"
kill -9 $OLD_PID 2>/dev/null; wait $OLD_PID 2>/dev/null || true
$OLD spu --id $OLD_ID --listen 127.0.0.1:$OLD_PORT --data-dir $OLD_DIR --sc 127.0.0.1:$SC > $OLD_LOG 2>&1 & NEWL=$!; PIDS="$PIDS $NEWL"
sleep 1.5
printf 'm4\nm5\n' > $W/in3
$NEW produce --topic events --file $W/in3 --remote "$L" >/dev/null 2>&1 || echo "B produce first try failed"
OK=0; for _ in $(seq 1 120); do out=$($NEW cluster offsets --topic events --remote "$L" 2>/dev/null || true); [ "$out" = "6 6" ] && OK=1 && break; sleep 0.25; done
echo "B offsets=$out ok=$OK"
if ! cmp -s <(cat $W/a/topics/events/partition-0/*.log) <(cat $W/b/topics/events/partition-0/*.log); then echo "B bytes differ"; tail -5 $OLD_LOG; exit 1; fi
echo "B bytes match"
if [ "${MOONFLUX_EXPECT_DIGEST_FALLBACK:-0}" = "1" ]; then
  # The probe rides every 8th tick and only once the follower has a prefix;
  # give it a bounded window to report the fallback before judging.
  for _ in $(seq 1 100); do
    grep -q "falls back to the record-level probe" $F_DIR.log 2>/dev/null && break
    sleep 0.1
  done
  grep -q "falls back to the record-level probe" $F_DIR.log || {
    echo "B: the new follower did not log the digest fallback"; tail -10 $F_DIR.log; exit 1
  }
  echo "B digest fallback observed"
fi
echo "MIXED-TEST DONE ok=$OK"
exit $([ "$OK" = "1" ] && echo 0 || echo 1)
