#!/bin/bash
# Probe (needs an older build, so not in gates.sh): mixed-version CONTROL
# PLANE and data-node compatibility. Build an older checkout's moonflux.exe and
# pass it as <old-cli>:
#
#   1. NEW sc + NEW spu, driven by the OLD CLI   (old client -> new servers)
#   2. OLD sc + OLD spu, driven by the NEW CLI   (new client -> old servers)
#   3. NEW sc + OLD spu                          (old data node, new control plane)
#   4. OLD sc + NEW spu                          (new data node, old control plane)
#
# Each scenario: register both nodes, declare a topic through the control
# plane, get a leader, produce two records, wait for HW/LEO 2 2, and compare
# the two replicas' segment bytes. This extends check-mixed-version.sh (which
# covers the replication link itself) to the control commands and node
# registration/heartbeat/placement surface.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OLD="${1:?usage: scripts/check-mixed-version-control.sh <old-cli> [new-cli]}"
NEW="${2:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$OLD" ] || { echo "old cli not executable: $OLD" >&2; exit 2; }
[ -x "$NEW" ] || { echo "new cli not executable: $NEW" >&2; exit 2; }

W="$(mktemp -d /tmp/mf-mixedctl.XXXXXX)"
SC_PORT=19871; A_PORT=19872; B_PORT=19873
SC="127.0.0.1:$SC_PORT"
PIDS=""
PASS=0
fail() { echo "MIXED-CONTROL FAIL: $*" >&2; exit 1; }
pass() { echo "MIXED-CONTROL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null; wait "$p" 2>/dev/null; done
  rm -rf "$W"
}
trap cleanup EXIT
wait_log() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_port() { # port [tenths]
  local i=0
  while [ "$i" -lt "${2:-100}" ]; do
    lsof -i ":$1" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
ports_free() {
  local i=0
  while [ "$i" -lt 80 ]; do
    if ! lsof -i ":$SC_PORT" -sTCP:LISTEN > /dev/null 2>&1 &&
      ! lsof -i ":$A_PORT" -sTCP:LISTEN > /dev/null 2>&1 &&
      ! lsof -i ":$B_PORT" -sTCP:LISTEN > /dev/null 2>&1; then
      return 0
    fi
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
stop_cluster() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null; done
  for p in $PIDS; do wait "$p" 2>/dev/null || true; done
  PIDS=""
  ports_free || fail "cluster processes did not release their ports"
}

run_scenario() { # name sc-binary spu-binary cli-binary
  local name="$1" scbin="$2" spubin="$3" cli="$4"
  local D="$W/$name"
  mkdir -p "$D/sc" "$D/a" "$D/b"
  echo "--- $name (sc=$(basename "$scbin"), spu=$(basename "$spubin"), cli=$(basename "$cli"))"
  "$scbin" sc --listen "$SC" --data-dir "$D/sc" > "$D/sc.log" 2>&1 & PIDS="$PIDS $!"
  wait_log "$D/sc.log" "moonflux sc listening" || { cat "$D/sc.log"; fail "$name: sc did not start"; }
  "$spubin" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$D/a" \
    --sc "$SC" > "$D/a.log" 2>&1 & PIDS="$PIDS $!"
  "$spubin" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$D/b" \
    --sc "$SC" > "$D/b.log" 2>&1 & PIDS="$PIDS $!"
  wait_port "$A_PORT" || { cat "$D/a.log"; fail "$name: spu-a did not start"; }
  wait_port "$B_PORT" || { cat "$D/b.log"; fail "$name: spu-b did not start"; }

  local nodes=""
  for _ in $(seq 1 100); do
    nodes="$("$cli" cluster nodes --remote "$SC" 2>/dev/null || true)"
    case "$nodes" in
      *spu-a*spu-b*|*spu-b*spu-a*) break ;;
    esac
    sleep 0.25
  done
  case "$nodes" in
    *spu-a*spu-b*|*spu-b*spu-a*) ;;
    *) echo "$nodes" >&2; cat "$D/a.log" "$D/b.log" >&2; fail "$name: the CLI did not see both nodes registered" ;;
  esac

  local topic="mctl$RANDOM"
  "$cli" topic create --name "$topic" --partitions 1 --replication-factor 2 \
    --remote "$SC" > "$D/create.out" 2>&1 ||
    { cat "$D/create.out" >&2; fail "$name: topic create through the control plane failed"; }
  "$cli" topic list --remote "$SC" > "$D/list.out" 2>&1 ||
    { cat "$D/list.out" >&2; fail "$name: topic list failed"; }
  grep -q "$topic" "$D/list.out" || { cat "$D/list.out" >&2; fail "$name: topic list lacks the declared topic"; }

  local leader=""
  for _ in $(seq 1 100); do
    leader="$("$cli" cluster leader --topic "$topic" --remote "$SC" 2>/dev/null || true)"
    [ -n "$leader" ] && break
    sleep 0.25
  done
  [ -n "$leader" ] || { cat "$D/sc.log" >&2; fail "$name: no leader was assigned"; }

  printf 'mixed\ncompat\n' > "$D/in.txt"
  "$cli" produce --topic "$topic" --file "$D/in.txt" --remote "$leader" > "$D/produce.out" 2>&1 ||
    { cat "$D/produce.out" >&2; fail "$name: produce failed"; }
  local out=""
  for _ in $(seq 1 100); do
    out="$("$cli" cluster offsets --topic "$topic" --remote "$leader" 2>/dev/null || true)"
    [ "$out" = "2 2" ] && break
    sleep 0.25
  done
  [ "$out" = "2 2" ] || { cat "$D/a.log" "$D/b.log" >&2; fail "$name: HW/LEO did not reach 2 2 (got $out)"; }
  if ! cmp -s <(cat "$D/a/topics/$topic/partition-0/"*.log) <(cat "$D/b/topics/$topic/partition-0/"*.log); then
    fail "$name: the two replicas' segment bytes differ"
  fi
  stop_cluster
  pass "$name: registration, topic create/list, leader, produce, offsets 2 2 and identical bytes"
}

run_scenario "new-sc+new-spu/old-cli" "$NEW" "$NEW" "$OLD"
run_scenario "old-sc+old-spu/new-cli" "$OLD" "$OLD" "$NEW"
run_scenario "new-sc/old-spu" "$NEW" "$OLD" "$NEW"
run_scenario "old-sc/new-spu" "$OLD" "$NEW" "$NEW"

echo "MIXED-CONTROL DONE $PASS scenario(s)"
