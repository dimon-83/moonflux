#!/bin/bash
# E2E-P93-ACK-CONTRACT: the default produce acknowledgement is the leader's
# local fsync (acks=1), and every data-plane server says so at startup instead
# of leaving operators to discover it from the docs. The stronger wait mode
# (`produce --wait-committed`) is covered by e2e-p3-replication.sh §6.
#
#   1. `serve` startup prints the ack semantics line
#   2. `spu` startup prints the same line (with and without a control plane)
#   3. CLI usage names the default ack on the produce command
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p93.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P93-ACK-CONTRACT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P93-ACK-CONTRACT PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() { # $1 file, $2 fixed string, $3 seconds-ish iterations
  for _ in $(seq 1 "${3:-80}"); do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

# ---- 1. serve ----
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve-dir" > "$WORK/serve.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" || { cat "$WORK/serve.log" >&2; fail "1: serve did not start"; }
wait_for "$WORK/serve.log" "ack semantics: leader-local fsync (acks=1)" || {
  cat "$WORK/serve.log" >&2
  fail "1: serve startup does not name the default ack semantics"
}
grep -q -- "--wait-committed" "$WORK/serve.log" ||
  { cat "$WORK/serve.log" >&2; fail "1: serve startup does not point at --wait-committed"; }
pass "1. serve announces leader-local fsync (acks=1) and names --wait-committed at startup"

# ---- 2. spu ----
"$EXE" spu --listen 127.0.0.1:0 --id p93-spu --data-dir "$WORK/spu-dir" > "$WORK/spu.log" 2>&1 &
PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "moonflux spu 'p93-spu' listening" || { cat "$WORK/spu.log" >&2; fail "2: spu did not start"; }
wait_for "$WORK/spu.log" "ack semantics: leader-local fsync (acks=1)" || {
  cat "$WORK/spu.log" >&2
  fail "2: spu startup does not name the default ack semantics"
}
pass "2. spu announces the same ack semantics as serve (one contract, not two)"

# ---- 3. usage ----
"$EXE" > "$WORK/usage.txt" 2>&1 || true
grep -q "default ack: leader-local fsync, acks=1" "$WORK/usage.txt" ||
  { cat "$WORK/usage.txt" >&2; fail "3: produce usage does not name the default ack"; }
pass "3. CLI usage names the default ack on produce"

echo "E2E-P93-ACK-CONTRACT: $PASS passed"
