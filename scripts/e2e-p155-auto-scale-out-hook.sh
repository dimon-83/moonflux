#!/bin/bash
# E2E-P155-AUTO-SCALE-OUT-HOOK: SC --auto-scale-min-spus N --scale-hook PATH
# calls an external provisioner when fewer than N active spus are online. SC
# never creates a node itself: the hook starts one that registers with the SC.
# The hook is called at most once per second and stops once the minimum is met.
#
#   1. SC with min 3 and a hook that (idempotently) starts spu-hook on the
#      third port. Only spu-a and spu-b are started by the test; the hook is
#      called with "scale-out <current> 3" and starts spu-hook, which
#      registers: cluster nodes lists all three, data written/read on a topic
#      works, and the hook invocation count stops growing while three nodes
#      are online.
#   2. --auto-scale-min-spus without --scale-hook, --scale-hook without the
#      minimum and a zero minimum are refused at startup by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p155.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P155_SC_PORT:-19835}"
A_PORT="${MOONFLUX_P155_A_PORT:-19836}"
B_PORT="${MOONFLUX_P155_B_PORT:-19837}"
C_PORT="${MOONFLUX_P155_C_PORT:-19838}"

fail() { echo "E2E-P155-AUTO-SCALE-OUT-HOOK FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P155-AUTO-SCALE-OUT-HOOK PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
nodes() { "$EXE" cluster nodes --remote "$SC" 2>/dev/null || true; }
wait_nodes() {
  for _ in $(seq 1 160); do
    N="$(nodes)"
    local ok=1
    for want in "$@"; do
      case "$N" in *"$want"*) ;; *) ok=0 ;; esac
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
leader_of() { "$EXE" cluster leader --topic sco --partition "$1" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic sco --partition "$1" --remote "$(leader_of "$1")" 2>/dev/null || true; }
wait_offsets() {
  local out=""
  for _ in $(seq 1 80); do
    out="$(offsets_of "$1")"
    [ "$out" = "$2" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
A="127.0.0.1:$A_PORT"
B="127.0.0.1:$B_PORT"
C="127.0.0.1:$C_PORT"
cat > "$WORK/scale-hook.sh" <<EOF
#!/bin/bash
printf '%s\n' "\$*" >> "$WORK/hook-calls.log"
if [ ! -f "$WORK/hook-started" ]; then
  : > "$WORK/hook-started"
  nohup "$EXE" spu --id spu-hook --listen "$C" --data-dir "$WORK/hook-spu" --sc "$SC" \
    > "$WORK/hook-spu.log" 2>&1 &
fi
EOF
chmod 755 "$WORK/scale-hook.sh"
mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" \
  --auto-scale-min-spus 3 --scale-hook "$WORK/scale-hook.sh" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" spu --id spu-a --listen "$A" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & PIDS="$PIDS $!"
"$EXE" spu --id spu-b --listen "$B" --data-dir "$WORK/b" --sc "$SC" \
  > "$WORK/b.log" 2>&1 & PIDS="$PIDS $!"
for node in a b; do
  wait_for "$WORK/$node.log" "listening on" 150 ||
    { cat "$WORK/$node.log"; fail "setup: spu-$node did not start"; }
done
wait_nodes spu-a spu-b spu-hook ||
  { cat "$WORK/hook-spu.log" "$WORK/sc/scale-hook.log" 2>/dev/null; cat "$WORK/sc.log" >&2; fail "1: the scale hook's spu-hook did not register alongside a/b"; }

# ---- 1. the hook supplied the third node -----------------------------------
[ -f "$WORK/hook-calls.log" ] ||
  { cat "$WORK/sc.log" >&2; fail "1: the scale hook was never called"; }
grep -q "scale-out .* 3$" "$WORK/hook-calls.log" ||
  { cat "$WORK/hook-calls.log" >&2; fail "1: the hook was not called with scale-out <current> 3"; }
grep -q "auto-scale-out: asked $WORK/scale-hook.sh to scale from .* to 3 active spu(s)" "$WORK/sc.log" ||
  { tail -20 "$WORK/sc.log" >&2; fail "1: the SC did not log the scale-out request"; }
"$EXE" topic create --name sco --partitions 2 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "1: topic create failed with the hook-provided node"; }
for _ in $(seq 1 120); do
  [ -n "$(leader_of 0)" ] && [ -n "$(leader_of 1)" ] && break
  sleep 0.25
done
[ -n "$(leader_of 0)" ] && [ -n "$(leader_of 1)" ] ||
  { cat "$WORK/sc.log"; fail "1: sco partitions were not placed"; }
printf 'sco-one\n' > "$WORK/in.txt"
"$EXE" produce --topic sco --partition 0 --file "$WORK/in.txt" \
  --remote "$(leader_of 0)" > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "1: produce on the scaled cluster failed"; }
OUT="$(wait_offsets 0 "1 1")"
[ "$OUT" = "1 1" ] || { cat "$WORK/sc.log"; fail "1: sco did not reach 1 1 (got $OUT)"; }
"$EXE" consume --topic sco --partition 0 --from 0 --remote "$(leader_of 0)" \
  | cut -f4 > "$WORK/read.out" 2>"$WORK/read.err" ||
  { cat "$WORK/read.err"; fail "1: consume on the scaled cluster failed"; }
grep -q '^sco-one$' "$WORK/read.out" ||
  { cat "$WORK/read.out" >&2; fail "1: the record written after scale-out was not readable"; }
# three nodes are online: the hook must not be called again
CALLS_BEFORE="$(wc -l < "$WORK/hook-calls.log" | tr -d ' ')"
sleep 2.2
CALLS_AFTER="$(wc -l < "$WORK/hook-calls.log" | tr -d ' ')"
[ "$CALLS_BEFORE" = "$CALLS_AFTER" ] ||
  { cat "$WORK/hook-calls.log" >&2; fail "1: the hook was called again while three nodes were already online ($CALLS_BEFORE -> $CALLS_AFTER)"; }
pass "1. the active SC called the hook with scale-out <current> 3; the hook started spu-hook which registered, data wrote/read on the three-node cluster, and the hook stopped being called once three nodes were online"

# ---- 2. flag validation ----------------------------------------------------
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad1" \
    --auto-scale-min-spus 3 > "$WORK/bad-nohook.out" 2>&1; then
  cat "$WORK/bad-nohook.out" >&2
  fail "2: --auto-scale-min-spus without --scale-hook was accepted"
fi
grep -q "auto-scale-min-spus requires --scale-hook" "$WORK/bad-nohook.out" ||
  { cat "$WORK/bad-nohook.out" >&2; fail "2: missing --scale-hook was not refused by name"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad2" \
    --scale-hook "$WORK/scale-hook.sh" > "$WORK/bad-nomin.out" 2>&1; then
  cat "$WORK/bad-nomin.out" >&2
  fail "2: --scale-hook without --auto-scale-min-spus was accepted"
fi
grep -q "scale-hook requires --auto-scale-min-spus" "$WORK/bad-nomin.out" ||
  { cat "$WORK/bad-nomin.out" >&2; fail "2: --scale-hook without minimum was not refused by name"; }
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad3" \
    --auto-scale-min-spus 0 --scale-hook "$WORK/scale-hook.sh" > "$WORK/bad-zero.out" 2>&1; then
  cat "$WORK/bad-zero.out" >&2
  fail "2: --auto-scale-min-spus 0 was accepted"
fi
grep -q "auto-scale-min-spus must be positive" "$WORK/bad-zero.out" ||
  { cat "$WORK/bad-zero.out" >&2; fail "2: --auto-scale-min-spus 0 was not refused by name"; }
pass "2. --auto-scale-min-spus/--scale-hook pairing and a positive minimum are enforced at startup by name"

echo "E2E-P155-AUTO-SCALE-OUT-HOOK: $PASS passed"
