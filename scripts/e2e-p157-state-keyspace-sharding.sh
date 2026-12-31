#!/bin/bash
# E2E-P157-STATE-KEYSPACE-SHARDING: a state topic may have multiple
# partitions; the host routes each state record to the partition chosen by
# FNV-1a of its key, and a remote state view replays every partition. The
# first run spreads four keys across all three partitions; a second run
# continues every key's count from 2, proving the view was rebuilt from all
# shards (not just partition 0).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p157.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P157_SC_PORT:-19815}"
A_PORT="${MOONFLUX_P157_A_PORT:-19816}"
WORDKEYS="$ROOT/_build/wasm/debug/build/apps/operator-wordkeys/operator-wordkeys.wasm"
COUNTER="$ROOT/_build/wasm/debug/build/apps/operator-counter/operator-counter.wasm"

fail() { echo "E2E-P157-STATE-KEYSPACE-SHARDING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P157-STATE-KEYSPACE-SHARDING PASS: $*"; PASS=$((PASS + 1)); }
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
if [ ! -f "$WORDKEYS" ] || [ ! -f "$COUNTER" ]; then
  "$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
    { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }
fi

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_nodes() {
  for _ in $(seq 1 140); do
    NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
    case "$NODES" in *"$1"*) return 0 ;; esac
    sleep 0.25
  done
  return 1
}
leader_of() { "$EXE" cluster leader --topic "$1" --partition "$2" --remote "$SC" 2>/dev/null || true; }
wait_all_leaders() {
  for _ in $(seq 1 120); do
    local ok=1
    for p in 0 1 2; do
      [ -n "$(leader_of state "$p")" ] || ok=0
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
run_until() { # output want-lines/pattern [expected-text]
  local out="$1" want="$2" text="${3:-}"
  "$EXE" pipeline run --name p157-shard --control "$SC" --spec "$WORK/count.json" \
    > "$out" 2> "$out.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  local i=0
  while [ "$i" -lt 150 ]; do
    if [ -n "$text" ]; then
      [ "$(grep -c "^$text\$" "$out" 2>/dev/null || true)" -ge "$want" ] && break
    else
      [ "$(wc -l < "$out" | tr -d ' ')" -ge "$want" ] && break
    fi
    sleep 0.1
    i=$((i + 1))
  done
  sleep 0.4
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

for port in "$SC_PORT" "$A_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
A="127.0.0.1:$A_PORT"
mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" spu --id spu-state --listen "$A" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/a.log" "listening on" 150 ||
  { cat "$WORK/a.log"; fail "setup: spu did not start"; }
wait_nodes spu-state || { cat "$WORK/sc.log"; fail "setup: spu-state did not register"; }
for tspec in "events 1" "state 3"; do
  set -- $tspec
  "$EXE" topic create --name "$1" --partitions "$2" --replication-factor 1 \
    --remote "$SC" > "$WORK/create-$1.out" 2>&1 ||
    { cat "$WORK/create-$1.out"; fail "setup: topic $1 create failed"; }
done
wait_all_leaders || { cat "$WORK/sc.log"; fail "setup: state partitions did not get leaders"; }
E_LEADER="$(leader_of events 0)"
[ -n "$E_LEADER" ] || { cat "$WORK/sc.log"; fail "setup: events has no leader"; }
printf 'alpha\nbeta\ngamma\none\n' > "$WORK/in.txt"
"$EXE" produce --topic events --partition 0 --file "$WORK/in.txt" --remote "$E_LEADER" \
  > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "setup: produce to events failed"; }
cat > "$WORK/count.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p157-shard"},
 "spec":{"source":{"type":"topic","name":"events","from":"beginning"},
 "topic":{"name":"events"},
 "state":{"topic":"state"},
 "transforms":[
   {"type":"wasm","module":"$WORDKEYS","config":{}},
   {"type":"wasm","module":"$COUNTER","config":{}}],
 "sink":{"type":"stdout"}}}
EOF

# ---- 1. the first run writes its keys across all three state partitions ----
run_until "$WORK/out1" 4
[ "$(wc -l < "$WORK/out1" | tr -d ' ')" -ge 4 ] ||
  { cat "$WORK/out1.err" "$WORK/out1" >&2; fail "1: the first stateful run did not process the four keys"; }
for p in 0 1 2; do
  L="$(leader_of state "$p")"
  [ -n "$L" ] || { cat "$WORK/sc.log"; fail "1: state[$p] has no leader"; }
  "$EXE" consume --topic state --partition "$p" --from 0 --remote "$L" \
    > "$WORK/state-$p.out" 2> "$WORK/state-$p.err" ||
    { cat "$WORK/state-$p.err"; fail "1: consuming state[$p] failed"; }
  [ "$(grep -v '__moonflux_progress__' "$WORK/state-$p.out" | grep -c . || true)" -ge 1 ] ||
    { cat "$WORK/state-$p.out" >&2; fail "1: state partition $p received no key records"; }
done
pass "1. the first run wrote key records to all three partitions of the sharded state topic (alpha/beta/gamma/one hash across them)"

# ---- 2. a second run rebuilds the whole view from all shards ----------------
run_until "$WORK/out2" 4 2
[ "$(grep -c '^2$' "$WORK/out2" || true)" -eq 4 ] ||
  { cat "$WORK/out2.err" "$WORK/out2" >&2; fail "2: the second run did not continue all four counts to 2 from the sharded state"; }
pass "2. the second run resumed every key at count 2, proving the remote state view replayed all three partitions"

echo "E2E-P157-STATE-KEYSPACE-SHARDING: $PASS passed"
