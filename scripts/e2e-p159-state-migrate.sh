#!/bin/bash
# E2E-P159-STATE-MIGRATE: offline state-topic migration to a new declared
# partition layout. The latest live view is copied to a fresh topic with a
# DIFFERENT partition count (3 -> 5), operator keys are re-hashed, and host
# metadata goes last. A dry run writes nothing. The pipeline restarted against
# the migrated topic continues every key's count, proving the whole view was
# rebuilt after the rewrite; a second migration into the now non-empty target
# is refused by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p159.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P159_SC_PORT:-19870}"
A_PORT="${MOONFLUX_P159_A_PORT:-19874}"
WORDKEYS="$ROOT/_build/wasm/debug/build/apps/operator-wordkeys/operator-wordkeys.wasm"
COUNTER="$ROOT/_build/wasm/debug/build/apps/operator-counter/operator-counter.wasm"

fail() { echo "E2E-P159-STATE-MIGRATE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P159-STATE-MIGRATE PASS: $*"; PASS=$((PASS + 1)); }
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
    "$EXE" cluster nodes --remote "$SC" 2>/dev/null | grep -q "$1" && return 0
    sleep 0.25
  done
  return 1
}
leader_of() { "$EXE" cluster leader --topic "$1" --partition "$2" --remote "$SC" 2>/dev/null || true; }
wait_all_leaders() { # topic partitions
  for _ in $(seq 1 120); do
    local ok=1
    for p in $(seq 0 $(($2 - 1))); do
      [ -n "$(leader_of "$1" "$p")" ] || ok=0
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
run_until() { # spec want label [resume]
  local spec="$1" want="$2" out="$WORK/out-$3"
  local resume="${4:-}"
  if [ "$resume" = "resume" ]; then
    "$EXE" pipeline run --name p159-migrate --control "$SC" --spec "$spec" --resume       > "$out" 2> "$out.err" &
  else
    "$EXE" pipeline run --name p159-migrate --control "$SC" --spec "$spec"       > "$out" 2> "$out.err" &
  fi
  local pid=$!
  PIDS="$PIDS $pid"
  local i=0
  while [ "$i" -lt 150 ]; do
    [ "$(wc -l < "$out" | tr -d ' ')" -ge "$want" ] && break
    sleep 0.1; i=$((i + 1))
  done
  sleep 0.4
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  grep -c '^1$' "$out" >/dev/null || true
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
"$EXE" spu --id spu-migrate --listen "$A" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/a.log" "listening on" 150 ||
  { cat "$WORK/a.log"; fail "setup: spu did not start"; }
wait_nodes spu-migrate || { cat "$WORK/sc.log"; fail "setup: spu did not register"; }
for tspec in "events 1" "state 3" "state5 5" "state5dry 5"; do
  set -- $tspec
  "$EXE" topic create --name "$1" --partitions "$2" --replication-factor 1 \
    --remote "$SC" > "$WORK/create-$1.out" 2>&1 ||
    { cat "$WORK/create-$1.out"; fail "setup: topic $1 create failed"; }
done
wait_all_leaders events 1 || { cat "$WORK/sc.log"; fail "setup: events leaders missing"; }
wait_all_leaders state 3 || { cat "$WORK/sc.log"; fail "setup: state leaders missing"; }
wait_all_leaders state5 5 || { cat "$WORK/sc.log"; fail "setup: state5 leaders missing"; }
wait_all_leaders state5dry 5 || { cat "$WORK/sc.log"; fail "setup: state5dry leaders missing"; }
E_LEADER="$(leader_of events 0)"
printf 'alpha\nbeta\ngamma\none\n' > "$WORK/in.txt"
"$EXE" produce --topic events --partition 0 --file "$WORK/in.txt" --remote "$E_LEADER" \
  > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "setup: produce to events failed"; }
mk_spec() { # state-topic outfile
  cat > "$2" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p159-migrate"},
 "spec":{"source":{"type":"topic","name":"events","from":"beginning"},
 "topic":{"name":"events"},
 "state":{"topic":"$1"},
 "transforms":[
   {"type":"wasm","module":"$WORDKEYS","config":{}},
   {"type":"wasm","module":"$COUNTER","config":{}}],
 "sink":{"type":"stdout"}}}
EOF
}
mk_spec state "$WORK/source.json"
mk_spec state5 "$WORK/target.json"
mk_spec state5dry "$WORK/dry.json"

# ---- 1. seed source state (3 partitions) ----------------------------------
run_until "$WORK/source.json" 4 source resume
[ "$(grep -c '^1$' "$WORK/out-source")" -eq 4 ] ||
  { cat "$WORK/out-source.err" "$WORK/out-source" >&2; fail "1: source run did not produce four counts of 1"; }
pass "1. seeded the 3-partition source state (four operator keys plus a resume progress marker)"

# ---- 2. dry run writes nothing ---------------------------------------------
"$EXE" state migrate --from-topic state --to-topic state5dry --remote "$SC" --dry-run \
  > "$WORK/dry.out" 2> "$WORK/dry.err" ||
  { cat "$WORK/dry.out" "$WORK/dry.err"; fail "2: dry run failed"; }
grep -q "state migrate (dry run):" "$WORK/dry.out" && grep -q "would be written to state5dry\[5\]" "$WORK/dry.out" &&
  grep -q "host records go last" "$WORK/dry.out" ||
  { cat "$WORK/dry.out"; fail "2: dry run did not describe the target layout"; }
run_until "$WORK/dry.json" 4 dry
[ "$(grep -c '^1$' "$WORK/out-dry")" -eq 4 ] ||
  { cat "$WORK/out-dry.err" "$WORK/out-dry" >&2; fail "2: the dry-run destination was not empty"; }
pass "2. dry run described the rehash without writing; a pipeline on the planned destination started empty and counted from 1"

# ---- 3. real migration 3 -> 5 and resume from the new topic ---------------
"$EXE" state migrate --from-topic state --to-topic state5 --remote "$SC" \
  > "$WORK/migrate.out" 2> "$WORK/migrate.err" ||
  { cat "$WORK/migrate.out" "$WORK/migrate.err"; fail "3: state migration failed"; }
grep -q "state migrated:" "$WORK/migrate.out" && grep -q "state\[3\] to state5\[5\]" "$WORK/migrate.out" ||
  { cat "$WORK/migrate.out"; fail "3: migration did not report the 3 -> 5 layout change"; }
# host metadata (the progress marker) must have been copied exactly once
: > "$WORK/state5.all"
for p in 0 1 2 3 4; do
  L="$(leader_of state5 "$p")"
  [ -n "$L" ] || { fail "3: state5[$p] has no leader"; }
  "$EXE" consume --topic state5 --partition "$p" --from 0 --remote "$L" \
    >> "$WORK/state5.all" 2> "$WORK/state5-$p.err" ||
    { cat "$WORK/state5-$p.err"; fail "3: consuming state5[$p] failed"; }
done
[ "$(grep -c '__moonflux_progress__' "$WORK/state5.all" || true)" -eq 1 ] ||
  { cat "$WORK/state5.all" >&2; fail "3: the migrated topic did not hold exactly one progress marker"; }
run_until "$WORK/target.json" 4 target
[ "$(grep -c '^2$' "$WORK/out-target")" -eq 4 ] ||
  { cat "$WORK/out-target.err" "$WORK/out-target" >&2; fail "3: the restarted pipeline did not resume all four counts at 2"; }
pass "3. migrated the latest view from 3 to 5 partitions (one copied progress marker); the restarted pipeline counted all four keys to 2"

# ---- 4. a non-empty destination and an identical source/target are refused -
set +e
"$EXE" state migrate --from-topic state --to-topic state5 --remote "$SC" \
  > "$WORK/again.out" 2> "$WORK/again.err"
AGAIN_RC=$?
"$EXE" state migrate --from-topic state --to-topic state --remote "$SC" \
  > "$WORK/same.out" 2> "$WORK/same.err"
SAME_RC=$?
set -e
[ "$AGAIN_RC" -ne 0 ] && grep -q "destination state topic state5 is not empty" "$WORK/again.err" ||
  { cat "$WORK/again.out" "$WORK/again.err"; fail "4: a non-empty destination was not refused by name"; }
[ "$SAME_RC" -ne 0 ] && grep -q -- "--from-topic and --to-topic must differ" "$WORK/same.err" ||
  { cat "$WORK/same.out" "$WORK/same.err"; fail "4: an identical source/target was not refused by name"; }
pass "4. a non-empty destination and an identical source/target are refused by name"

echo "E2E-P159-STATE-MIGRATE: $PASS passed"
