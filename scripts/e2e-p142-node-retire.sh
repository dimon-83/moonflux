#!/bin/bash
# E2E-P142-NODE-RETIRE: retire a data node without losing its data. Leaders
# move through the drain, follower slots through learner migrations to an
# automatically chosen online spu, and once empty the node is excluded from
# new placement and balance targets.
#
#   1. SC + spu-a/spu-b, rf=2 topic ev with two partitions (three records
#      each). With only a and b, retire --node a is refused by name (no node
#      can take its replicas) and nothing is marked. Start spu-c, drain a so
#      it leads nothing; replica sets and records are still intact.
#   2. stop spu-c, retire --node a starts evacuating its two follower slots
#      (pending=2), then retire --cancel withdraws them: a is not retiring or
#      retired, keeps both replicas and offsets 3 3. Resume c.
#   3. retire --node a --wait completes: ev now lives on b and c only, the
#      leader is unchanged, offsets stay 3 3 and all records read; one more
#      record per partition writes to 4 4. A topic created afterwards (post)
#      is placed on b/c only, never on retired a.
#   4. start spu-d. retire --node b --wait moves its leaders to c and its
#      copies to d: ev and post end on c/d, their offsets and records survive,
#      and both keep writing. An unknown node and retiring c when c/d are the
#      only spus are refused by name, leaving c's state untouched.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p142.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P142_SC_PORT:-19976}"
A_PORT="${MOONFLUX_P142_A_PORT:-19977}"
B_PORT="${MOONFLUX_P142_B_PORT:-19978}"
C_PORT="${MOONFLUX_P142_C_PORT:-19979}"
D_PORT="${MOONFLUX_P142_D_PORT:-19980}"

fail() { echo "E2E-P142-NODE-RETIRE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P142-NODE-RETIRE PASS: $*"; PASS=$((PASS + 1)); }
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
views_of() { # topic
  "$EXE" cluster status --remote "$SC" 2>/dev/null |
    awk -v t="$1" 'index($0,"  " t "\t")==1 {on=1; next} /^  [^ ]/ {on=0} on && /^    \[/ {print}'
}
replicas_of() { printf '%s\n' "$1" | sed -E 's/.*replicas=([^ ]+) .*/\1/'; }
count_node() { # views address
  printf '%s\n' "$1" | while IFS= read -r line; do
    [ -n "$line" ] || continue
    replicas_of "$line" | tr ',' '\n'
  done | grep -cx "$2" || true
}
leader_of() { "$EXE" cluster leader --topic "$1" --partition "$2" --remote "$SC" 2>/dev/null || true; }
offsets_of() { "$EXE" cluster offsets --topic "$1" --partition "$2" --remote "$(leader_of "$1" "$2")" 2>/dev/null || true; }
wait_offsets() { # topic partition expected
  local out=""
  for _ in $(seq 1 80); do
    out="$(offsets_of "$1" "$2")"
    [ "$out" = "$3" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
wait_nodes() { # expected node names
  for _ in $(seq 1 140); do
    NODES="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
    local ok=1
    for want in "$@"; do
      case "$NODES" in *"$want"*) ;; *) ok=0 ;; esac
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
read_records() { # topic partition prefix expected [leader]
  local leader="${5:-$(leader_of "$1" "$2")}"
  "$EXE" consume --topic "$1" --partition "$2" --from 0 --remote "$leader" 2>"$WORK/read-$1-$2.err" |
    cut -f4 > "$WORK/read-$1-$2.out"
  local n
  n="$(grep -c "^$3" "$WORK/read-$1-$2.out" || true)"
  [ "$n" = "$4" ] || { cat "$WORK/read-$1-$2.err" "$WORK/read-$1-$2.out" >&2; return 1; }
  return 0
}

for port in "$SC_PORT" "$A_PORT" "$B_PORT" "$C_PORT" "$D_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
A="127.0.0.1:$A_PORT"
B="127.0.0.1:$B_PORT"
C="127.0.0.1:$C_PORT"
D="127.0.0.1:$D_PORT"

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" topic create --name ev --partitions 2 --replication-factor 2 \
  --remote "$SC" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "setup: topic create failed"; }
"$EXE" spu --id spu-a --listen "$A" --data-dir "$WORK/a" --sc "$SC" \
  > "$WORK/a.log" 2>&1 & A_PID=$!; PIDS="$PIDS $A_PID"
"$EXE" spu --id spu-b --listen "$B" --data-dir "$WORK/b" --sc "$SC" \
  > "$WORK/b.log" 2>&1 & B_PID=$!; PIDS="$PIDS $B_PID"
for node in a b; do
  wait_for "$WORK/$node.log" "listening on" 150 ||
    { cat "$WORK/$node.log"; fail "setup: spu-$node did not start"; }
done
wait_nodes spu-a spu-b || { cat "$WORK/sc.log"; fail "setup: spu-a/spu-b did not register"; }
for _ in $(seq 1 120); do
  VIEW="$(views_of ev)"
  [ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] && break
  sleep 0.25
done
[ "$(printf '%s\n' "$VIEW" | grep -c 'leader=127\.0\.0\.1:')" -eq 2 ] ||
  { printf '%s\n' "$VIEW" >&2; cat "$WORK/sc.log" >&2; fail "setup: ev did not get two placed partitions"; }
for p in 0 1; do
  printf 'ev-%s-a\nev-%s-b\nev-%s-c\n' "$p" "$p" "$p" > "$WORK/in-$p.txt"
  "$EXE" produce --topic ev --partition "$p" --file "$WORK/in-$p.txt" \
    --remote "$(leader_of ev "$p")" > "$WORK/prod-$p.out" 2>&1 ||
    { cat "$WORK/prod-$p.out"; fail "setup: produce to ev[$p] failed"; }
  OUT="$(wait_offsets ev "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "setup: ev[$p] did not reach 3 3 (got $OUT)"; }
done

# ---- 1. preflight refuses without a replacement; drain a first -------------
if "$EXE" cluster retire --node "$A" --remote "$SC" > "$WORK/refuse-noreplica.out" 2>&1; then
  cat "$WORK/refuse-noreplica.out" >&2
  fail "1: retire accepted with only a/b as spus"
fi
grep -q "has no online spu to take its replica" "$WORK/refuse-noreplica.out" ||
  { cat "$WORK/refuse-noreplica.out" >&2; fail "1: the refusal did not name the missing replacement"; }
RETIRE_A0="$("$EXE" cluster retire --node "$A" --status --remote "$SC" 2>/dev/null || true)"
printf '%s\n' "$RETIRE_A0" | grep -q "active=false retired=false" ||
  { printf '%s\n' "$RETIRE_A0" >&2; fail "1: a refused retirement still marked the node"; }
"$EXE" spu --id spu-c --listen "$C" --data-dir "$WORK/c" --sc "$SC" \
  > "$WORK/c.log" 2>&1 & C_PID=$!; PIDS="$PIDS $C_PID"
wait_for "$WORK/c.log" "listening on" 150 ||
  { cat "$WORK/c.log"; fail "1: spu-c did not start"; }
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "1: spu-c did not register"; }
sleep 1
"$EXE" cluster drain --node "$A" --wait --remote "$SC" > "$WORK/drain.out" 2>&1 ||
  { cat "$WORK/drain.out"; tail -12 "$WORK/sc.log" >&2; fail "1: drain of a failed"; }
for p in 0 1; do
  L="$(leader_of ev "$p")"
  [ "$L" = "$B" ] ||
    { cat "$WORK/drain.out"; fail "1: ev[$p] is led by $L after draining a, expected $B"; }
  OUT="$(wait_offsets ev "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "1: ev[$p] offsets changed to $OUT during the drain"; }
done
VIEW="$(views_of ev)"
[ "$(count_node "$VIEW" "$A")" = "2" ] && [ "$(count_node "$VIEW" "$B")" = "2" ] &&
  [ "$(count_node "$VIEW" "$C")" = "0" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "1: draining a changed ev's replica sets"; }
pass "1. retire is refused with no replacement and marks nothing; after starting c, a drains cleanly and ev remains on a/b at 3 3"

# ---- 2. start retirement while the learner is stopped, then cancel it ------
kill -STOP "$C_PID"
"$EXE" cluster retire --node "$A" --remote "$SC" > "$WORK/retire-blocked.out" 2>&1 ||
  { cat "$WORK/retire-blocked.out"; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: retire start failed with the learner stopped"; }
grep -q "active=true retired=false replicas=2 led=0" "$WORK/retire-blocked.out" ||
  { cat "$WORK/retire-blocked.out" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: retire did not start with two replica slots to move"; }
PENDING_OK=0
for _ in $(seq 1 40); do
  RET="$("$EXE" cluster retire --node "$A" --status --remote "$SC" 2>/dev/null || true)"
  printf '%s\n' "$RET" | grep -q "pending=2" && { PENDING_OK=1; break; }
  sleep 0.1
done
[ "$PENDING_OK" = "1" ] ||
  { printf '%s\n' "$RET" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: the blocked retirement did not show two pending learner migrations"; }
"$EXE" cluster retire --node "$A" --cancel --remote "$SC" > "$WORK/cancel.out" 2>&1 ||
  { cat "$WORK/cancel.out"; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: retire --cancel failed"; }
grep -q "retirement cancelled for $A" "$WORK/cancel.out" ||
  { cat "$WORK/cancel.out" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: cancel was not confirmed"; }
grep -q "active=false retired=false replicas=2 led=0 pending=0" "$WORK/cancel.out" ||
  { cat "$WORK/cancel.out" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: cancel left retirement state behind"; }
grep -q "withdrew 2 retire-owned learner migration" "$WORK/sc.log" ||
  { tail -12 "$WORK/sc.log" >&2; kill -CONT "$C_PID" 2>/dev/null || true; fail "2: the control plane did not report withdrawing two retire-owned migrations"; }
kill -CONT "$C_PID"
wait_nodes spu-a spu-b spu-c || { cat "$WORK/sc.log"; fail "2: spu-c did not come back"; }
sleep 0.5
VIEW="$(views_of ev)"
[ "$(count_node "$VIEW" "$A")" = "2" ] && [ "$(count_node "$VIEW" "$B")" = "2" ] &&
  [ "$(count_node "$VIEW" "$C")" = "0" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "2: cancel did not leave ev's replica sets untouched"; }
for p in 0 1; do
  OUT="$(wait_offsets ev "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "2: ev[$p] offsets changed to $OUT after cancel"; }
done
pass "2. a blocked retirement starts two learner moves, --cancel withdraws them and leaves a's replicas and offsets 3 3 intact"

# ---- 3. the retirement completes and the node leaves new placement --------
"$EXE" cluster retire --node "$A" --wait --remote "$SC" > "$WORK/retire-a.out" 2>&1 ||
  { cat "$WORK/retire-a.out"; tail -16 "$WORK/sc.log" >&2; fail "3: retire --node a --wait did not complete"; }
grep -q "active=false retired=true replicas=0 led=0 pending=0" "$WORK/retire-a.out" ||
  { cat "$WORK/retire-a.out" >&2; fail "3: a is not reported fully retired"; }
grep -q "node $A retired: no replicas remain" "$WORK/sc.log" ||
  { tail -16 "$WORK/sc.log" >&2; fail "3: the control plane did not record the retirement"; }
VIEW="$(views_of ev)"
[ "$(count_node "$VIEW" "$A")" = "0" ] && [ "$(count_node "$VIEW" "$B")" = "2" ] &&
  [ "$(count_node "$VIEW" "$C")" = "2" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "3: ev was not evacuated from a onto b/c"; }
for p in 0 1; do
  [ "$(leader_of ev "$p")" = "$B" ] ||
    { fail "3: ev[$p] leader changed from b after a's retirement"; }
  OUT="$(wait_offsets ev "$p" "3 3")"
  [ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "3: ev[$p] offsets changed to $OUT after retirement"; }
  read_records ev "$p" "ev-$p-" 3 ||
    { fail "3: ev[$p] three records are not readable after retirement"; }
  printf 'ev-%s-d\n' "$p" > "$WORK/in-$p-more.txt"
  "$EXE" produce --topic ev --partition "$p" --file "$WORK/in-$p-more.txt" \
    --remote "$(leader_of ev "$p")" > "$WORK/prod-$p-more.out" 2>&1 ||
    { cat "$WORK/prod-$p-more.out"; fail "3: produce to ev[$p] after retirement failed"; }
  OUT="$(wait_offsets ev "$p" "4 4")"
  [ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "3: ev[$p] did not reach 4 4 after retirement (got $OUT)"; }
done
"$EXE" topic create --name post --partitions 1 --replication-factor 2 \
  --remote "$SC" > "$WORK/create-post.out" 2>&1 ||
  { cat "$WORK/create-post.out"; fail "3: post topic create failed"; }
for _ in $(seq 1 80); do
  VIEW_POST="$(views_of post)"
  [ -n "$VIEW_POST" ] && printf '%s\n' "$VIEW_POST" | grep -q 'leader=127\.0\.0\.1:' && break
  sleep 0.25
done
[ "$(count_node "$VIEW_POST" "$A")" = "0" ] &&
  [ "$(count_node "$VIEW_POST" "$B")" = "1" ] &&
  [ "$(count_node "$VIEW_POST" "$C")" = "1" ] ||
  { printf '%s\n' "$VIEW_POST" >&2; fail "3: a new topic was placed on retired node a"; }
for i in 1 2; do
  printf 'post-a\n' > "$WORK/post-$i.txt"
  "$EXE" produce --topic post --partition 0 --file "$WORK/post-$i.txt" \
    --remote "$(leader_of post 0)" > "$WORK/post-prod-$i.out" 2>&1 ||
    { cat "$WORK/post-prod-$i.out"; fail "3: produce to post failed"; }
done
OUT="$(wait_offsets post 0 "2 2")"
[ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "3: post did not reach 2 2 (got $OUT)"; }
pass "3. retire --node a --wait evacuated a to b/c with data and writes intact; a new topic avoids retired a"

# ---- 4. retire the leader b: handoff then copies move to d ----------------
"$EXE" spu --id spu-d --listen "$D" --data-dir "$WORK/d" --sc "$SC" \
  > "$WORK/d.log" 2>&1 & D_PID=$!; PIDS="$PIDS $D_PID"
wait_for "$WORK/d.log" "listening on" 150 ||
  { cat "$WORK/d.log"; fail "4: spu-d did not start"; }
wait_nodes spu-a spu-b spu-c spu-d || { cat "$WORK/sc.log"; fail "4: spu-d did not register"; }
sleep 1
"$EXE" cluster retire --node "$B" --wait --remote "$SC" > "$WORK/retire-b.out" 2>&1 ||
  { cat "$WORK/retire-b.out"; tail -20 "$WORK/sc.log" >&2; fail "4: retire --node b --wait did not complete"; }
grep -q "active=false retired=true replicas=0 led=0 pending=0" "$WORK/retire-b.out" ||
  { cat "$WORK/retire-b.out" >&2; fail "4: b is not reported fully retired"; }
grep -q "draining $B:" "$WORK/sc.log" ||
  { tail -20 "$WORK/sc.log" >&2; fail "4: retiring leader b did not use the drain handoff"; }
VIEW="$(views_of ev)"
[ "$(count_node "$VIEW" "$B")" = "0" ] && [ "$(count_node "$VIEW" "$C")" = "2" ] &&
  [ "$(count_node "$VIEW" "$D")" = "2" ] ||
  { printf '%s\n' "$VIEW" >&2; fail "4: ev was not evacuated from b onto c/d"; }
VIEW_POST="$(views_of post)"
[ "$(count_node "$VIEW_POST" "$B")" = "0" ] && [ "$(count_node "$VIEW_POST" "$C")" = "1" ] &&
  [ "$(count_node "$VIEW_POST" "$D")" = "1" ] ||
  { printf '%s\n' "$VIEW_POST" >&2; fail "4: post was not evacuated from b onto c/d"; }
for p in 0 1; do
  OUT="$(wait_offsets ev "$p" "4 4")"
  [ "$OUT" = "4 4" ] || { cat "$WORK/sc.log"; fail "4: ev[$p] offsets changed to $OUT after b's retirement"; }
  read_records ev "$p" "ev-$p-" 4 ||
    { fail "4: ev[$p] four records are not readable after b's retirement"; }
  printf 'ev-%s-e\n' "$p" > "$WORK/in-$p-final.txt"
  "$EXE" produce --topic ev --partition "$p" --file "$WORK/in-$p-final.txt" \
    --remote "$(leader_of ev "$p")" > "$WORK/prod-$p-final.out" 2>&1 ||
    { cat "$WORK/prod-$p-final.out"; fail "4: produce to ev[$p] on c/d failed"; }
  OUT="$(wait_offsets ev "$p" "5 5")"
  [ "$OUT" = "5 5" ] || { cat "$WORK/sc.log"; fail "4: ev[$p] did not reach 5 5 after b's retirement (got $OUT)"; }
  read_records ev "$p" "ev-$p-" 5 ||
    { fail "4: ev[$p] five records are not readable on the final replica set"; }
done
OUT="$(wait_offsets post 0 "2 2")"
[ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "4: post offsets changed to $OUT after b's retirement"; }
read_records post 0 "post-" 2 ||
  { fail "4: post records are not readable after b's retirement"; }
printf 'post-b\n' > "$WORK/post-3.txt"
"$EXE" produce --topic post --partition 0 --file "$WORK/post-3.txt" \
  --remote "$(leader_of post 0)" > "$WORK/post-prod-3.out" 2>&1 ||
  { cat "$WORK/post-prod-3.out"; fail "4: produce to post on c/d failed"; }
OUT="$(wait_offsets post 0 "3 3")"
[ "$OUT" = "3 3" ] || { cat "$WORK/sc.log"; fail "4: post did not reach 3 3 after b's retirement (got $OUT)"; }
if "$EXE" cluster retire --node "127.0.0.1:1" --remote "$SC" > "$WORK/unknown.out" 2>&1; then
  cat "$WORK/unknown.out" >&2
  fail "4: an unknown node was accepted for retirement"
fi
grep -q "is not known to this control plane" "$WORK/unknown.out" ||
  { cat "$WORK/unknown.out" >&2; fail "4: the unknown-node refusal was not by name"; }
if "$EXE" cluster retire --node "$C" --remote "$SC" > "$WORK/refuse-c.out" 2>&1; then
  cat "$WORK/refuse-c.out" >&2
  fail "4: retiring c was accepted although c/d are the only data nodes"
fi
grep -q "has no online spu to take its replica" "$WORK/refuse-c.out" ||
  { cat "$WORK/refuse-c.out" >&2; fail "4: the no-replacement refusal for c was not by name"; }
RET="$( "$EXE" cluster retire --node "$C" --status --remote "$SC" 2>/dev/null || true)"
printf '%s\n' "$RET" | grep -q "active=false retired=false" ||
  { printf '%s\n' "$RET" >&2; fail "4: a refused retirement of c still marked it"; }
pass "4. retiring leader b drained its leaders and evacuated ev/post to c/d with data and writes intact; unknown nodes and retiring c without a replacement are refused"

echo "E2E-P142-NODE-RETIRE: $PASS passed"
