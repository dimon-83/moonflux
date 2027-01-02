#!/bin/bash
# E2E-P231-EOS-TRANSACTIONAL-PIPELINE: C4 transactional pipeline closed loop.
#
# C4 is the opt-in narrow closure (`delivery.transactional: true`), not
# general EOS: a topic or group source -> row transforms (stateless or
# stateful) -> one internal topic sink, optional single-partition state topic.
# One input batch is one transaction: output, state/progress and (for a group
# source) the next offsets are decided together in the C2 coordinator and
# become visible together at the commit marker (C3 read_committed). The
# default at-least-once path and its semantics line are unchanged.
#
# The gate pins:
#
#   1. standalone pipeline: transactional plan/apply/run for a topic source,
#      one transaction per batch, read_committed output/state/progress, old
#      read unchanged, no-op re-run, appended input -> next transaction, a
#      stateful builtin operator, an mbel-record transform, and runtime
#      refusals (row engine only, --resume/state required, single-partition
#      source/sink/state).
#   2. local crash matrix: fault injection at after-output, after-state,
#      before-commit (open transaction hidden -> restart aborts it and
#      replays), after-commit (decision durable, no marker -> restart only
#      finishes markers, no reprocessing) and after-markers (already visible
#      -> restart is a no-op).
#   3. cluster + RF=2 group source: offsets are committed in the transaction
#      coordinator (owner=group, offsets in transactions.json; groups.json
#      keeps membership and an empty committed list), a second run on a fresh
#      local data dir resumes from the coordinator offset, a stateful group
#      source commits operator state in the same transaction.
#   4. cluster rebalance fence: a paused member (before-commit) is swept from
#      the group or overtaken by a joining member; its commit is refused with
#      ERR_GROUP (8) "generation moved", its data never becomes visible and no
#      offsets commit; a later member holds the partition and commits.
#   5. cluster crash recovery across SC restart and leader move: a committed
#      decision without a marker is finished on the new leaders (idempotent
#      markers, output once, state visible), and an open transaction is
#      aborted with abort markers before the next member processes the input.
#   6. contract guard: the legacy plan semantics line is byte-identical; a
#      transactional plan declares delivery=transactional and the opt-in
#      detail line; every unsupported shape is refused by name at parse time
#      with [unsupported-transactional] (and an unsupported spec is never
#      applied). C5a later opened multiple internal topic sinks and the
#      single-lane transactional graph (see e2e-p232): this guard now refuses
#      the remaining shapes (external sinks, duplicate sink topics, graph
#      dead-letter/lanes), while the C4 single-sink plan lines stay exact.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/txn_probe.py"
PROBE1="$ROOT/scripts/idempotent_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p231.XXXXXX)"
PASS=0
PIDS=""
SC_PID=""
SC=""
SC_PORT=""
PAUSED_PID=""
LEGACY_SEMANTICS='semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off'
TXN_SEMANTICS='semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off'

fail() { echo "E2E-P231-EOS-TRANSACTIONAL-PIPELINE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P231-EOS-TRANSACTIONAL-PIPELINE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# ---------------------------------------------------------------------------
# Bounded helpers. Every background child is in PIDS and reaped by cleanup;
# waits are bounded so a stuck process fails the gate instead of hanging it.
# ---------------------------------------------------------------------------
wait_log() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_exit() { # pid tenths
  local pid=$1 max=${2:-300} i=0 state=""
  while [ "$i" -lt "$max" ]; do
    state="$(ps -p "$pid" -o state= 2>/dev/null | tr -d ' \n' || true)"
    case "$state" in
      ""|Z*) return 0 ;;
    esac
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
run_bounded() { # out err tenths cmd...
  local out=$1 err=$2 max=$3; shift 3
  "$@" > "$out" 2> "$err" &
  local pid=$!
  PIDS="$PIDS $pid"
  if ! wait_exit "$pid" "$max"; then
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    return 124
  fi
  wait "$pid" 2>/dev/null
  return $?
}
parse_port() { grep -F "$2" "$1" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1; }
spu_addr() { grep -o '127\.0\.0\.1:[0-9]*' "$1" | head -1; }

start_sc() { # logfile port(0 = pick)
  "$EXE" sc --listen "127.0.0.1:$2" --data-dir "$WORK/sc" > "$1" 2>&1 &
  SC_PID=$!
  PIDS="$PIDS $SC_PID"
  wait_log "$1" "moonflux sc listening" 200 ||
    { cat "$1" >&2; fail "sc did not start"; }
  if [ "$2" = "0" ]; then
    SC_PORT="$(parse_port "$1" 'moonflux sc listening')"
  else
    SC_PORT="$2"
  fi
  SC="127.0.0.1:$SC_PORT"
}
stop_sc() {
  if [ -n "$SC_PID" ]; then
    kill -9 "$SC_PID" 2>/dev/null || true
    wait "$SC_PID" 2>/dev/null || true
    SC_PID=""
  fi
}
start_spu() { # id data-dir logfile
  "$EXE" spu --id "$1" --listen 127.0.0.1:0 --data-dir "$2" --sc "$SC" > "$3" 2>&1 &
  PIDS="$PIDS $!"
  wait_log "$3" "listening on" 200 ||
    { cat "$3" >&2; fail "spu $1 did not start"; }
}
wait_nodes() {
  for _ in $(seq 1 140); do
    local nodes
    nodes="$("$EXE" cluster nodes --remote "$SC" 2>/dev/null || true)"
    local ok=1
    for want in "$@"; do
      case "$nodes" in *"$want"*) ;; *) ok=0 ;; esac
    done
    [ "$ok" = "1" ] && return 0
    sleep 0.25
  done
  return 1
}
wait_leader_p() { # topic partition
  local out=""
  for _ in $(seq 1 140); do
    out="$("$EXE" cluster leader --topic "$1" --partition "$2" --remote "$SC" 2>/dev/null || true)"
    [ -n "$out" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}
wait_leader_is() { # topic expected [tries]
  local out=""
  for _ in $(seq 1 "${3:-100}"); do
    out="$("$EXE" cluster leader --topic "$1" --partition 0 --remote "$SC" 2>/dev/null || true)"
    [ "$out" = "$2" ] && return 0
    sleep 0.25
  done
  return 1
}
move_leader() { # topic to
  local out=""
  for _ in $(seq 1 24); do
    if out="$("$EXE" cluster move-leader --topic "$1" --partition 0 --to "$2" --wait --remote "$SC" 2>&1)"; then
      return 0
    fi
    sleep 0.5
  done
  printf '%s' "$out"
  return 1
}
group_line() { "$EXE" group list --remote "$SC" 2>/dev/null | awk -v g="$1" '$1 == g'; }
group_epoch() { group_line "$1" | sed -E 's/.*epoch=([0-9]+).*/\1/'; }
group_members() { group_line "$1" | sed -E 's/.*members=([0-9]+).*/\1/'; }

# ---------------------------------------------------------------------------
# JSON assertion helpers.
# ---------------------------------------------------------------------------
jbool() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print("true" if d.get(sys.argv[2]) is True else "false")' "$1" "$2"; }
jnum() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
jstr() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],""))' "$1" "$2"; }
jlen() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(len(d.get(sys.argv[2], [])))' "$1" "$2"; }
jplen() { python3 -c '
import json,sys
cur=json.loads(sys.argv[1])
for key in sys.argv[2].split("."):
    cur = cur[int(key)] if isinstance(cur, list) else cur.get(key)
print(len(cur) if isinstance(cur, list) else 0)
' "$1" "$2"; }
jpath() { python3 -c '
import json,sys
cur=json.loads(sys.argv[1])
for key in sys.argv[2].split("."):
    cur = cur[int(key)] if isinstance(cur, list) else cur.get(key)
print("" if cur is None else cur)
' "$1" "$2"; }
probe_offsets() { python3 "$PROBE" offsets "$SC" --group "$1"; }
probe_list() { # owner [state]
  if [ $# -ge 2 ]; then
    python3 "$PROBE" list "$SC" --owner "$1" --state "$2"
  else
    python3 "$PROBE" list "$SC" --owner "$1"
  fi
}

# Coordinator transactions.json helpers (the SC or local data dir is the
# coordinator's truth; the probe reads the same file over the wire).
txn_count() { python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1])).get("transactions", [])))' "$1"; }
txn_states() { python3 -c 'import json,sys; print(",".join(t.get("state","") for t in json.load(open(sys.argv[1])).get("transactions", [])))' "$1"; }
txn_field() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(str(d["transactions"][int(sys.argv[2])].get(sys.argv[3], "")))' "$1" "$2" "$3"; }
txn_parts() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(",".join("%s:%s" % (p.get("topic"),p.get("partition")) for p in d["transactions"][int(sys.argv[2])].get("partitions",[])))' "$1" "$2"; }
txn_committed_offsets() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); g=sys.argv[2] if len(sys.argv)>2 else ""; print(",".join("%s:%s:%s:%s" % (o.get("group"),o.get("topic"),o.get("partition"),o.get("offset")) for t in d.get("transactions",[]) if t.get("state")=="committed" for o in t.get("offsets",[]) if not g or o.get("group")==g))' "$1" "${2:-}"; }
group_committed_count() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(sum(len(g.get("committed",[])) for g in d.get("groups",[])))' "$1"; }

# Local data-dir reads/writes.
produce_local() { # data-dir topic file [extra flags...]
  local d=$1 topic=$2 file=$3; shift 3
  if ! "$EXE" produce --topic "$topic" --file "$file" --data-dir "$d" "$@" > "$WORK/.produce.out" 2>&1; then
    cat "$WORK/.produce.out" >&2; fail "local produce $topic failed"
  fi
}
# Local `produce` writes partition 0 only; a temporary standalone serve on the
# same data dir is the surface that creates several disk partitions honestly
# (the P22 auto-create shape), so the multi-partition refusals below are
# checked against real topics, not hand-made directories.
produce_partitions_local() { # data-dir topic file count
  local d=$1 topic=$2 file=$3 n=$4
  "$EXE" serve --listen 127.0.0.1:0 --data-dir "$d" > "$WORK/.serve-mp.log" 2>&1 &
  local pid=$!
  PIDS="$PIDS $pid"
  wait_log "$WORK/.serve-mp.log" "moonflux serve listening" 200 ||
    { cat "$WORK/.serve-mp.log" >&2; fail "temporary serve for $topic did not start"; }
  local addr
  addr="127.0.0.1:$(parse_port "$WORK/.serve-mp.log" 'moonflux serve listening')"
  for part in $(seq 0 $((n - 1))); do
    if ! "$EXE" produce --topic "$topic" --file "$file" --partition "$part" --remote "$addr" > "$WORK/.mp.out" 2>&1; then
      cat "$WORK/.mp.out" >&2; fail "produce to $topic[$part] via temporary serve failed"
    fi
  done
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
local_vals() { # data-dir topic [flags...] -> comma-joined values
  local d=$1 t=$2; shift 2
  if ! "$EXE" consume --topic "$t" --partition 0 --data-dir "$d" "$@" > "$WORK/.local.out" 2> "$WORK/.local.err"; then
    cat "$WORK/.local.err" >&2; fail "local consume $t failed"
  fi
  cut -f4 "$WORK/.local.out" | paste -sd, -
}
local_kv() { # data-dir topic key [flags...] -> comma-joined values for that key
  local d=$1 t=$2 k=$3; shift 3
  if ! "$EXE" consume --topic "$t" --partition 0 --data-dir "$d" "$@" > "$WORK/.local.out" 2> "$WORK/.local.err"; then
    cat "$WORK/.local.err" >&2; fail "local consume $t failed"
  fi
  awk -F'\t' -v key="$k" '$3 == key { print $4 }' "$WORK/.local.out" | paste -sd, -
}
# Cluster data-dir reads (leader address).
cluster_vals() { # leader topic [flags...]
  local remote=$1 t=$2; shift 2
  if ! "$EXE" consume --topic "$t" --partition 0 --from 0 --remote "$remote" "$@" > "$WORK/.cluster.out" 2> "$WORK/.cluster.err"; then
    cat "$WORK/.cluster.err" >&2; fail "cluster consume $t failed"
  fi
  cut -f4 "$WORK/.cluster.out" | paste -sd, -
}
cluster_kv() { # leader topic key [flags...]
  local remote=$1 t=$2 k=$3; shift 3
  if ! "$EXE" consume --topic "$t" --partition 0 --from 0 --remote "$remote" "$@" > "$WORK/.cluster.out" 2> "$WORK/.cluster.err"; then
    cat "$WORK/.cluster.err" >&2; fail "cluster consume $t failed"
  fi
  awk -F'\t' -v key="$k" '$3 == key { print $4 }' "$WORK/.cluster.out" | paste -sd, -
}
wait_cluster_vals() { # remote topic expected tries
  local remote=$1 t=$2 want=$3 tries=${4:-120} out=""
  for _ in $(seq 1 "$tries"); do
    out="$("$EXE" consume --topic "$t" --partition 0 --from 0 --remote "$remote" 2>/dev/null | cut -f4 | paste -sd, -)"
    [ "$out" = "$want" ] && return 0
    sleep 0.25
  done
  return 1
}

# Spec writers. The name/topics are positional so every leg's JSON is built
# from the same shape the parser accepts (no hand-typed JSON drift).
write_topic_spec() { # path name source sink state-or-empty
  python3 - "$1" "$2" "$3" "$4" "$5" <<'PY'
import json, sys
path, name, src, sink, state = sys.argv[1:6]
spec = {
    "source": {"type": "topic", "name": src, "from": "beginning"},
    "topic": {"name": src},
    "transforms": [],
    "sink": {"type": "topic", "name": sink},
    "delivery": {"transactional": True},
}
if state:
    spec["state"] = {"topic": state}
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": name}, "spec": spec}
json.dump(doc, open(path, "w"))
PY
}
write_group_spec() { # path name source group sink state-or-empty transforms-json
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" "$7" <<'PY'
import json, sys
path, name, src, grp, sink, state, transforms = sys.argv[1:8]
spec = {
    "source": {"type": "group", "name": src, "group": grp},
    "topic": {"name": src},
    "transforms": json.loads(transforms),
    "sink": {"type": "topic", "name": sink},
    "delivery": {"transactional": True},
}
if state:
    spec["state"] = {"topic": state}
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": name}, "spec": spec}
json.dump(doc, open(path, "w"))
PY
}

# Crash injection: start a run with MOONFLUX_TXN_FAULT, wait for the announced
# fault point on stderr, then SIGKILL it exactly there.
crash_run() { # spec data-dir point out err [extra pipeline-run args...]
  local spec=$1 d=$2 point=$3 out=$4 err=$5; shift 5
  MOONFLUX_TXN_FAULT="$point" "$EXE" pipeline run --spec "$spec" --data-dir "$d" "$@" > "$out" 2> "$err" &
  local pid=$!
  PIDS="$PIDS $pid"
  if ! wait_log "$err" "txn-fault: $point" 200; then
    cat "$err" >&2
    fail "$(basename "$spec"): fault point $point did not fire"
  fi
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
start_paused_run() { # spec data-dir point out err [extra pipeline-run args...]
  local spec=$1 d=$2 point=$3 out=$4 err=$5; shift 5
  MOONFLUX_TXN_FAULT="$point" "$EXE" pipeline run --spec "$spec" --data-dir "$d" "$@" > "$out" 2> "$err" &
  PAUSED_PID=$!
  PIDS="$PIDS $PAUSED_PID"
  if ! wait_log "$err" "txn-fault: $point" 200; then
    cat "$err" >&2
    fail "$(basename "$spec"): fault point $point did not fire"
  fi
}

# =========================================================================
# Leg 1: standalone transactional pipeline closed loop (topic source)
# =========================================================================
D1="$WORK/p1/data"
mkdir -p "$D1"
printf 'a\nb\nc\n' > "$WORK/p1/in1.txt"
produce_local "$D1" src "$WORK/p1/in1.txt"
write_topic_spec "$WORK/p1/spec.json" txn-topic src out st

"$EXE" pipeline plan -f "$WORK/p1/spec.json" --data-dir "$D1" > "$WORK/p1/plan.out" 2>&1 ||
  { cat "$WORK/p1/plan.out" >&2; fail "1: transactional plan failed"; }
grep -qxF "$TXN_SEMANTICS" "$WORK/p1/plan.out" ||
  fail "1: transactional semantics line missing or changed: $(grep '^semantics:' "$WORK/p1/plan.out" || true)"
grep -qxF "transactional: opt-in; source=topic:src (resume progress in the state topic); sink=topic:out; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction" "$WORK/p1/plan.out" ||
  fail "1: transactional plan detail line missing or changed: $(grep '^transactional:' "$WORK/p1/plan.out" || true)"
if grep -q '^semantics: delivery=at-least-once' "$WORK/p1/plan.out"; then
  fail "1: transactional plan also printed the at-least-once semantics line"
fi

"$EXE" pipeline apply -f "$WORK/p1/spec.json" --data-dir "$D1" > "$WORK/p1/apply.out" 2>&1 ||
  { cat "$WORK/p1/apply.out" >&2; fail "1: transactional apply failed"; }
grep -qF "added task txn-topic:" "$WORK/p1/apply.out" ||
  fail "1: apply did not add the transactional task: $(cat "$WORK/p1/apply.out")"
grep -qF '"transactional": true' "$D1/topology.json" ||
  fail "1: applied topology did not record transactional:true"

run_bounded "$WORK/p1/run1.out" "$WORK/p1/run1.err" 300 "$EXE" pipeline run --name txn-topic \
  --data-dir "$D1" --resume --drain
R1=$?
[ "$R1" = "0" ] || { cat "$WORK/p1/run1.err" >&2; fail "1: transactional run failed (rc=$R1)"; }
[ "$(local_vals "$D1" out --read-committed)" = "a,b,c" ] ||
  fail "1: read_committed output was '$(local_vals "$D1" out --read-committed)', want a,b,c"
[ "$(local_vals "$D1" out)" = "a,b,c" ] ||
  fail "1: old uncommitted read changed: '$(local_vals "$D1" out)'"
[ "$(local_vals "$D1" st --read-committed)" = "3" ] ||
  fail "1: state progress was '$(local_vals "$D1" st --read-committed)', want 3"
[ "$(local_kv "$D1" st __moonflux_progress__ --read-committed)" = "3" ] ||
  fail "1: progress state key was '$(local_kv "$D1" st __moonflux_progress__ --read-committed)', want 3"
TXN1="$D1/transactions.json"
[ "$(txn_count "$TXN1")" = "1" ] || fail "1: expected 1 transaction, got $(txn_count "$TXN1")"
[ "$(txn_states "$TXN1")" = "committed" ] || fail "1: transaction state was '$(txn_states "$TXN1")'"
[ "$(txn_field "$TXN1" 0 txn_id)" = "1" ] || fail "1: txn_id was '$(txn_field "$TXN1" 0 txn_id)'"
[ "$(txn_field "$TXN1" 0 owner)" = "pipeline:txn-topic" ] ||
  fail "1: txn owner was '$(txn_field "$TXN1" 0 owner)'"
[ "$(txn_field "$TXN1" 0 group)" = "" ] || fail "1: topic-source txn carried a group"
[ "$(txn_parts "$TXN1" 0)" = "out:0,st:0" ] ||
  fail "1: participants were '$(txn_parts "$TXN1" 0)', want out:0,st:0"
[ "$(txn_committed_offsets "$TXN1")" = "" ] || fail "1: topic-source txn carried group offsets"
pass "1. topic source: plan/apply/run commit one transaction; output, state and progress visible at read_committed; old read unchanged"

# A re-run with no new input commits nothing and processes nothing.
run_bounded "$WORK/p1/run2.out" "$WORK/p1/run2.err" 300 "$EXE" pipeline run --name txn-topic \
  --data-dir "$D1" --resume --drain
R2=$?
[ "$R2" = "0" ] || { cat "$WORK/p1/run2.err" >&2; fail "1: no-op rerun failed (rc=$R2)"; }
[ "$(txn_count "$TXN1")" = "1" ] || fail "1: no-op rerun created a transaction ($(txn_count "$TXN1"))"
[ "$(local_vals "$D1" out --read-committed)" = "a,b,c" ] || fail "1: no-op rerun changed output"

# Appended input becomes the next transaction; the old view stays consistent.
printf 'd\ne\n' > "$WORK/p1/in2.txt"
produce_local "$D1" src "$WORK/p1/in2.txt"
run_bounded "$WORK/p1/run3.out" "$WORK/p1/run3.err" 300 "$EXE" pipeline run --name txn-topic \
  --data-dir "$D1" --resume --drain
R3=$?
[ "$R3" = "0" ] || { cat "$WORK/p1/run3.err" >&2; fail "1: third run failed (rc=$R3)"; }
[ "$(txn_count "$TXN1")" = "2" ] || fail "1: appended input did not create a second transaction ($(txn_count "$TXN1"))"
[ "$(txn_states "$TXN1")" = "committed,committed" ] || fail "1: txn states were '$(txn_states "$TXN1")'"
[ "$(txn_field "$TXN1" 1 txn_id)" = "2" ] || fail "1: second txn_id was '$(txn_field "$TXN1" 1 txn_id)'"
[ "$(txn_field "$TXN1" 1 owner)" = "pipeline:txn-topic" ] || fail "1: second txn owner wrong"
[ "$(txn_parts "$TXN1" 1)" = "out:0,st:0" ] || fail "1: second txn participants wrong: $(txn_parts "$TXN1" 1)"
[ "$(local_vals "$D1" out --read-committed)" = "a,b,c,d,e" ] ||
  fail "1: read_committed after append was '$(local_vals "$D1" out --read-committed)'"
[ "$(local_vals "$D1" out)" = "a,b,c,d,e" ] || fail "1: old read after append was '$(local_vals "$D1" out)'"
[ "$(local_vals "$D1" st --read-committed)" = "3,5" ] ||
  fail "1: progress after append was '$(local_vals "$D1" st --read-committed)', want 3,5"
[ "$(local_kv "$D1" st __moonflux_progress__ --read-committed)" = "3,5" ] ||
  fail "1: progress state history was '$(local_kv "$D1" st __moonflux_progress__ --read-committed)', want 3,5"
pass "1b. topic source: no-op rerun commits nothing; appended input is the next transaction and advances progress to 5"

# Stateful builtin operator: its state row and the progress marker are committed
# in the same transaction as the output.
D1S="$WORK/p1/state-data"
mkdir -p "$D1S"
printf 'a\nb\n' > "$WORK/p1/state-in.txt"
produce_local "$D1S" src "$WORK/p1/state-in.txt" --key k
python3 - "$WORK/p1/stateful.json" <<'PY'
import json, sys
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": "txn-stateful"},
       "spec": {
           "source": {"type": "topic", "name": "src", "from": "beginning"},
           "topic": {"name": "src"},
           "transforms": [{"type": "builtin", "operator": "std.counter@1.0.0"}],
           "state": {"topic": "st"},
           "sink": {"type": "topic", "name": "out"},
           "delivery": {"transactional": True},
       }}
json.dump(doc, open(sys.argv[1], "w"))
PY
run_bounded "$WORK/p1/s1.out" "$WORK/p1/s1.err" 300 "$EXE" pipeline run --spec "$WORK/p1/stateful.json" \
  --data-dir "$D1S" --resume --drain
RS=$?
[ "$RS" = "0" ] || { cat "$WORK/p1/s1.err" >&2; fail "1: stateful transactional run failed (rc=$RS)"; }
[ "$(local_vals "$D1S" out --read-committed)" = "1,2" ] ||
  fail "1: stateful output was '$(local_vals "$D1S" out --read-committed)', want 1,2"
[ "$(local_kv "$D1S" st '__moonflux_op__/txn-stateful/0/k' --read-committed)" = "2" ] ||
  fail "1: operator state row was '$(local_kv "$D1S" st '__moonflux_op__/txn-stateful/0/k' --read-committed)', want 2"
[ "$(local_kv "$D1S" st __moonflux_progress__ --read-committed)" = "2" ] ||
  fail "1: stateful progress was '$(local_kv "$D1S" st __moonflux_progress__ --read-committed)', want 2"
[ "$(txn_parts "$D1S/transactions.json" 0)" = "out:0,st:0" ] ||
  fail "1: stateful participants were '$(txn_parts "$D1S/transactions.json" 0)'"
pass "1c. stateful builtin operator: output, operator state row and progress commit in one transaction"

# mbel-record transforms ride the same row chain inside the transaction.
D1M="$WORK/p1/mbel-data"
mkdir -p "$D1M"
printf '{"v":"a"}\n{"v":"b"}\n' > "$WORK/p1/mbel-in.txt"
produce_local "$D1M" src "$WORK/p1/mbel-in.txt"
python3 - "$WORK/p1/mbel.json" <<'SPEC'
import json, sys
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": "txn-mbel"},
       "spec": {
           "source": {"type": "topic", "name": "src", "from": "beginning"},
           "topic": {"name": "src"},
           "transforms": [{"type": "mbel-record", "project": {"x": "payload.v"}}],
           "state": {"topic": "st"},
           "sink": {"type": "topic", "name": "out"},
           "delivery": {"transactional": True},
       }}
json.dump(doc, open(sys.argv[1], "w"))
SPEC
run_bounded "$WORK/p1/m1.out" "$WORK/p1/m1.err" 300 "$EXE" pipeline run --spec "$WORK/p1/mbel.json" \
  --data-dir "$D1M" --resume --drain
RM=$?
[ "$RM" = "0" ] || { cat "$WORK/p1/m1.err" >&2; fail "1: mbel-record transactional run failed (rc=$RM)"; }
[ "$(local_vals "$D1M" out --read-committed)" = '{"x":"a"},{"x":"b"}' ] ||
  fail "1: mbel-record output was '$(local_vals "$D1M" out --read-committed)'"
[ "$(local_vals "$D1M" out)" = '{"x":"a"},{"x":"b"}' ] || fail "1: old read of mbel-record output changed"
[ "$(local_vals "$D1M" st --read-committed)" = "2" ] ||
  fail "1: mbel-record progress was '$(local_vals "$D1M" st --read-committed)', want 2"
[ "$(txn_parts "$D1M/transactions.json" 0)" = "out:0,st:0" ] ||
  fail "1: mbel-record participants were '$(txn_parts "$D1M/transactions.json" 0)'"
pass "1e. mbel-record transform in the transactional row chain: projected output and progress commit together"

# Runtime refusals: row engine only, --resume + state required, single partition.
expect_run_refusal() { # label spec data-dir needle args...
  local label=$1 spec=$2 d=$3 needle=$4; shift 4
  if "$EXE" pipeline run --spec "$spec" --data-dir "$d" "$@" > "$WORK/.refuse.out" 2>&1; then
    fail "$label: run succeeded; expected refusal naming '$needle'"
  fi
  grep -qF -- "$needle" "$WORK/.refuse.out" ||
    fail "$label: refusal did not mention '$needle': $(cat "$WORK/.refuse.out")"
}
expect_run_refusal "1: --engine columnar" "$WORK/p1/spec.json" "$D1" \
  "transactional mode uses the row engine; --engine columnar is refused" \
  --resume --drain --engine columnar
expect_run_refusal "1: missing --resume" "$WORK/p1/spec.json" "$D1" \
  "transactional topic source needs --resume" --drain
write_topic_spec "$WORK/p1/nostate.json" txn-nostate src out ""
expect_run_refusal "1: missing state topic" "$WORK/p1/nostate.json" "$D1" \
  "--resume needs a state topic" --resume --drain

# multi-partition source
DMP="$WORK/p1/mp-src"
mkdir -p "$DMP"
printf 'x\n' > "$WORK/p1/mp-in.txt"
produce_partitions_local "$DMP" src2p "$WORK/p1/mp-in.txt" 2
write_topic_spec "$WORK/p1/mp-src.json" txn-mp-src src2p out st
expect_run_refusal "1: multi-partition source" "$WORK/p1/mp-src.json" "$DMP" \
  "transactional mode requires a single-partition source topic; src2p has 2 partition(s)" \
  --resume --drain

# multi-partition sink
DMPS="$WORK/p1/mp-sink"
mkdir -p "$DMPS"
produce_local "$DMPS" src "$WORK/p1/mp-in.txt"
produce_partitions_local "$DMPS" out2 "$WORK/p1/mp-in.txt" 2
write_topic_spec "$WORK/p1/mp-sink.json" txn-mp-sink src out2 st
expect_run_refusal "1: multi-partition sink" "$WORK/p1/mp-sink.json" "$DMPS" \
  "transactional mode requires a single-partition internal sink topic; out2 has 2 partition(s)" \
  --resume --drain

# multi-partition state
DMPT="$WORK/p1/mp-state"
mkdir -p "$DMPT"
produce_local "$DMPT" src "$WORK/p1/mp-in.txt"
produce_partitions_local "$DMPT" st2 "$WORK/p1/mp-in.txt" 2
write_topic_spec "$WORK/p1/mp-state.json" txn-mp-state src out st2
expect_run_refusal "1: multi-partition state" "$WORK/p1/mp-state.json" "$DMPT" \
  "transactional mode requires a single-partition state topic; st2 has 2 partition(s)" \
  --resume --drain
pass "1d. runtime refusals: row engine only, topic source needs --resume+state, single-partition source/sink/state"

# =========================================================================
# Leg 2: local crash matrix (fresh data dir per fault point)
# =========================================================================
for point in after-output after-state before-commit after-commit after-markers; do
  D="$WORK/p2/$point"
  mkdir -p "$D"
  printf 'a\nb\nc\n' > "$WORK/p2/in-$point.txt"
  produce_local "$D" src "$WORK/p2/in-$point.txt"
  NAME="txn-crash-$point"
  write_topic_spec "$WORK/p2/$point.json" "$NAME" src out st
  crash_run "$WORK/p2/$point.json" "$D" "$point" "$WORK/p2/$point.out" "$WORK/p2/$point.err" --resume --drain
  T="$D/transactions.json"

  case "$point" in
    after-output|after-state|before-commit)
      [ -z "$(local_vals "$D" out --read-committed)" ] ||
        fail "2: $point: open transaction data was visible at read_committed"
      [ "$(local_vals "$D" out)" = "a,b,c" ] || fail "2: $point: old read lost the pre-commit data"
      [ -z "$(local_vals "$D" st --read-committed)" ] ||
        fail "2: $point: state/progress was visible before the commit decision"
      [ "$(txn_count "$T")" = "1" ] || fail "2: $point: expected 1 open txn, got $(txn_count "$T")"
      [ "$(txn_states "$T")" = "open" ] || fail "2: $point: state was '$(txn_states "$T")', want open"
      [ "$(txn_field "$T" 0 owner)" = "pipeline:$NAME" ] ||
        fail "2: $point: owner was '$(txn_field "$T" 0 owner)'"
      run_bounded "$WORK/p2/$point.r2.out" "$WORK/p2/$point.r2.err" 300 "$EXE" pipeline run \
        --spec "$WORK/p2/$point.json" --data-dir "$D" --resume --drain
      RR=$?
      [ "$RR" = "0" ] || { cat "$WORK/p2/$point.r2.err" >&2; fail "2: $point: recovery run failed (rc=$RR)"; }
      [ "$(local_vals "$D" out --read-committed)" = "a,b,c" ] ||
        fail "2: $point: recovered read_committed was '$(local_vals "$D" out --read-committed)'"
      [ "$(local_vals "$D" out)" = "a,b,c,a,b,c" ] ||
        fail "2: $point: old read after replay was '$(local_vals "$D" out)', want a,b,c,a,b,c"
      [ "$(local_vals "$D" st --read-committed)" = "3" ] ||
        fail "2: $point: progress after replay was '$(local_vals "$D" st --read-committed)', want 3"
      [ "$(txn_count "$T")" = "2" ] || fail "2: $point: expected 2 txns after recovery, got $(txn_count "$T")"
      [ "$(txn_states "$T")" = "aborted,committed" ] ||
        fail "2: $point: states after recovery were '$(txn_states "$T")', want aborted,committed"
      [ "$(txn_field "$T" 0 owner)" = "pipeline:$NAME" ] || fail "2: $point: aborted owner wrong"
      [ "$(txn_field "$T" 1 owner)" = "pipeline:$NAME" ] || fail "2: $point: committed owner wrong"
      ;;
    after-commit)
      [ -z "$(local_vals "$D" out --read-committed)" ] ||
        fail "2: after-commit: data without a commit marker was visible at read_committed"
      [ "$(local_vals "$D" out)" = "a,b,c" ] || fail "2: after-commit: old read lost the committed data"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: after-commit: decision was '$(txn_states "$T")', want committed"
      [ "$(txn_count "$T")" = "1" ] || fail "2: after-commit: expected 1 txn, got $(txn_count "$T")"
      run_bounded "$WORK/p2/$point.r2.out" "$WORK/p2/$point.r2.err" 300 "$EXE" pipeline run \
        --spec "$WORK/p2/$point.json" --data-dir "$D" --resume --drain
      RR=$?
      [ "$RR" = "0" ] || { cat "$WORK/p2/$point.r2.err" >&2; fail "2: after-commit: recovery run failed (rc=$RR)"; }
      [ "$(local_vals "$D" out --read-committed)" = "a,b,c" ] ||
        fail "2: after-commit: marker completion did not expose the batch: '$(local_vals "$D" out --read-committed)'"
      [ "$(local_vals "$D" out)" = "a,b,c" ] ||
        fail "2: after-commit: restart reprocessed the batch: old read '$(local_vals "$D" out)'"
      [ "$(local_vals "$D" st --read-committed)" = "3" ] ||
        fail "2: after-commit: recovered progress was '$(local_vals "$D" st --read-committed)', want 3"
      [ "$(txn_count "$T")" = "1" ] || fail "2: after-commit: restart created a transaction ($(txn_count "$T"))"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: after-commit: states changed to '$(txn_states "$T")'"
      ;;
    after-markers)
      [ "$(local_vals "$D" out --read-committed)" = "a,b,c" ] ||
        fail "2: after-markers: committed batch was not visible: '$(local_vals "$D" out --read-committed)'"
      [ "$(local_vals "$D" out)" = "a,b,c" ] || fail "2: after-markers: old read changed"
      [ "$(local_vals "$D" st --read-committed)" = "3" ] ||
        fail "2: after-markers: progress was '$(local_vals "$D" st --read-committed)', want 3"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: after-markers: state was '$(txn_states "$T")'"
      run_bounded "$WORK/p2/$point.r2.out" "$WORK/p2/$point.r2.err" 300 "$EXE" pipeline run \
        --spec "$WORK/p2/$point.json" --data-dir "$D" --resume --drain
      RR=$?
      [ "$RR" = "0" ] || { cat "$WORK/p2/$point.r2.err" >&2; fail "2: after-markers: recovery run failed (rc=$RR)"; }
      [ "$(local_vals "$D" out --read-committed)" = "a,b,c" ] ||
        fail "2: after-markers: output after restart was '$(local_vals "$D" out --read-committed)'"
      [ "$(local_vals "$D" out)" = "a,b,c" ] ||
        fail "2: after-markers: restart reprocessed an already-visible batch: '$(local_vals "$D" out)'"
      [ "$(local_vals "$D" st --read-committed)" = "3" ] ||
        fail "2: after-markers: progress after restart was '$(local_vals "$D" st --read-committed)'"
      [ "$(txn_count "$T")" = "1" ] || fail "2: after-markers: restart created a transaction ($(txn_count "$T"))"
      ;;
  esac
done
pass "2. local crash matrix: pre-commit faults abort on recovery and replay once; after-commit only completes markers; after-markers restart is a no-op"

# =========================================================================
# Leg 3: cluster + RF=2 group source (T1 offsets in the coordinator)
# =========================================================================
mkdir -p "$WORK/sc" "$WORK/spu-a" "$WORK/spu-b"
start_sc "$WORK/sc.log" 0 || fail "3: sc did not start"
start_spu spu-c4-a "$WORK/spu-a" "$WORK/spu-a.log"
start_spu spu-c4-b "$WORK/spu-b" "$WORK/spu-b.log"
wait_nodes spu-c4-a spu-c4-b || { cat "$WORK/sc.log" >&2; fail "3: spus did not register"; }
A_ADDR="$(spu_addr "$WORK/spu-a.log")"
B_ADDR="$(spu_addr "$WORK/spu-b.log")"
[ -n "$A_ADDR" ] && [ -n "$B_ADDR" ] || fail "3: could not parse spu addresses"
for t in gsrc gout gst csrc cout cst hsrc hout hst isrc iout ist g3src g3out g3st; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 2 --remote "$SC" > "$WORK/create-$t.out" 2>&1 ||
    { cat "$WORK/create-$t.out" >&2; fail "3: topic create $t failed"; }
done
GSRC_L="$(wait_leader_p gsrc 0)" || { cat "$WORK/sc.log" >&2; fail "3: gsrc has no leader"; }
GOUT_L="$(wait_leader_p gout 0)" || fail "3: gout has no leader"
GST_L="$(wait_leader_p gst 0)" || fail "3: gst has no leader"
# C4 capability bit 3 (8) joins bits 0-2 on both the coordinator and a node.
SC_HELLO="$(python3 "$PROBE" hello "$SC")" || fail "3: sc hello failed"
[ "$(jbool "$SC_HELLO" ok)" = "true" ] || fail "3: sc hello not ok: $SC_HELLO"
[ $(( $(jnum "$SC_HELLO" caps) & 15 )) -eq 15 ] ||
  fail "3: sc did not advertise bits 0-3 (caps=15): $SC_HELLO"
NODE_HELLO="$(python3 "$PROBE" hello "$GSRC_L")" || fail "3: node hello failed"
[ "$(jbool "$NODE_HELLO" ok)" = "true" ] || fail "3: node hello not ok: $NODE_HELLO"
[ $(( $(jnum "$NODE_HELLO" caps) & 15 )) -eq 15 ] ||
  fail "3: data node did not advertise bits 0-3 (caps=15): $NODE_HELLO"
mkdir -p "$WORK/p3/runner-a" "$WORK/p3/runner-b"
printf 'x\ny\n' > "$WORK/p3/in1.txt"
"$EXE" produce --topic gsrc --file "$WORK/p3/in1.txt" --remote "$GSRC_L" > "$WORK/p3/produce1.out" 2>&1 ||
  { cat "$WORK/p3/produce1.out" >&2; fail "3: produce to gsrc failed"; }
write_group_spec "$WORK/p3/spec.json" txn-cluster-group gsrc g1 gout gst "[]"

run_bounded "$WORK/p3/r1.out" "$WORK/p3/r1.err" 300 "$EXE" pipeline run --spec "$WORK/p3/spec.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p3/runner-a" --drain
G1=$?
[ "$G1" = "0" ] || { cat "$WORK/p3/r1.err" >&2; fail "3: first group run failed (rc=$G1)"; }
[ "$(cluster_vals "$GOUT_L" gout --read-committed)" = "x,y" ] ||
  fail "3: read_committed gout was '$(cluster_vals "$GOUT_L" gout --read-committed)', want x,y"
[ "$(cluster_vals "$GOUT_L" gout)" = "x,y" ] || fail "3: old read gout was '$(cluster_vals "$GOUT_L" gout)'"
PL1="$(probe_list pipeline:txn-cluster-group)" || fail "3: probe list failed"
[ "$(jbool "$PL1" ok)" = "true" ] || fail "3: probe list not ok: $PL1"
[ "$(jlen "$PL1" transactions)" = "1" ] || fail "3: expected 1 owner txn, got $PL1"
[ "$(jpath "$PL1" transactions.0.state)" = "committed" ] || fail "3: txn state wrong: $PL1"
[ "$(jpath "$PL1" transactions.0.owner)" = "pipeline:txn-cluster-group" ] || fail "3: owner wrong: $PL1"
[ "$(jpath "$PL1" transactions.0.group)" = "g1" ] || fail "3: group on txn wrong: $PL1"
[ "$(jplen "$PL1" transactions.0.partitions)" = "1" ] || fail "3: stateless group txn participants wrong: $PL1"
[ "$(jpath "$PL1" transactions.0.partitions.0.topic)" = "gout" ] || fail "3: participant topic wrong: $PL1"
[ "$(jpath "$PL1" transactions.0.partitions.0.partition)" = "0" ] || fail "3: participant partition wrong: $PL1"
[ "$(jplen "$PL1" transactions.0.offsets)" = "1" ] || fail "3: txn offsets missing: $PL1"
[ "$(jpath "$PL1" transactions.0.offsets.0.group)" = "g1" ] || fail "3: offset group wrong: $PL1"
[ "$(jpath "$PL1" transactions.0.offsets.0.topic)" = "gsrc" ] || fail "3: offset topic wrong: $PL1"
[ "$(jpath "$PL1" transactions.0.offsets.0.offset)" = "2" ] || fail "3: offset was not 2: $PL1"
OF1="$(probe_offsets g1)" || fail "3: probe offsets failed"
[ "$(jbool "$OF1" ok)" = "true" ] || fail "3: probe offsets not ok: $OF1"
[ "$(jlen "$OF1" offsets)" = "1" ] || fail "3: probe offsets count wrong: $OF1"
[ "$(jpath "$OF1" offsets.0.topic)" = "gsrc" ] || fail "3: probe offset topic wrong: $OF1"
[ "$(jpath "$OF1" offsets.0.offset)" = "2" ] || fail "3: probe offset wrong: $OF1"
[ "$(txn_committed_offsets "$WORK/sc/transactions.json" g1)" = "g1:gsrc:0:2" ] ||
  fail "3: SC transactions.json offsets were '$(txn_committed_offsets "$WORK/sc/transactions.json" g1)'"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "3: groups.json unexpectedly holds committed offsets (T1 says the coordinator transactions do)"
[ -n "$(group_line g1)" ] || fail "3: group g1 is not visible in group list"

# Append one record; a fresh local data dir must resume from the coordinator.
GSRC_L="$(wait_leader_p gsrc 0)" || fail "3: gsrc lost its leader"
printf 'z\n' > "$WORK/p3/in2.txt"
"$EXE" produce --topic gsrc --file "$WORK/p3/in2.txt" --remote "$GSRC_L" > "$WORK/p3/produce2.out" 2>&1 ||
  { cat "$WORK/p3/produce2.out" >&2; fail "3: second produce failed"; }
run_bounded "$WORK/p3/r2.out" "$WORK/p3/r2.err" 300 "$EXE" pipeline run --spec "$WORK/p3/spec.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p3/runner-b" --drain
G2=$?
[ "$G2" = "0" ] || { cat "$WORK/p3/r2.err" >&2; fail "3: second group run failed (rc=$G2)"; }
[ "$(cluster_vals "$GOUT_L" gout --read-committed)" = "x,y,z" ] ||
  fail "3: read_committed gout after append was '$(cluster_vals "$GOUT_L" gout --read-committed)'"
[ "$(cluster_vals "$GOUT_L" gout)" = "x,y,z" ] ||
  fail "3: old read gout after append was '$(cluster_vals "$GOUT_L" gout)'"
PL2="$(probe_list pipeline:txn-cluster-group)" || fail "3: second probe list failed"
[ "$(jlen "$PL2" transactions)" = "2" ] || fail "3: expected 2 owner txns, got $PL2"
[ "$(jpath "$PL2" transactions.0.state)" = "committed" ] && [ "$(jpath "$PL2" transactions.1.state)" = "committed" ] ||
  fail "3: both group txns should be committed: $PL2"
[ "$(jpath "$PL2" transactions.1.offsets.0.offset)" = "3" ] || fail "3: second offset was not 3: $PL2"
[ "$(jlen "$(probe_list pipeline:txn-cluster-group open)" transactions)" = "0" ] || fail "3: open txns remain"
[ "$(jlen "$(probe_list pipeline:txn-cluster-group aborted)" transactions)" = "0" ] || fail "3: aborted txns present"
OF2="$(probe_offsets g1)" || fail "3: second probe offsets failed"
[ "$(jpath "$OF2" offsets.0.offset)" = "3" ] || fail "3: committed offset did not advance to 3: $OF2"
[ "$(txn_committed_offsets "$WORK/sc/transactions.json" g1)" = "g1:gsrc:0:2,g1:gsrc:0:3" ] ||
  fail "3: committed offsets in transactions.json were '$(txn_committed_offsets "$WORK/sc/transactions.json" g1)'"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "3: groups.json unexpectedly holds committed offsets after the second run"
pass "3. cluster group source RF=2: offsets commit in the coordinator (owner=group), a fresh data dir resumes from them, groups.json committed stays empty"

# Stateful group source: operator state is a participant beside the output and
# the offsets commit in the same transaction.
CSRC_L="$(wait_leader_p csrc 0)" || fail "3: csrc has no leader"
printf 'a\nb\n' > "$WORK/p3/cin.txt"
"$EXE" produce --topic csrc --file "$WORK/p3/cin.txt" --key k --remote "$CSRC_L" > "$WORK/p3/cproduce.out" 2>&1 ||
  { cat "$WORK/p3/cproduce.out" >&2; fail "3: produce to csrc failed"; }
write_group_spec "$WORK/p3/stateful.json" txn-group-state csrc cg cout cst \
  '[{"type":"builtin","operator":"std.counter@1.0.0"}]'
mkdir -p "$WORK/p3/runner-c"
run_bounded "$WORK/p3/rs.out" "$WORK/p3/rs.err" 300 "$EXE" pipeline run --spec "$WORK/p3/stateful.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p3/runner-c" --drain
GS=$?
[ "$GS" = "0" ] || { cat "$WORK/p3/rs.err" >&2; fail "3: stateful group run failed (rc=$GS)"; }
COUT_L="$(wait_leader_p cout 0)" || fail "3: cout has no leader"
CST_L="$(wait_leader_p cst 0)" || fail "3: cst has no leader"
[ "$(cluster_vals "$COUT_L" cout --read-committed)" = "1,2" ] ||
  fail "3: stateful group output was '$(cluster_vals "$COUT_L" cout --read-committed)', want 1,2"
[ "$(cluster_vals "$COUT_L" cout)" = "1,2" ] || fail "3: old read of stateful group output changed"
[ "$(cluster_kv "$CST_L" cst '__moonflux_op__/txn-group-state/0/k' --read-committed)" = "2" ] ||
  fail "3: group operator state was '$(cluster_kv "$CST_L" cst '__moonflux_op__/txn-group-state/0/k' --read-committed)', want 2"
PLS="$(probe_list pipeline:txn-group-state)" || fail "3: stateful probe list failed"
[ "$(jlen "$PLS" transactions)" = "1" ] || fail "3: stateful group expected 1 txn: $PLS"
[ "$(jpath "$PLS" transactions.0.state)" = "committed" ] || fail "3: stateful group txn not committed: $PLS"
[ "$(jpath "$PLS" transactions.0.group)" = "cg" ] || fail "3: stateful group txn group wrong: $PLS"
[ "$(jplen "$PLS" transactions.0.partitions)" = "2" ] || fail "3: stateful group participants wrong: $PLS"
[ "$(jpath "$PLS" transactions.0.partitions.0.topic)" = "cout" ] && [ "$(jpath "$PLS" transactions.0.partitions.1.topic)" = "cst" ] ||
  fail "3: stateful participants were not cout:0,cst:0: $PLS"
[ "$(jpath "$PLS" transactions.0.offsets.0.offset)" = "2" ] || fail "3: stateful group offset wrong: $PLS"
OFS="$(probe_offsets cg)" || fail "3: stateful probe offsets failed"
[ "$(jpath "$OFS" offsets.0.offset)" = "2" ] || fail "3: stateful committed offset wrong: $OFS"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "3: groups.json unexpectedly holds committed offsets after the stateful group run"
pass "3b. stateful group source: operator state, output and offsets commit in the same transaction"

# The cluster planner reuses the same parser and plan lines: a remote plan
# declares the opt-in semantics. (SC-scheduled execution is NOT part of C4:
# the runner spawns tasks without --resume, so a topic-source task fails
# closed at startup.)
"$EXE" pipeline plan --remote "$SC" -f "$WORK/p3/spec.json" > "$WORK/p3/rplan.out" 2>&1 ||
  { cat "$WORK/p3/rplan.out" >&2; fail "3: remote transactional plan failed"; }
grep -qxF "$TXN_SEMANTICS" "$WORK/p3/rplan.out" ||
  fail "3: remote plan did not declare transactional semantics: $(grep '^semantics:' "$WORK/p3/rplan.out" || true)"
grep -qF "transactional: opt-in; source=group g1 on topic:gsrc (offsets in the transaction coordinator); sink=topic:gout; state=topic:gst (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction" "$WORK/p3/rplan.out" ||
  fail "3: remote plan detail line wrong: $(grep '^transactional:' "$WORK/p3/rplan.out" || true)"

# --control with a local --data-dir (no --cluster-data) is not transactional.
if "$EXE" pipeline run --spec "$WORK/p3/spec.json" --control "$SC" --data-dir "$WORK/p3/runner-nocd" --drain \
  > "$WORK/p3/nocd.out" 2>&1; then
  fail "3: --control without --cluster-data was accepted for transactional mode"
fi
grep -qF "transactional mode with --control needs --cluster-data" "$WORK/p3/nocd.out" ||
  fail "3: mixed control/local refusal did not name the missing flag: $(cat "$WORK/p3/nocd.out")"

# =========================================================================
# Leg 4: cluster rebalance fence
# =========================================================================
mkdir -p "$WORK/p4/ra" "$WORK/p4/rb"
HSRC_L="$(wait_leader_p hsrc 0)" || fail "4: hsrc has no leader"
printf 'r1\nr2\n' > "$WORK/p4/in.txt"
"$EXE" produce --topic hsrc --file "$WORK/p4/in.txt" --remote "$HSRC_L" > "$WORK/p4/produce.out" 2>&1 ||
  { cat "$WORK/p4/produce.out" >&2; fail "4: produce to hsrc failed"; }
write_group_spec "$WORK/p4/spec.json" txn-rebal hsrc g2 hout hst "[]"

# 4a: the paused member stops heartbeating; the coordinator sweeps it out of the
# group while it is still inside its open transaction. It then wakes and tries
# to commit. A joining member (the only live member) gets the partition.
start_paused_run "$WORK/p4/spec.json" "$WORK/p4/ra"  before-commit "$WORK/p4/a.out" "$WORK/p4/a.err" \
  --control "$SC" --cluster-data --drain
SWEPT=0
EP_BEFORE=""
for _ in $(seq 1 120); do
  EP="$(group_epoch g2)"
  MEM="$(group_members g2)"
  if [ -n "$EP" ] && [ "$MEM" = "0" ]; then SWEPT=1; break; fi
  sleep 0.1
done
[ "$SWEPT" = "1" ] || fail "4: the paused member was not swept from group g2 while it was paused"
EP_BEFORE="$EP"
run_bounded "$WORK/p4/b.out" "$WORK/p4/b.err" 300 "$EXE" pipeline run --spec "$WORK/p4/spec.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p4/rb" --drain
B_RC=$?
[ "$B_RC" = "0" ] || { cat "$WORK/p4/b.err" >&2; fail "4: the joining member did not commit and exit 0 (rc=$B_RC)"; }
if ! wait_exit "$PAUSED_PID" 300; then
  kill -9 "$PAUSED_PID" 2>/dev/null || true
  wait "$PAUSED_PID" 2>/dev/null || true
  fail "4: the old-generation member did not finish after its fault pause"
fi
wait "$PAUSED_PID" 2>/dev/null
A_RC=$?
[ "$A_RC" != "0" ] || fail "4: the old-generation member committed after losing its assignment"
grep -qF "commit refused (code 8)" "$WORK/p4/a.err" ||
  fail "4: old member refusal was not ERR_GROUP(8): $(cat "$WORK/p4/a.err")"
grep -qF "generation" "$WORK/p4/a.err" ||
  fail "4: old member refusal did not name the generation: $(cat "$WORK/p4/a.err")"
HOUT_L="$(wait_leader_p hout 0)" || fail "4: hout has no leader"
[ "$(cluster_vals "$HOUT_L" hout --read-committed)" = "r1,r2" ] ||
  fail "4: read_committed hout was '$(cluster_vals "$HOUT_L" hout --read-committed)', want r1,r2"
[ "$(cluster_vals "$HOUT_L" hout)" = "r1,r2,r1,r2" ] ||
  fail "4: old read hout was '$(cluster_vals "$HOUT_L" hout)', want r1,r2,r1,r2 (aborted attempt + committed attempt)"
PLR="$(probe_list pipeline:txn-rebal)" || fail "4: rebalance probe list failed"
[ "$(jlen "$PLR" transactions)" = "2" ] || fail "4: expected 2 rebalance txns, got $PLR"
[ "$(jpath "$PLR" transactions.0.state)" = "aborted" ] || fail "4: old member txn should be aborted: $PLR"
[ "$(jpath "$PLR" transactions.0.owner)" = "pipeline:txn-rebal" ] || fail "4: aborted txn owner wrong: $PLR"
[ "$(jpath "$PLR" transactions.1.state)" = "committed" ] || fail "4: new member txn should be committed: $PLR"
[ "$(jpath "$PLR" transactions.1.group)" = "g2" ] || fail "4: committed txn group wrong: $PLR"
[ "$(jpath "$PLR" transactions.1.offsets.0.offset)" = "2" ] || fail "4: committed offset wrong: $PLR"
OFG="$(probe_offsets g2)" || fail "4: rebalance probe offsets failed"
[ "$(jlen "$OFG" offsets)" = "1" ] || fail "4: expected 1 committed offset for g2: $OFG"
[ "$(jpath "$OFG" offsets.0.offset)" = "2" ] || fail "4: committed offset for g2 wrong: $OFG"
[ "$(txn_committed_offsets "$WORK/sc/transactions.json" g2)" = "g2:hsrc:0:2" ] ||
  fail "4: committed offsets in transactions.json were '$(txn_committed_offsets "$WORK/sc/transactions.json" g2)'"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "4: groups.json unexpectedly holds committed offsets after the rebalance"
[ -n "$(group_epoch g2)" ] || fail "4: group g2 disappeared"
pass "4. rebalance fence: a swept old-generation member's commit is refused with code 8 (generation moved); its open txn aborts, its data stays hidden and no offsets commit; the joining member commits once"

# 4b: liveness sweep alone (no competing member) moves the generation; the
# pause-then-wake commit is still refused, and a recovery run later commits.
ISRC_L="$(wait_leader_p isrc 0)" || fail "4: isrc has no leader"
printf 'q1\nq2\n' > "$WORK/p4/in2.txt"
"$EXE" produce --topic isrc --file "$WORK/p4/in2.txt" --remote "$ISRC_L" > "$WORK/p4/produce2.out" 2>&1 ||
  { cat "$WORK/p4/produce2.out" >&2; fail "4: produce to isrc failed"; }
write_group_spec "$WORK/p4/sweep.json" txn-sweep isrc g4 iout ist "[]"
mkdir -p "$WORK/p4/rc" "$WORK/p4/rd"
start_paused_run "$WORK/p4/sweep.json" "$WORK/p4/rc" before-commit "$WORK/p4/s.out" "$WORK/p4/s.err" \
  --control "$SC" --cluster-data --drain
SWEPT=0
for _ in $(seq 1 120); do
  MEM="$(group_members g4)"
  if [ -n "$(group_epoch g4)" ] && [ "$MEM" = "0" ]; then SWEPT=1; break; fi
  sleep 0.1
done
[ "$SWEPT" = "1" ] || fail "4b: the paused member was not swept from group g4"
if ! wait_exit "$PAUSED_PID" 300; then
  kill -9 "$PAUSED_PID" 2>/dev/null || true
  wait "$PAUSED_PID" 2>/dev/null || true
  fail "4b: the swept member did not finish after its fault pause"
fi
wait "$PAUSED_PID" 2>/dev/null
S_RC=$?
[ "$S_RC" != "0" ] || fail "4b: the swept member committed after its generation moved"
grep -qF "commit refused (code 8)" "$WORK/p4/s.err" ||
  fail "4b: refusal was not ERR_GROUP(8): $(cat "$WORK/p4/s.err")"
IOUT_L="$(wait_leader_p iout 0)" || fail "4b: iout has no leader"
[ -z "$(cluster_vals "$IOUT_L" iout --read-committed)" ] ||
  fail "4b: the refused transaction's data became visible: '$(cluster_vals "$IOUT_L" iout --read-committed)'"
[ "$(cluster_vals "$IOUT_L" iout)" = "q1,q2" ] || fail "4b: old read iout was '$(cluster_vals "$IOUT_L" iout)'"
[ "$(jlen "$(probe_offsets g4)" offsets)" = "0" ] || fail "4b: a refused commit persisted offsets"
run_bounded "$WORK/p4/d.out" "$WORK/p4/d.err" 300 "$EXE" pipeline run --spec "$WORK/p4/sweep.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p4/rd" --drain
D_RC=$?
[ "$D_RC" = "0" ] || { cat "$WORK/p4/d.err" >&2; fail "4b: recovery run failed (rc=$D_RC)"; }
[ "$(cluster_vals "$IOUT_L" iout --read-committed)" = "q1,q2" ] ||
  fail "4b: recovery run did not expose q1,q2: '$(cluster_vals "$IOUT_L" iout --read-committed)'"
[ "$(cluster_vals "$IOUT_L" iout)" = "q1,q2,q1,q2" ] ||
  fail "4b: old read iout after recovery was '$(cluster_vals "$IOUT_L" iout)'"
[ "$(jpath "$(probe_offsets g4)" offsets.0.offset)" = "2" ] || fail "4b: recovery offset wrong"
[ "$(jlen "$(probe_list pipeline:txn-sweep)" transactions)" = "2" ] || fail "4b: expected 2 sweep txns"
pass "4b. liveness sweep alone moves the group generation: the paused member's commit is refused with code 8, nothing becomes visible, and a later member commits the input once"

# =========================================================================
# Leg 5: cluster crash recovery across SC restart and leader move
# =========================================================================
mkdir -p "$WORK/p5/ra" "$WORK/p5/rb" "$WORK/p5/rc" "$WORK/p5/rd"
G3SRC_L="$(wait_leader_p g3src 0)" || fail "5: g3src has no leader"
printf 'r1\nr2\n' > "$WORK/p5/in1.txt"
"$EXE" produce --topic g3src --file "$WORK/p5/in1.txt" --key k --remote "$G3SRC_L" > "$WORK/p5/produce1.out" 2>&1 ||
  { cat "$WORK/p5/produce1.out" >&2; fail "5: produce to g3src failed"; }
write_group_spec "$WORK/p5/spec.json" txn-recovery g3src g3 g3out g3st \
  '[{"type":"builtin","operator":"std.counter@1.0.0"}]'

# Run to the durable commit decision, then die before any marker.
crash_run "$WORK/p5/spec.json" "$WORK/p5/ra" after-commit "$WORK/p5/a.out" "$WORK/p5/a.err" \
  --control "$SC" --cluster-data --drain
G3OUT_L="$(wait_leader_p g3out 0)" || fail "5: g3out has no leader"
G3ST_L="$(wait_leader_p g3st 0)" || fail "5: g3st has no leader"
[ -z "$(cluster_vals "$G3OUT_L" g3out --read-committed)" ] ||
  fail "5: committed-without-marker output was visible: '$(cluster_vals "$G3OUT_L" g3out --read-committed)'"
[ "$(cluster_vals "$G3OUT_L" g3out)" = "1,2" ] || fail "5: old read of g3out lost the written batch"
[ -z "$(cluster_kv "$G3ST_L" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)" ] ||
  fail "5: committed-without-marker state was visible"
[ "$(cluster_kv "$G3ST_L" g3st '__moonflux_op__/txn-recovery/0/k')" = "2" ] ||
  fail "5: old read of g3st lost the operator state row"
PL5="$(probe_list pipeline:txn-recovery)" || fail "5: recovery probe list failed"
[ "$(jlen "$PL5" transactions)" = "1" ] || fail "5: expected 1 recovery txn before restart: $PL5"
[ "$(jpath "$PL5" transactions.0.state)" = "committed" ] || fail "5: decision was not committed: $PL5"
[ "$(jpath "$PL5" transactions.0.partitions.0.topic)" = "g3out" ] &&
  [ "$(jpath "$PL5" transactions.0.partitions.1.topic)" = "g3st" ] ||
  fail "5: participants were not g3out:0,g3st:0: $PL5"
[ "$(jpath "$PL5" transactions.0.offsets.0.offset)" = "2" ] || fail "5: committed offset wrong: $PL5"

# Wait for both participants' data to reach the follower before the move, so
# the new leader's log holds the batch and only the markers are missing.
FOLL_OUT="$B_ADDR"
[ "$G3OUT_L" = "$B_ADDR" ] && FOLL_OUT="$A_ADDR"
FOLL_ST="$B_ADDR"
[ "$G3ST_L" = "$B_ADDR" ] && FOLL_ST="$A_ADDR"
wait_cluster_vals "$FOLL_OUT" g3out "1,2" || fail "5: g3out data did not replicate to the follower before the move"
wait_cluster_vals "$FOLL_ST" g3st "2" || fail "5: g3st state did not replicate to the follower before the move"

# SC restart + leader moves for both participants.
stop_sc
start_sc "$WORK/sc5.log" "$SC_PORT" || fail "5: sc did not restart"
wait_nodes spu-c4-a spu-c4-b || { cat "$WORK/sc5.log" >&2; fail "5: nodes did not re-register after the SC restart"; }
wait_leader_p g3src 0 > /dev/null || { cat "$WORK/sc5.log" >&2; fail "5: g3src has no leader after the SC restart"; }
CUR_OUT="$(wait_leader_p g3out 0)" || fail "5: g3out has no leader after the SC restart"
CUR_ST="$(wait_leader_p g3st 0)" || fail "5: g3st has no leader after the SC restart"
NEW_OUT="$B_ADDR"; [ "$CUR_OUT" = "$B_ADDR" ] && NEW_OUT="$A_ADDR"
NEW_ST="$B_ADDR"; [ "$CUR_ST" = "$B_ADDR" ] && NEW_ST="$A_ADDR"
MOVE_OUT="$(move_leader g3out "$NEW_OUT")" || { printf '%s' "$MOVE_OUT" >&2; fail "5: move-leader g3out failed"; }
wait_leader_is g3out "$NEW_OUT" || fail "5: g3out leader did not settle on $NEW_OUT"
MOVE_ST="$(move_leader g3st "$NEW_ST")" || { printf '%s' "$MOVE_ST" >&2; fail "5: move-leader g3st failed"; }
wait_leader_is g3st "$NEW_ST" || fail "5: g3st leader did not settle on $NEW_ST"
[ -z "$(cluster_vals "$NEW_OUT" g3out --read-committed)" ] ||
  fail "5: new g3out leader exposed data before the missing marker was written"
[ -z "$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)" ] ||
  fail "5: new g3st leader exposed state before the missing marker was written"

# Recovery run: only the markers should be missing; the batch must not rerun.
run_bounded "$WORK/p5/b.out" "$WORK/p5/b.err" 300 "$EXE" pipeline run --spec "$WORK/p5/spec.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p5/rb" --drain
G5B=$?
[ "$G5B" = "0" ] || { cat "$WORK/p5/b.err" >&2; fail "5: recovery run failed (rc=$G5B)"; }
[ "$(cluster_vals "$NEW_OUT" g3out --read-committed)" = "1,2" ] ||
  fail "5: new g3out leader read_committed was '$(cluster_vals "$NEW_OUT" g3out --read-committed)', want 1,2"
[ "$(cluster_vals "$NEW_OUT" g3out)" = "1,2" ] ||
  fail "5: recovery reprocessed the canonical batch: old read g3out '$(cluster_vals "$NEW_OUT" g3out)'"
[ "$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)" = "2" ] ||
  fail "5: recovered state was '$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)', want 2"
[ "$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k')" = "2" ] ||
  fail "5: recovered old read g3st lost the operator state"
PL5B="$(probe_list pipeline:txn-recovery)" || fail "5: post-recovery probe list failed"
[ "$(jlen "$PL5B" transactions)" = "1" ] || fail "5: recovery created a new transaction: $PL5B"
[ "$(jpath "$PL5B" transactions.0.state)" = "committed" ] || fail "5: recovered txn state wrong: $PL5B"
[ "$(jpath "$PL5B" transactions.0.offsets.0.offset)" = "2" ] || fail "5: recovered offset wrong: $PL5B"
OF3="$(probe_offsets g3)" || fail "5: post-recovery probe offsets failed"
[ "$(jpath "$OF3" offsets.0.offset)" = "2" ] || fail "5: recovered committed offset wrong: $OF3"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "5: groups.json unexpectedly holds committed offsets after recovery"
pass "5. cluster recovery: a committed decision without markers is completed on the new leaders after SC restart + leader move; output visible once, state visible, no reprocessing"

# Open transaction across a crash: after-output killed, the next member aborts
# it (abort markers on the new leaders) and processes the input in a new txn.
G3SRC_L="$(wait_leader_p g3src 0)" || fail "5: g3src lost its leader"
printf 'r3\n' > "$WORK/p5/in2.txt"
"$EXE" produce --topic g3src --file "$WORK/p5/in2.txt" --key k --remote "$G3SRC_L" > "$WORK/p5/produce2.out" 2>&1 ||
  { cat "$WORK/p5/produce2.out" >&2; fail "5: second produce failed"; }
crash_run "$WORK/p5/spec.json" "$WORK/p5/rc" after-output "$WORK/p5/c.out" "$WORK/p5/c.err" \
  --control "$SC" --cluster-data --drain
# A killed member keeps its group seat until the liveness sweep (3s); the C4
# closure is single-writer, so the next member waits for the seat to clear
# instead of racing the dead member's id for the only partition.
SWEPT=0
for _ in $(seq 1 120); do
  MEM="$(group_members g3)"
  if [ -n "$(group_epoch g3)" ] && [ "$MEM" = "0" ]; then SWEPT=1; break; fi
  sleep 0.1
done
[ "$SWEPT" = "1" ] || fail "5b: the killed member was not swept from group g3"
[ "$(cluster_vals "$NEW_OUT" g3out --read-committed)" = "1,2" ] ||
  fail "5b: open txn data leaked into read_committed: '$(cluster_vals "$NEW_OUT" g3out --read-committed)'"
[ "$(cluster_vals "$NEW_OUT" g3out)" = "1,2,3" ] ||
  fail "5b: old read g3out after the open write was '$(cluster_vals "$NEW_OUT" g3out)', want 1,2,3"
[ "$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)" = "2" ] ||
  fail "5b: open txn state leaked into read_committed"
PL5C="$(probe_list pipeline:txn-recovery)" || fail "5b: pre-recovery probe list failed"
[ "$(jlen "$PL5C" transactions)" = "2" ] || fail "5b: expected 2 txns before the second recovery: $PL5C"
[ "$(jpath "$PL5C" transactions.1.state)" = "open" ] || fail "5b: second txn should be open: $PL5C"
run_bounded "$WORK/p5/d.out" "$WORK/p5/d.err" 300 "$EXE" pipeline run --spec "$WORK/p5/spec.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p5/rd" --drain
G5D=$?
[ "$G5D" = "0" ] || { cat "$WORK/p5/d.err" >&2; fail "5b: second recovery run failed (rc=$G5D)"; }
[ "$(cluster_vals "$NEW_OUT" g3out --read-committed)" = "1,2,3" ] ||
  fail "5b: read_committed g3out was '$(cluster_vals "$NEW_OUT" g3out --read-committed)', want 1,2,3"
[ "$(cluster_vals "$NEW_OUT" g3out)" = "1,2,3,3" ] ||
  fail "5b: old read g3out was '$(cluster_vals "$NEW_OUT" g3out)', want 1,2,3,3 (aborted + committed attempt)"
[ "$(cluster_vals "$NEW_ST" g3st --read-committed)" = "2,3" ] ||
  fail "5b: read_committed g3st was '$(cluster_vals "$NEW_ST" g3st --read-committed)', want 2,3"
[ "$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)" = "2,3" ] ||
  fail "5b: operator state log after replay was '$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k' --read-committed)', want 2,3 (the counter state history, latest 3)"
[ "$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k')" = "2,3" ] ||
  fail "5b: old read of the operator state log was '$(cluster_kv "$NEW_ST" g3st '__moonflux_op__/txn-recovery/0/k')', want 2,3"
PL5D="$(probe_list pipeline:txn-recovery)" || fail "5b: post-recovery probe list failed"
[ "$(jlen "$PL5D" transactions)" = "3" ] || fail "5b: expected 3 txns after replay: $PL5D"
[ "$(jpath "$PL5D" transactions.0.state)" = "committed" ] && [ "$(jpath "$PL5D" transactions.1.state)" = "aborted" ] && [ "$(jpath "$PL5D" transactions.2.state)" = "committed" ] ||
  fail "5b: txn states were not committed,aborted,committed: $PL5D"
[ "$(jpath "$PL5D" transactions.2.group)" = "g3" ] || fail "5b: replayed txn group wrong: $PL5D"
[ "$(jpath "$PL5D" transactions.2.offsets.0.offset)" = "3" ] || fail "5b: replayed offset wrong: $PL5D"
OF4="$(probe_offsets g3)" || fail "5b: probe offsets failed"
[ "$(jpath "$OF4" offsets.0.offset)" = "3" ] || fail "5b: committed offset after replay wrong: $OF4"
[ "$(txn_committed_offsets "$WORK/sc/transactions.json" g3)" = "g3:g3src:0:2,g3:g3src:0:3" ] ||
  fail "5b: committed offsets in transactions.json were '$(txn_committed_offsets "$WORK/sc/transactions.json" g3)'"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "5b: groups.json unexpectedly holds committed offsets after replay"
pass "5b. open transaction recovery: a killed after-output run is aborted with abort markers; the next member replays the input once and commits offset 3"

# =========================================================================
# Leg 6: contract guard (legacy semantics line, named refusals, apply refusal)
# =========================================================================
python3 - "$WORK/guard" <<'PY'
import copy, json, os, sys
work = sys.argv[1]
os.makedirs(work, exist_ok=True)
base = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "txn-guard"},
    "spec": {
        "source": {"type": "topic", "name": "gsrc", "from": "beginning"},
        "topic": {"name": "gsrc"},
        "state": {"topic": "gst"},
        "sink": {"type": "topic", "name": "gout"},
        "delivery": {"transactional": True},
    },
}
def w(name, doc):
    json.dump(doc, open(os.path.join(work, name + ".json"), "w"))
w("txn", base)
legacy = copy.deepcopy(base)
legacy["spec"]["delivery"] = {"outbox": False}
w("legacy", legacy)

d = copy.deepcopy(base); d["spec"]["source"] = {"type": "file", "path": work + "/in.txt"}; w("file-src", d)
d = copy.deepcopy(base); d["spec"]["sink"] = {"type": "stdout"}; w("stdout-sink", d)
d = copy.deepcopy(base); d["spec"].pop("sink"); d["spec"]["sinks"] = [
    {"type": "topic", "name": "gout"}, {"type": "topic", "name": "gout"}]; w("dup-sinks", d)
d = copy.deepcopy(base); d["spec"].pop("sink"); d["spec"]["sinks"] = [
    {"type": "topic", "name": "gout"}, {"type": "stdout"}]; w("mixed-sinks", d)
d = copy.deepcopy(base); d["spec"]["sources"] = {"side": {"type": "file", "path": work + "/in.txt"}}; w("extra-sources", d)
d = copy.deepcopy(base); d["spec"]["source"] = {"type": "file", "path": work + "/in.txt", "cursor": {"mode": "offset"}}; w("cursors", d)
d = copy.deepcopy(base); d["spec"]["dead_letter"] = {"topic": "gdlq"}; w("dlq", d)
d = copy.deepcopy(base); d["spec"]["delivery"] = {"transactional": True, "outbox": True}; w("outbox", d)
d = copy.deepcopy(base); d["spec"]["watermark"] = {"idle_ms": 100}; w("watermark", d)
d = copy.deepcopy(base); d["spec"]["transforms"] = [
    {"type": "callout", "method": "GET", "url": "http://127.0.0.1:1/x", "mode": "live"}]; w("callout", d)
d = copy.deepcopy(base)
d["spec"]["sources"] = {"rights": {"type": "topic", "name": "gright", "from": "beginning"}}
d["spec"]["transforms"] = [{
    "type": "join", "right": "rights", "how": "inner",
    "on": "left.payload.id == right.payload.id", "window_ms": 1000,
    "left_key": "payload.id", "right_key": "payload.id",
    "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"}]
w("join", d)
d = copy.deepcopy(base)
d["spec"]["sources"] = {"prices": {"type": "topic", "name": "gprices", "from": "beginning"}}
d["spec"]["transforms"] = [{
    "type": "as-of", "id": "lookup", "table": "prices",
    "probe_key": "payload.k", "table_key": "payload.k",
    "probe_time_field": "t", "table_time_field": "t", "max_versions": 8}]
w("asof", d)
d = copy.deepcopy(base); d["spec"]["state"] = {"topic": "gout"}; w("state-sink", d)
d = copy.deepcopy(base); d["spec"]["state"] = {"topic": "gsrc"}; w("state-source", d)
d = copy.deepcopy(base); d["spec"]["sink"] = {"type": "topic", "name": "gsrc"}; w("source-sink", d)
d = copy.deepcopy(base); d["spec"]["delivery"] = {"transactional": "yes"}; w("nonbool", d)
d = copy.deepcopy(base)
d["spec"].pop("sink")
d["spec"]["graph"] = {
    "edge_routing": "all",
    "on_no_match": "dead_letter",
    "nodes": [{"id": "out", "kind": "sink", "sink": {"type": "topic", "name": "gout"}}],
    "edges": [{"from": "$source", "to": "out"}],
}
w("graph-dlq", d)
d = copy.deepcopy(base)
d["spec"].pop("sink")
d["spec"]["graph"] = {
    "edge_routing": "all",
    "partitions": 2,
    "nodes": [{"id": "out", "kind": "sink", "sink": {"type": "topic", "name": "gout"}}],
    "edges": [{"from": "$source", "to": "out"}],
}
w("graph-lanes", d)
PY

# The legacy plan line is byte-identical (C4 did not touch the default path).
"$EXE" pipeline plan -f "$WORK/guard/legacy.json" --data-dir "$WORK/guard/data" > "$WORK/guard/legacy.plan" 2>&1 ||
  { cat "$WORK/guard/legacy.plan" >&2; fail "6: legacy plan failed"; }
grep -qxF "$LEGACY_SEMANTICS" "$WORK/guard/legacy.plan" ||
  fail "6: legacy semantics line changed: $(grep '^semantics:' "$WORK/guard/legacy.plan" || true)"
if grep -q '^transactional:' "$WORK/guard/legacy.plan"; then
  fail "6: a non-transactional plan printed the transactional detail line"
fi

# The opt-in plan line is exact.
"$EXE" pipeline plan -f "$WORK/guard/txn.json" --data-dir "$WORK/guard/data" > "$WORK/guard/txn.plan" 2>&1 ||
  { cat "$WORK/guard/txn.plan" >&2; fail "6: transactional plan failed"; }
grep -qxF "$TXN_SEMANTICS" "$WORK/guard/txn.plan" ||
  fail "6: transactional semantics line missing or changed: $(grep '^semantics:' "$WORK/guard/txn.plan" || true)"
grep -qxF "transactional: opt-in; source=topic:gsrc (resume progress in the state topic); sink=topic:gout; state=topic:gst (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction" "$WORK/guard/txn.plan" ||
  fail "6: transactional plan detail missing: $(grep '^transactional:' "$WORK/guard/txn.plan" || true)"

# Every unsupported shape is refused by name at parse time.
check_refusal() { # case needle [pathcode]
  local case_name=$1 needle=$2 pathcode=${3:-'$.spec.delivery.transactional: [unsupported-transactional]'}
  if "$EXE" pipeline plan -f "$WORK/guard/$case_name.json" --data-dir "$WORK/guard/data" > "$WORK/guard/$case_name.plan" 2>&1; then
    fail "6: $case_name was accepted by pipeline plan"
  fi
  grep -qF -- "$pathcode" "$WORK/guard/$case_name.plan" ||
    fail "6: $case_name was not refused at the transactional path/code: $(cat "$WORK/guard/$case_name.plan")"
  grep -qF -- "$needle" "$WORK/guard/$case_name.plan" ||
    fail "6: $case_name refusal did not name '$needle': $(cat "$WORK/guard/$case_name.plan")"
}
check_refusal file-src "transactional mode supports only a topic or group source"
check_refusal stdout-sink "transactional mode supports only internal topic sinks"
check_refusal mixed-sinks "transactional mode supports only internal topic sinks"
check_refusal dup-sinks "transactional mode requires distinct sink topics"
check_refusal extra-sources "transactional mode does not support extra sources/joins"
check_refusal cursors "transactional mode does not support source cursors"
check_refusal dlq "transactional mode does not include dead-letter writes"
check_refusal outbox "transactional mode replaces delivery.outbox"
check_refusal watermark "transactional mode does not support watermark policies yet"
check_refusal callout "transactional mode does not include host HTTP callouts"
check_refusal join "transactional mode does not support join transforms"
check_refusal asof "transactional mode does not support as-of transforms"
check_refusal state-sink "transactional mode requires the state topic and sink topic to differ"
check_refusal source-sink "transactional mode cannot read and write the same topic"
check_refusal graph-dlq "does not write dead letters; graph on_no_match must be drop" '$.spec.graph.on_no_match: [unsupported-transactional]'
check_refusal graph-lanes "supports single-lane graphs only; graph.partitions must be 1" '$.spec.graph.partitions: [unsupported-transactional]'
check_refusal nonbool "transactional must be a boolean" '$.spec.delivery.transactional: [bad-type]'
check_refusal state-source "state topic must differ from the data topic" '$.spec.state.topic: [bad-value]'

# An unsupported spec is never applied: apply fails closed and writes nothing.
mkdir -p "$WORK/guard/apply-data"
if "$EXE" pipeline apply -f "$WORK/guard/stdout-sink.json" --data-dir "$WORK/guard/apply-data" > "$WORK/guard/apply.out" 2>&1; then
  fail "6: an unsupported transactional spec was applied"
fi
grep -qF "[unsupported-transactional]" "$WORK/guard/apply.out" ||
  fail "6: apply refusal did not carry the transactional code: $(cat "$WORK/guard/apply.out")"
[ ! -e "$WORK/guard/apply-data/topology.json" ] ||
  fail "6: a refused transactional apply wrote topology.json"
pass "6. contract guard: legacy semantics line unchanged; transactional plan declared; every remaining unsupported shape refused by name at parse time; refused specs never apply"

echo "E2E-P231-EOS-TRANSACTIONAL-PIPELINE: $PASS passed"
