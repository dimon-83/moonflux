#!/bin/bash
# E2E-P232-EOS-TRANSACTIONAL-MULTI-SINK-DAG: C5a internal multi-sink and DAG atomicity.
#
# C5a extends the opt-in transactional closed loop (C4, `delivery.transactional:
# true`) from one internal topic sink to several, and opens the narrow
# transactional graph:
#
#   - linear spec: `sinks: [{type:"topic"}, ...]` (1..N distinct single-partition
#     internal topic sinks); the transformed batch fans out to every sink, and
#     every sink + state/progress + group offsets commits in one transaction.
#   - spec.graph: row graph runtime, single lane (`partitions` must be 1),
#     first-match/all edge routing, union/keyed merge (persistent barrier
#     merge, dead letters and joins/as-of are refused), row transforms,
#     internal topic sinks; branches/merges write per-sink records, and all
#     non-empty sink outputs + state/progress + offsets commit in one
#     transaction (parse-time `dag_atomicity` becomes supported for this opt-in
#     closure only).
#
# One commit decision; each participant exposes its records at its own commit
# marker, and startup recovery completes the remaining markers, so all sinks
# end up visible together. New fault points pin the mid-write/mid-marker crash
# windows (`after-first-output`, `after-first-marker`).
#
# The gate pins:
#
#   1. linear multi-sink: plan/apply/run, both sinks visible at read_committed,
#      state/progress, participants, no-op, append, stateful fan-out, and the
#      single-partition check for each sink.
#   2. multi-sink crash matrix: after-first-output (partial write), after-state,
#      before-commit, after-first-marker (partial markers), after-commit,
#      after-markers.
#   3. transactional DAG: branch/union-merge graph, plan declaration, atomic
#      visible outputs on every sink, per-branch stateful counters, keyed
#      merge, append.
#   4. DAG crash matrix: after-first-output, before-commit, after-first-marker,
#      after-commit, including state rollback/replay.
#   5. cluster RF=2: stateful DAG group source across after-commit + SC restart
#      + four leader moves (recovery completes all markers; no reprocess), then
#      append resumes from the coordinator offset; stateless DAG without a
#      state topic; remote plan prints the transactional graph lines.
#   6. contract guard: default linear and graph semantics lines byte-identical;
#      C4 single-sink lines unchanged; transactional multi-sink/DAG lines
#      exact; graph-only closure refusals (DLQ, lanes, external sinks, joins,
#      callout, watermark, outbox) and multi-sink distinctness refused by name;
#      refused specs never apply.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/txn_probe.py"
PROBE1="$ROOT/scripts/idempotent_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p232.XXXXXX)"
PASS=0
PIDS=""
SC_PID=""
SC=""
SC_PORT=""
PAUSED_PID=""
LEGACY_SEMANTICS='semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off'
C4_SEMANTICS='semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off'
C4_DETAIL='transactional: opt-in; source=topic:src (resume progress in the state topic); sink=topic:out; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction'
MULTI_SEMANTICS='semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=2; outbox=off'
MULTI_DETAIL='transactional: opt-in; source=topic:src (resume progress in the state topic); sinks=topic:out-a,topic:out-b; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/all sinks committed in one transaction'
DAG_SEMANTICS='semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=all; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=3; outbox=off'
DAG_DETAIL='transactional: opt-in; topology=general-dag; edge_routing=all; source=topic:src (resume progress in the state topic); sinks=topic:out-a,topic:out-b,topic:out-c; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction'
PLAIN_GRAPH_SEMANTICS='semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=all; general_dag=supported; dag_atomicity=unsupported; extra_sources=0; sinks=2; outbox=off'
CLUSTER_DAG_SEMANTICS='semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=all; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=3; outbox=off'
CLUSTER_DAG_DETAIL='transactional: opt-in; topology=general-dag; edge_routing=all; source=group g1 on topic:gsrc (offsets in the transaction coordinator); sinks=topic:gout-a,topic:gout-b,topic:gout-c; state=topic:gst (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction'

fail() { echo "E2E-P232-EOS-TRANSACTIONAL-MULTI-SINK-DAG FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P232-EOS-TRANSACTIONAL-MULTI-SINK-DAG PASS: $*"; PASS=$((PASS + 1)); }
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


# ---------------------------------------------------------------------------
# C5a shape writers and one refusal helper.
# ---------------------------------------------------------------------------
write_multi_spec() { # path name source state-or-empty sink-a sink-b
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" <<'PY'
import json, sys
path, name, src, state, sa, sb = sys.argv[1:7]
spec = {
    "source": {"type": "topic", "name": src, "from": "beginning"},
    "topic": {"name": src},
    "transforms": [],
    "sinks": [{"type": "topic", "name": sa}, {"type": "topic", "name": sb}],
    "delivery": {"transactional": True},
}
if state:
    spec["state"] = {"topic": state}
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": name}, "spec": spec}
json.dump(doc, open(path, "w"))
PY
}
write_multi_stateful_spec() { # path name source state sink-a sink-b
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" <<'PY'
import json, sys
path, name, src, state, sa, sb = sys.argv[1:7]
spec = {
    "source": {"type": "topic", "name": src, "from": "beginning"},
    "topic": {"name": src},
    "transforms": [{"type": "builtin", "operator": "std.counter@1.0.0"}],
    "sinks": [{"type": "topic", "name": sa}, {"type": "topic", "name": sb}],
    "delivery": {"transactional": True},
}
if state:
    spec["state"] = {"topic": state}
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": name}, "spec": spec}
json.dump(doc, open(path, "w"))
PY
}
write_dag_spec() { # path name kind(topic|group) source group state sink-a sink-b sink-c
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" "$7" "$8" "$9" <<'PY'
import json, sys
path, name, kind, src, grp, state, sa, sb, sc = sys.argv[1:10]
source = ({"type": "group", "name": src, "group": grp} if kind == "group"
          else {"type": "topic", "name": src, "from": "beginning"})
spec = {
    "source": source, "topic": {"name": src},
    "delivery": {"transactional": True},
    "graph": {
        "edge_routing": "all",
        "nodes": [
            {"id": "hi", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x >= 2", "project": {"x": "payload.x"}}},
            {"id": "lo", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x < 2", "project": {"x": "payload.x"}}},
            {"id": "merge", "kind": "merge", "mode": "union"},
            {"id": "sink-a", "kind": "sink", "sink": {"type": "topic", "name": sa}},
            {"id": "sink-b", "kind": "sink", "sink": {"type": "topic", "name": sb}},
            {"id": "sink-c", "kind": "sink", "sink": {"type": "topic", "name": sc}},
        ],
        "edges": [
            {"from": "$source", "to": "hi", "when": "payload.x >= 2"},
            {"from": "$source", "to": "lo", "when": "payload.x < 2"},
            {"from": "hi", "to": "merge"}, {"from": "lo", "to": "merge"},
            {"from": "merge", "to": "sink-c"},
            {"from": "hi", "to": "sink-a"}, {"from": "lo", "to": "sink-b"},
        ],
    },
}
if state:
    spec["state"] = {"topic": state}
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": name}, "spec": spec}
json.dump(doc, open(path, "w"))
PY
}
write_dag_stateful_spec() { # path name kind source group state sink-a sink-b sink-c
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" "$7" "$8" "$9" <<'PY'
import json, sys
path, name, kind, src, grp, state, sa, sb, sc = sys.argv[1:10]
source = ({"type": "group", "name": src, "group": grp} if kind == "group"
          else {"type": "topic", "name": src, "from": "beginning"})
spec = {
    "source": source, "topic": {"name": src},
    "delivery": {"transactional": True},
    "graph": {
        "edge_routing": "all",
        "nodes": [
            {"id": "hi", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x >= 2"}},
            {"id": "hi-key", "kind": "transform", "transform": {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "x"}}},
            {"id": "hi-count", "kind": "transform", "transform": {"type": "builtin", "operator": "std.counter@1.0.0", "config": {}}},
            {"id": "lo", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x < 2"}},
            {"id": "lo-key", "kind": "transform", "transform": {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "x"}}},
            {"id": "lo-count", "kind": "transform", "transform": {"type": "builtin", "operator": "std.counter@1.0.0", "config": {}}},
            {"id": "merge", "kind": "merge", "mode": "union"},
            {"id": "sink-a", "kind": "sink", "sink": {"type": "topic", "name": sa}},
            {"id": "sink-b", "kind": "sink", "sink": {"type": "topic", "name": sb}},
            {"id": "sink-c", "kind": "sink", "sink": {"type": "topic", "name": sc}},
        ],
        "edges": [
            {"from": "$source", "to": "hi", "when": "payload.x >= 2"},
            {"from": "$source", "to": "lo", "when": "payload.x < 2"},
            {"from": "hi", "to": "hi-key"}, {"from": "hi-key", "to": "hi-count"},
            {"from": "lo", "to": "lo-key"}, {"from": "lo-key", "to": "lo-count"},
            {"from": "hi-count", "to": "merge"}, {"from": "lo-count", "to": "merge"},
            {"from": "merge", "to": "sink-c"},
            {"from": "hi-count", "to": "sink-a"}, {"from": "lo-count", "to": "sink-b"},
        ],
    },
}
if state:
    spec["state"] = {"topic": state}
doc = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
       "metadata": {"name": name}, "spec": spec}
json.dump(doc, open(path, "w"))
PY
}
expect_run_refusal() { # label spec data-dir needle args...
  local label=$1 spec=$2 d=$3 needle=$4; shift 4
  if "$EXE" pipeline run --spec "$spec" --data-dir "$d" "$@" > "$WORK/.refuse.out" 2>&1; then
    fail "$label: run succeeded; expected refusal naming '$needle'"
  fi
  grep -qF -- "$needle" "$WORK/.refuse.out" ||
    fail "$label: refusal did not mention '$needle': $(cat "$WORK/.refuse.out")"
}
check_plan_refusal() { # case needle [pathcode]
  local case_name=$1 needle=$2 pathcode=${3:-'$.spec.delivery.transactional: [unsupported-transactional]'}
  if "$EXE" pipeline plan -f "$WORK/guard/$case_name.json" --data-dir "$WORK/guard/data" > "$WORK/guard/$case_name.plan" 2>&1; then
    fail "6: $case_name was accepted by pipeline plan"
  fi
  grep -qF -- "$pathcode" "$WORK/guard/$case_name.plan" ||
    fail "6: $case_name was not refused at the expected path/code: $(cat "$WORK/guard/$case_name.plan")"
  grep -qF -- "$needle" "$WORK/guard/$case_name.plan" ||
    fail "6: $case_name refusal did not name '$needle': $(cat "$WORK/guard/$case_name.plan")"
}
# =========================================================================
# Leg 1: linear multi-sink closed loop (local topic source)
# =========================================================================
mkdir -p "$WORK/p1"
D1="$WORK/p1/data"
mkdir -p "$D1"
printf 'a\nb\nc\n' > "$WORK/p1/in1.txt"
produce_local "$D1" src "$WORK/p1/in1.txt"
write_multi_spec "$WORK/p1/spec.json" txn-multi src st out-a out-b

"$EXE" pipeline plan -f "$WORK/p1/spec.json" --data-dir "$D1" > "$WORK/p1/plan.out" 2>&1 ||
  { cat "$WORK/p1/plan.out" >&2; fail "1: multi-sink plan failed"; }
grep -qxF "$MULTI_SEMANTICS" "$WORK/p1/plan.out" ||
  fail "1: multi-sink semantics line wrong: $(grep '^semantics:' "$WORK/p1/plan.out" || true)"
grep -qxF "$MULTI_DETAIL" "$WORK/p1/plan.out" ||
  fail "1: multi-sink detail line wrong: $(grep '^transactional:' "$WORK/p1/plan.out" || true)"
if grep -q 'sink=topic:out-a;' "$WORK/p1/plan.out"; then
  fail "1: multi-sink plan printed the singular sink= wording"
fi
"$EXE" pipeline apply -f "$WORK/p1/spec.json" --data-dir "$D1" > "$WORK/p1/apply.out" 2>&1 ||
  { cat "$WORK/p1/apply.out" >&2; fail "1: multi-sink apply failed"; }
grep -qF "added task txn-multi:" "$WORK/p1/apply.out" ||
  fail "1: apply did not add txn-multi: $(cat "$WORK/p1/apply.out")"
grep -qF '"transactional": true' "$D1/topology.json" ||
  fail "1: applied topology did not record transactional:true"

run_bounded "$WORK/p1/r1.out" "$WORK/p1/r1.err" 300 "$EXE" pipeline run --name txn-multi \
  --data-dir "$D1" --resume --drain
R1=$?
[ "$R1" = "0" ] || { cat "$WORK/p1/r1.err" >&2; fail "1: multi-sink run failed (rc=$R1)"; }
[ "$(local_vals "$D1" out-a --read-committed)" = "a,b,c" ] ||
  fail "1: out-a read_committed was '$(local_vals "$D1" out-a --read-committed)'"
[ "$(local_vals "$D1" out-b --read-committed)" = "a,b,c" ] ||
  fail "1: out-b read_committed was '$(local_vals "$D1" out-b --read-committed)'"
[ "$(local_vals "$D1" out-a)" = "a,b,c" ] || fail "1: old read out-a changed"
[ "$(local_vals "$D1" out-b)" = "a,b,c" ] || fail "1: old read out-b changed"
[ "$(local_vals "$D1" st --read-committed)" = "3" ] ||
  fail "1: state progress was '$(local_vals "$D1" st --read-committed)', want 3"
[ "$(local_kv "$D1" st __moonflux_progress__ --read-committed)" = "3" ] ||
  fail "1: progress state value wrong"
TXN1="$D1/transactions.json"
[ "$(txn_count "$TXN1")" = "1" ] || fail "1: expected 1 transaction, got $(txn_count "$TXN1")"
[ "$(txn_states "$TXN1")" = "committed" ] || fail "1: state was '$(txn_states "$TXN1")'"
[ "$(txn_field "$TXN1" 0 owner)" = "pipeline:txn-multi" ] ||
  fail "1: owner was '$(txn_field "$TXN1" 0 owner)'"
[ "$(txn_field "$TXN1" 0 group)" = "" ] || fail "1: topic-source txn carried a group"
[ "$(txn_parts "$TXN1" 0)" = "out-a:0,out-b:0,st:0" ] ||
  fail "1: participants were '$(txn_parts "$TXN1" 0)', want out-a:0,out-b:0,st:0"
[ "$(txn_committed_offsets "$TXN1")" = "" ] || fail "1: topic-source txn carried offsets"
pass "1. linear multi-sink: both internal topic sinks, state and progress commit in one transaction; plan declares sinks=2"

# A no-op re-run commits nothing; appended input becomes the next transaction.
run_bounded "$WORK/p1/r2.out" "$WORK/p1/r2.err" 300 "$EXE" pipeline run --name txn-multi \
  --data-dir "$D1" --resume --drain
R2=$?
[ "$R2" = "0" ] || { cat "$WORK/p1/r2.err" >&2; fail "1: no-op rerun failed (rc=$R2)"; }
[ "$(txn_count "$TXN1")" = "1" ] || fail "1: no-op rerun created a transaction"
printf 'd\ne\n' > "$WORK/p1/in2.txt"
produce_local "$D1" src "$WORK/p1/in2.txt"
run_bounded "$WORK/p1/r3.out" "$WORK/p1/r3.err" 300 "$EXE" pipeline run --name txn-multi \
  --data-dir "$D1" --resume --drain
R3=$?
[ "$R3" = "0" ] || { cat "$WORK/p1/r3.err" >&2; fail "1: third run failed (rc=$R3)"; }
[ "$(txn_count "$TXN1")" = "2" ] || fail "1: appended input did not create a second transaction"
[ "$(txn_states "$TXN1")" = "committed,committed" ] || fail "1: txn states were '$(txn_states "$TXN1")'"
[ "$(txn_parts "$TXN1" 1)" = "out-a:0,out-b:0,st:0" ] ||
  fail "1: second txn participants were '$(txn_parts "$TXN1" 1)'"
[ "$(local_vals "$D1" out-a --read-committed)" = "a,b,c,d,e" ] ||
  fail "1: out-a after append was '$(local_vals "$D1" out-a --read-committed)'"
[ "$(local_vals "$D1" out-b --read-committed)" = "a,b,c,d,e" ] ||
  fail "1: out-b after append was '$(local_vals "$D1" out-b --read-committed)'"
[ "$(local_vals "$D1" st --read-committed)" = "3,5" ] ||
  fail "1: progress after append was '$(local_vals "$D1" st --read-committed)', want 3,5"
pass "1b. linear multi-sink: no-op rerun commits nothing; appended input is the next transaction and reaches both sinks"

# Stateful fan-out: the same transformed records go to every sink, and the
# operator state row + progress commit with them.
D1S="$WORK/p1/state-data"
mkdir -p "$D1S"
printf 'a\nb\n' > "$WORK/p1/state-in.txt"
produce_local "$D1S" src "$WORK/p1/state-in.txt" --key k
write_multi_stateful_spec "$WORK/p1/stateful.json" txn-multi-state src st out-a out-b
run_bounded "$WORK/p1/s1.out" "$WORK/p1/s1.err" 300 "$EXE" pipeline run --spec "$WORK/p1/stateful.json" \
  --data-dir "$D1S" --resume --drain
RS=$?
[ "$RS" = "0" ] || { cat "$WORK/p1/s1.err" >&2; fail "1: stateful multi-sink run failed (rc=$RS)"; }
[ "$(local_vals "$D1S" out-a --read-committed)" = "1,2" ] ||
  fail "1: stateful out-a was '$(local_vals "$D1S" out-a --read-committed)', want 1,2"
[ "$(local_vals "$D1S" out-b --read-committed)" = "1,2" ] ||
  fail "1: stateful out-b was '$(local_vals "$D1S" out-b --read-committed)', want 1,2"
[ "$(local_kv "$D1S" st '__moonflux_op__/txn-multi-state/0/k' --read-committed)" = "2" ] ||
  fail "1: operator state row wrong"
[ "$(local_kv "$D1S" st __moonflux_progress__ --read-committed)" = "2" ] ||
  fail "1: stateful progress wrong"
[ "$(txn_parts "$D1S/transactions.json" 0)" = "out-a:0,out-b:0,st:0" ] ||
  fail "1: stateful participants were '$(txn_parts "$D1S/transactions.json" 0)'"
pass "1c. linear multi-sink with a stateful operator: output fan-out, operator state and progress commit in one transaction"

# Every sink must be single-partition; a two-partition second sink is refused.
DMP="$WORK/p1/mp-data"
mkdir -p "$DMP"
produce_local "$DMP" src "$WORK/p1/in1.txt"
produce_partitions_local "$DMP" out-b "$WORK/p1/in1.txt" 2
write_multi_spec "$WORK/p1/mp.json" txn-mp src st out-a out-b
expect_run_refusal "1: multi-partition second sink" "$WORK/p1/mp.json" "$DMP" \
  "transactional mode requires a single-partition internal sink topic; out-b has 2 partition(s)" \
  --resume --drain
pass "1d. multi-sink runtime refusal: every sink is checked for a single partition (out-b has 2)"

# =========================================================================
# Leg 2: multi-sink crash matrix (fresh data dir per fault point)
# =========================================================================
for point in after-first-output after-state before-commit after-first-marker after-commit after-markers; do
  D="$WORK/p2/$point"
  mkdir -p "$D"
  printf 'a\nb\nc\n' > "$WORK/p2/in-$point.txt"
  produce_local "$D" src "$WORK/p2/in-$point.txt"
  NAME="txn-mc-$point"
  write_multi_spec "$WORK/p2/$point.json" "$NAME" src st out-a out-b
  crash_run "$WORK/p2/$point.json" "$D" "$point" "$WORK/p2/$point.out" "$WORK/p2/$point.err" --resume --drain
  T="$D/transactions.json"

  case "$point" in
    after-first-output)
      [ -z "$(local_vals "$D" out-a --read-committed)" ] ||
        fail "2: $point: out-a was visible before the commit decision"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] ||
        fail "2: $point: out-b was visible before the commit decision"
      [ -z "$(local_vals "$D" st --read-committed)" ] ||
        fail "2: $point: state was visible before the commit decision"
      [ "$(local_vals "$D" out-a)" = "a,b,c" ] || fail "2: $point: old read out-a lost the partial write"
      [ -z "$(local_vals "$D" out-b)" ] || fail "2: $point: out-b unexpectedly holds data"
      [ "$(txn_states "$T")" = "open" ] || fail "2: $point: state was '$(txn_states "$T")', want open"
      [ "$(txn_parts "$T" 0)" = "out-a:0,out-b:0,st:0" ] ||
        fail "2: $point: participants were '$(txn_parts "$T" 0)'"
      ;;
    after-state|before-commit)
      [ -z "$(local_vals "$D" out-a --read-committed)" ] ||
        fail "2: $point: out-a was visible before the commit decision"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] ||
        fail "2: $point: out-b was visible before the commit decision"
      [ -z "$(local_vals "$D" st --read-committed)" ] ||
        fail "2: $point: state was visible before the commit decision"
      [ "$(local_vals "$D" out-a)" = "a,b,c" ] || fail "2: $point: old read out-a lost the batch"
      [ "$(local_vals "$D" out-b)" = "a,b,c" ] || fail "2: $point: old read out-b lost the batch"
      [ "$(txn_states "$T")" = "open" ] || fail "2: $point: state was '$(txn_states "$T")', want open"
      [ "$(txn_parts "$T" 0)" = "out-a:0,out-b:0,st:0" ] ||
        fail "2: $point: participants were '$(txn_parts "$T" 0)'"
      ;;
    after-first-marker)
      [ "$(local_vals "$D" out-a --read-committed)" = "a,b,c" ] ||
        fail "2: $point: first marked sink was not visible: '$(local_vals "$D" out-a --read-committed)'"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] ||
        fail "2: $point: unmarked out-b became visible"
      [ -z "$(local_vals "$D" st --read-committed)" ] ||
        fail "2: $point: unmarked state became visible"
      [ "$(local_vals "$D" out-a)" = "a,b,c" ] || fail "2: $point: old read out-a changed"
      [ "$(local_vals "$D" out-b)" = "a,b,c" ] || fail "2: $point: old read out-b changed"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: $point: decision was '$(txn_states "$T")', want committed"
      ;;
    after-commit)
      [ -z "$(local_vals "$D" out-a --read-committed)" ] ||
        fail "2: $point: data without a commit marker was visible on out-a"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] ||
        fail "2: $point: data without a commit marker was visible on out-b"
      [ -z "$(local_vals "$D" st --read-committed)" ] ||
        fail "2: $point: state without a commit marker was visible"
      [ "$(local_vals "$D" out-a)" = "a,b,c" ] || fail "2: $point: old read out-a changed"
      [ "$(local_vals "$D" out-b)" = "a,b,c" ] || fail "2: $point: old read out-b changed"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: $point: decision was '$(txn_states "$T")'"
      ;;
    after-markers)
      [ "$(local_vals "$D" out-a --read-committed)" = "a,b,c" ] ||
        fail "2: $point: out-a not visible after all markers"
      [ "$(local_vals "$D" out-b --read-committed)" = "a,b,c" ] ||
        fail "2: $point: out-b not visible after all markers"
      [ "$(local_vals "$D" st --read-committed)" = "3" ] ||
        fail "2: $point: progress was '$(local_vals "$D" st --read-committed)', want 3"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: $point: state was '$(txn_states "$T")'"
      ;;
  esac

  run_bounded "$WORK/p2/$point.r2.out" "$WORK/p2/$point.r2.err" 300 "$EXE" pipeline run \
    --spec "$WORK/p2/$point.json" --data-dir "$D" --resume --drain
  RR=$?
  [ "$RR" = "0" ] || { cat "$WORK/p2/$point.r2.err" >&2; fail "2: $point: recovery run failed (rc=$RR)"; }
  [ "$(local_vals "$D" out-a --read-committed)" = "a,b,c" ] ||
    fail "2: $point: recovered out-a was '$(local_vals "$D" out-a --read-committed)'"
  [ "$(local_vals "$D" out-b --read-committed)" = "a,b,c" ] ||
    fail "2: $point: recovered out-b was '$(local_vals "$D" out-b --read-committed)'"
  [ "$(local_vals "$D" st --read-committed)" = "3" ] ||
    fail "2: $point: recovered progress was '$(local_vals "$D" st --read-committed)', want 3"
  case "$point" in
    after-first-output)
      [ "$(txn_states "$T")" = "aborted,committed" ] ||
        fail "2: $point: states after recovery were '$(txn_states "$T")'"
      [ "$(txn_count "$T")" = "2" ] || fail "2: $point: expected 2 txns after recovery"
      [ "$(local_vals "$D" out-a)" = "a,b,c,a,b,c" ] ||
        fail "2: $point: old read out-a was '$(local_vals "$D" out-a)'"
      [ "$(local_vals "$D" out-b)" = "a,b,c" ] ||
        fail "2: $point: old read out-b was '$(local_vals "$D" out-b)' (aborted attempt wrote only out-a)"
      ;;
    after-state|before-commit)
      [ "$(txn_states "$T")" = "aborted,committed" ] ||
        fail "2: $point: states after recovery were '$(txn_states "$T")'"
      [ "$(txn_count "$T")" = "2" ] || fail "2: $point: expected 2 txns after recovery"
      [ "$(local_vals "$D" out-a)" = "a,b,c,a,b,c" ] ||
        fail "2: $point: old read out-a was '$(local_vals "$D" out-a)'"
      [ "$(local_vals "$D" out-b)" = "a,b,c,a,b,c" ] ||
        fail "2: $point: old read out-b was '$(local_vals "$D" out-b)'"
      ;;
    after-first-marker|after-commit|after-markers)
      [ "$(txn_count "$T")" = "1" ] || fail "2: $point: restart created a transaction ($(txn_count "$T"))"
      [ "$(txn_states "$T")" = "committed" ] || fail "2: $point: states changed to '$(txn_states "$T")'"
      [ "$(local_vals "$D" out-a)" = "a,b,c" ] || fail "2: $point: restart reprocessed out-a"
      [ "$(local_vals "$D" out-b)" = "a,b,c" ] || fail "2: $point: restart reprocessed out-b"
      ;;
  esac
done
pass "2. multi-sink crash matrix: partial writes are hidden and aborted on restart; committed decisions only complete markers (including the mid-marker window)"

# =========================================================================
# Leg 3: transactional DAG (local topic source)
# =========================================================================
D3="$WORK/p3/data"
mkdir -p "$D3"
printf '{"x":1}\n{"x":2}\n{"x":3}\n' > "$WORK/p3/in1.txt"
produce_local "$D3" src "$WORK/p3/in1.txt"
write_dag_spec "$WORK/p3/dag.json" txn-dag topic src "" st out-a out-b out-c

"$EXE" pipeline plan -f "$WORK/p3/dag.json" --data-dir "$D3" > "$WORK/p3/plan.out" 2>&1 ||
  { cat "$WORK/p3/plan.out" >&2; fail "3: DAG plan failed"; }
grep -qxF "$DAG_SEMANTICS" "$WORK/p3/plan.out" ||
  fail "3: DAG semantics line wrong: $(grep '^semantics:' "$WORK/p3/plan.out" || true)"
grep -qxF "$DAG_DETAIL" "$WORK/p3/plan.out" ||
  fail "3: DAG detail line wrong: $(grep '^transactional:' "$WORK/p3/plan.out" || true)"
if grep -qE '^semantics: delivery=at-least-once' "$WORK/p3/plan.out"; then
  fail "3: transactional DAG plan also printed the at-least-once line"
fi
"$EXE" pipeline apply -f "$WORK/p3/dag.json" --data-dir "$D3" > "$WORK/p3/apply.out" 2>&1 ||
  { cat "$WORK/p3/apply.out" >&2; fail "3: DAG apply failed"; }
grep -qF "added task txn-dag:" "$WORK/p3/apply.out" ||
  fail "3: apply did not add txn-dag: $(cat "$WORK/p3/apply.out")"

run_bounded "$WORK/p3/r1.out" "$WORK/p3/r1.err" 300 "$EXE" pipeline run --name txn-dag \
  --data-dir "$D3" --resume --drain
R3=$?
[ "$R3" = "0" ] || { cat "$WORK/p3/r1.err" >&2; fail "3: DAG run failed (rc=$R3)"; }
[ "$(local_vals "$D3" out-a --read-committed)" = '{"x":2},{"x":3}' ] ||
  fail "3: out-a was '$(local_vals "$D3" out-a --read-committed)'"
[ "$(local_vals "$D3" out-b --read-committed)" = '{"x":1}' ] ||
  fail "3: out-b was '$(local_vals "$D3" out-b --read-committed)'"
[ "$(local_vals "$D3" out-c --read-committed)" = '{"x":2},{"x":3},{"x":1}' ] ||
  fail "3: union out-c was '$(local_vals "$D3" out-c --read-committed)'"
[ "$(local_vals "$D3" out-a)" = '{"x":2},{"x":3}' ] || fail "3: old read out-a changed"
[ "$(local_vals "$D3" out-b)" = '{"x":1}' ] || fail "3: old read out-b changed"
[ "$(local_vals "$D3" out-c)" = '{"x":2},{"x":3},{"x":1}' ] || fail "3: old read out-c changed"
[ "$(local_vals "$D3" st --read-committed)" = "3" ] ||
  fail "3: progress was '$(local_vals "$D3" st --read-committed)', want 3"
[ "$(local_kv "$D3" st __moonflux_progress__ --read-committed)" = "3" ] ||
  fail "3: progress state key wrong"
TXN3="$D3/transactions.json"
[ "$(txn_count "$TXN3")" = "1" ] || fail "3: expected 1 DAG txn"
[ "$(txn_states "$TXN3")" = "committed" ] || fail "3: DAG txn state was '$(txn_states "$TXN3")'"
[ "$(txn_field "$TXN3" 0 owner)" = "pipeline:txn-dag" ] || fail "3: DAG txn owner wrong"
[ "$(txn_parts "$TXN3" 0)" = "out-a:0,out-b:0,out-c:0,st:0" ] ||
  fail "3: DAG participants were '$(txn_parts "$TXN3" 0)'"
[ "$(txn_committed_offsets "$TXN3")" = "" ] || fail "3: topic-source DAG txn carried offsets"
pass "3. transactional DAG: branch filters and union merge write per-sink outputs; all three sinks and state become visible in one transaction"

# no-op rerun, then append one hi-branch record
run_bounded "$WORK/p3/r2.out" "$WORK/p3/r2.err" 300 "$EXE" pipeline run --name txn-dag \
  --data-dir "$D3" --resume --drain
R3B=$?
[ "$R3B" = "0" ] || { cat "$WORK/p3/r2.err" >&2; fail "3: DAG no-op rerun failed (rc=$R3B)"; }
[ "$(txn_count "$TXN3")" = "1" ] || fail "3: DAG no-op rerun created a transaction"
printf '{"x":4}\n' > "$WORK/p3/in2.txt"
produce_local "$D3" src "$WORK/p3/in2.txt"
run_bounded "$WORK/p3/r3.out" "$WORK/p3/r3.err" 300 "$EXE" pipeline run --name txn-dag \
  --data-dir "$D3" --resume --drain
R3C=$?
[ "$R3C" = "0" ] || { cat "$WORK/p3/r3.err" >&2; fail "3: DAG append run failed (rc=$R3C)"; }
[ "$(local_vals "$D3" out-a --read-committed)" = '{"x":2},{"x":3},{"x":4}' ] ||
  fail "3: out-a after append was '$(local_vals "$D3" out-a --read-committed)'"
[ "$(local_vals "$D3" out-b --read-committed)" = '{"x":1}' ] ||
  fail "3: out-b after append was '$(local_vals "$D3" out-b --read-committed)'"
[ "$(local_vals "$D3" out-c --read-committed)" = '{"x":2},{"x":3},{"x":1},{"x":4}' ] ||
  fail "3: out-c after append was '$(local_vals "$D3" out-c --read-committed)'"
[ "$(local_vals "$D3" st --read-committed)" = "3,4" ] ||
  fail "3: progress after append was '$(local_vals "$D3" st --read-committed)'"
[ "$(txn_count "$TXN3")" = "2" ] || fail "3: append did not create a second DAG txn"
# The appended batch only hits the hi branch: out-b has no records, so it is
# not a participant of that transaction (the other three are).
[ "$(txn_parts "$TXN3" 1)" = "out-a:0,out-c:0,st:0" ] ||
  fail "3: second DAG participants were '$(txn_parts "$TXN3" 1)'"
pass "3b. transactional DAG: no-op rerun commits nothing; appended input is the next transaction; only non-empty sinks are participants"

# Stateful branches: each branch's counter state is scoped per node and commits
# with every sink and progress in the one transaction.
D3S="$WORK/p3/state-data"
mkdir -p "$D3S"
printf '{"x":1}\n{"x":2}\n{"x":3}\n' > "$WORK/p3/state-in.txt"
produce_local "$D3S" src "$WORK/p3/state-in.txt"
write_dag_stateful_spec "$WORK/p3/dag-state.json" txn-dag-state topic src "" st out-a out-b out-c
run_bounded "$WORK/p3/s1.out" "$WORK/p3/s1.err" 300 "$EXE" pipeline run --spec "$WORK/p3/dag-state.json" \
  --data-dir "$D3S" --resume --drain
R3S=$?
[ "$R3S" = "0" ] || { cat "$WORK/p3/s1.err" >&2; fail "3: stateful DAG run failed (rc=$R3S)"; }
[ "$(local_vals "$D3S" out-a --read-committed)" = "1,1" ] ||
  fail "3: stateful out-a was '$(local_vals "$D3S" out-a --read-committed)', want 1,1"
[ "$(local_vals "$D3S" out-b --read-committed)" = "1" ] ||
  fail "3: stateful out-b was '$(local_vals "$D3S" out-b --read-committed)', want 1"
[ "$(local_vals "$D3S" out-c --read-committed)" = "1,1,1" ] ||
  fail "3: stateful out-c was '$(local_vals "$D3S" out-c --read-committed)', want 1,1,1"
[ "$(local_kv "$D3S" st '__moonflux_op__/txn-dag-state/dag/hi-count/0/2' --read-committed)" = "1" ] ||
  fail "3: hi branch state key for x=2 wrong"
[ "$(local_kv "$D3S" st '__moonflux_op__/txn-dag-state/dag/hi-count/0/3' --read-committed)" = "1" ] ||
  fail "3: hi branch state key for x=3 wrong"
[ "$(local_kv "$D3S" st '__moonflux_op__/txn-dag-state/dag/lo-count/0/1' --read-committed)" = "1" ] ||
  fail "3: lo branch state key for x=1 wrong"
[ "$(local_kv "$D3S" st __moonflux_progress__ --read-committed)" = "3" ] ||
  fail "3: stateful DAG progress wrong"
[ "$(local_vals "$D3S" st --read-committed)" = "1,1,1,3" ] ||
  fail "3: stateful DAG state values were '$(local_vals "$D3S" st --read-committed)', want 1,1,1,3"
[ "$(txn_parts "$D3S/transactions.json" 0)" = "out-a:0,out-b:0,out-c:0,st:0" ] ||
  fail "3: stateful DAG participants were '$(txn_parts "$D3S/transactions.json" 0)'"
pass "3c. stateful transactional DAG: per-branch counter state, every sink and progress commit in one transaction"

# Keyed merge inside the transaction: both branches feed one keyed merge and
# all merged records commit with progress in the same transaction.
D3K="$WORK/p3/keyed-data"
mkdir -p "$D3K"
printf '{"x":1}\n{"x":2}\n' > "$WORK/p3/keyed-in.txt"
produce_local "$D3K" src "$WORK/p3/keyed-in.txt" --key k
cat > "$WORK/p3/keyed.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"txn-dag-keyed"},"spec":{"source":{"type":"topic","name":"src","from":"beginning"},"topic":{"name":"src"},"state":{"topic":"st"},"delivery":{"transactional":true},"graph":{"edge_routing":"all","nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","project":{"x":"payload.x"}}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","project":{"x":"payload.x"}}},{"id":"m","kind":"merge","mode":"keyed"},{"id":"sa","kind":"sink","sink":{"type":"topic","name":"out-a"}}],"edges":[{"from":"$source","to":"a"},{"from":"$source","to":"b"},{"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"sa"}]}}}
JSON
run_bounded "$WORK/p3/k1.out" "$WORK/p3/k1.err" 300 "$EXE" pipeline run --spec "$WORK/p3/keyed.json" \
  --data-dir "$D3K" --resume --drain
R3K=$?
[ "$R3K" = "0" ] || { cat "$WORK/p3/k1.err" >&2; fail "3: keyed merge DAG run failed (rc=$R3K)"; }
[ "$(local_vals "$D3K" out-a --read-committed)" = '{"x":1},{"x":2},{"x":1},{"x":2}' ] ||
  fail "3: keyed merge output was '$(local_vals "$D3K" out-a --read-committed)'"
[ "$(local_vals "$D3K" st --read-committed)" = "2" ] ||
  fail "3: keyed merge progress was '$(local_vals "$D3K" st --read-committed)', want 2"
[ "$(txn_parts "$D3K/transactions.json" 0)" = "out-a:0,st:0" ] ||
  fail "3: keyed merge participants were '$(txn_parts "$D3K/transactions.json" 0)'"
pass "3d. transactional DAG with a keyed merge: both branches merge into one sink and commit with progress in one transaction"

# =========================================================================
# Leg 4: DAG crash matrix (local, stateful branches)
# =========================================================================
for point in after-first-output before-commit after-first-marker after-commit; do
  D="$WORK/p4/$point"
  mkdir -p "$D"
  printf '{"x":1}\n{"x":2}\n' > "$WORK/p4/in-$point.txt"
  produce_local "$D" src "$WORK/p4/in-$point.txt"
  write_dag_stateful_spec "$WORK/p4/$point.json" "txn-dc-$point" topic src "" st out-a out-b out-c
  crash_run "$WORK/p4/$point.json" "$D" "$point" "$WORK/p4/$point.out" "$WORK/p4/$point.err" --resume --drain
  T="$D/transactions.json"
  case "$point" in
    after-first-output)
      [ -z "$(local_vals "$D" out-a --read-committed)" ] || fail "4: $point: out-a was visible"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] || fail "4: $point: out-b was visible"
      [ -z "$(local_vals "$D" out-c --read-committed)" ] || fail "4: $point: out-c was visible"
      [ -z "$(local_vals "$D" st --read-committed)" ] || fail "4: $point: state was visible"
      [ "$(local_vals "$D" out-a)" = "1" ] || fail "4: $point: old read out-a was '$(local_vals "$D" out-a)', want 1"
      [ -z "$(local_vals "$D" out-b)" ] || fail "4: $point: out-b unexpectedly holds data"
      [ -z "$(local_vals "$D" out-c)" ] || fail "4: $point: out-c unexpectedly holds data"
      [ -z "$(local_vals "$D" st)" ] || fail "4: $point: state unexpectedly holds data"
      [ "$(txn_states "$T")" = "open" ] || fail "4: $point: state was '$(txn_states "$T")', want open"
      [ "$(txn_parts "$T" 0)" = "out-a:0,out-b:0,out-c:0,st:0" ] ||
        fail "4: $point: participants were '$(txn_parts "$T" 0)'"
      ;;
    before-commit)
      [ -z "$(local_vals "$D" out-a --read-committed)" ] || fail "4: $point: out-a was visible"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] || fail "4: $point: out-b was visible"
      [ -z "$(local_vals "$D" out-c --read-committed)" ] || fail "4: $point: out-c was visible"
      [ -z "$(local_vals "$D" st --read-committed)" ] || fail "4: $point: state was visible"
      [ "$(local_vals "$D" out-a)" = "1" ] || fail "4: $point: old read out-a was '$(local_vals "$D" out-a)'"
      [ "$(local_vals "$D" out-b)" = "1" ] || fail "4: $point: old read out-b was '$(local_vals "$D" out-b)'"
      [ "$(local_vals "$D" out-c)" = "1,1" ] || fail "4: $point: old read out-c was '$(local_vals "$D" out-c)'"
      [ "$(local_kv "$D" st '__moonflux_op__/txn-dc-before-commit/dag/hi-count/0/2')" = "1" ] ||
        fail "4: $point: old state hi/2 wrong"
      [ "$(local_kv "$D" st __moonflux_progress__)" = "2" ] ||
        fail "4: $point: old progress wrong"
      [ "$(txn_states "$T")" = "open" ] || fail "4: $point: state was '$(txn_states "$T")', want open"
      [ "$(txn_parts "$T" 0)" = "out-a:0,out-b:0,out-c:0,st:0" ] ||
        fail "4: $point: participants were '$(txn_parts "$T" 0)'"
      ;;
    after-first-marker)
      [ "$(local_vals "$D" out-a --read-committed)" = "1" ] ||
        fail "4: $point: first marked sink was not visible: '$(local_vals "$D" out-a --read-committed)'"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] || fail "4: $point: unmarked out-b became visible"
      [ -z "$(local_vals "$D" out-c --read-committed)" ] || fail "4: $point: unmarked out-c became visible"
      [ -z "$(local_vals "$D" st --read-committed)" ] || fail "4: $point: unmarked state became visible"
      [ "$(local_vals "$D" out-a)" = "1" ] || fail "4: $point: old read out-a changed"
      [ "$(local_vals "$D" out-b)" = "1" ] || fail "4: $point: old read out-b changed"
      [ "$(local_vals "$D" out-c)" = "1,1" ] || fail "4: $point: old read out-c changed"
      [ "$(txn_states "$T")" = "committed" ] || fail "4: $point: decision was '$(txn_states "$T")'"
      ;;
    after-commit)
      [ -z "$(local_vals "$D" out-a --read-committed)" ] || fail "4: $point: out-a visible without markers"
      [ -z "$(local_vals "$D" out-b --read-committed)" ] || fail "4: $point: out-b visible without markers"
      [ -z "$(local_vals "$D" out-c --read-committed)" ] || fail "4: $point: out-c visible without markers"
      [ -z "$(local_vals "$D" st --read-committed)" ] || fail "4: $point: state visible without markers"
      [ "$(txn_states "$T")" = "committed" ] || fail "4: $point: decision was '$(txn_states "$T")'"
      ;;
  esac
  run_bounded "$WORK/p4/$point.r2.out" "$WORK/p4/$point.r2.err" 300 "$EXE" pipeline run \
    --spec "$WORK/p4/$point.json" --data-dir "$D" --resume --drain
  RR=$?
  [ "$RR" = "0" ] || { cat "$WORK/p4/$point.r2.err" >&2; fail "4: $point: recovery run failed (rc=$RR)"; }
  [ "$(local_vals "$D" out-a --read-committed)" = "1" ] ||
    fail "4: $point: recovered out-a was '$(local_vals "$D" out-a --read-committed)'"
  [ "$(local_vals "$D" out-b --read-committed)" = "1" ] ||
    fail "4: $point: recovered out-b was '$(local_vals "$D" out-b --read-committed)'"
  [ "$(local_vals "$D" out-c --read-committed)" = "1,1" ] ||
    fail "4: $point: recovered out-c was '$(local_vals "$D" out-c --read-committed)'"
  [ "$(local_vals "$D" st --read-committed)" = "1,1,2" ] ||
    fail "4: $point: recovered state values were '$(local_vals "$D" st --read-committed)', want 1,1,2"
  [ "$(local_kv "$D" st '__moonflux_op__/txn-dc-'$point'/dag/hi-count/0/2' --read-committed)" = "1" ] ||
    fail "4: $point: recovered hi branch state wrong"
  [ "$(local_kv "$D" st '__moonflux_op__/txn-dc-'$point'/dag/lo-count/0/1' --read-committed)" = "1" ] ||
    fail "4: $point: recovered lo branch state wrong"
  [ "$(local_kv "$D" st __moonflux_progress__ --read-committed)" = "2" ] ||
    fail "4: $point: recovered progress wrong"
  case "$point" in
    after-first-output)
      [ "$(txn_count "$T")" = "2" ] || fail "4: $point: expected 2 txns after recovery"
      [ "$(txn_states "$T")" = "aborted,committed" ] ||
        fail "4: $point: states after recovery were '$(txn_states "$T")'"
      [ "$(local_vals "$D" out-a)" = "1,1" ] || fail "4: $point: old out-a was '$(local_vals "$D" out-a)'"
      [ "$(local_vals "$D" out-b)" = "1" ] || fail "4: $point: old out-b was '$(local_vals "$D" out-b)'"
      [ "$(local_vals "$D" out-c)" = "1,1" ] || fail "4: $point: old out-c was '$(local_vals "$D" out-c)'"
      [ "$(local_vals "$D" st)" = "1,1,2" ] || fail "4: $point: old state was '$(local_vals "$D" st)'"
      ;;
    before-commit)
      [ "$(txn_count "$T")" = "2" ] || fail "4: $point: expected 2 txns after recovery"
      [ "$(txn_states "$T")" = "aborted,committed" ] ||
        fail "4: $point: states after recovery were '$(txn_states "$T")'"
      [ "$(local_vals "$D" out-a)" = "1,1" ] || fail "4: $point: old out-a was '$(local_vals "$D" out-a)'"
      [ "$(local_vals "$D" out-b)" = "1,1" ] || fail "4: $point: old out-b was '$(local_vals "$D" out-b)'"
      [ "$(local_vals "$D" out-c)" = "1,1,1,1" ] || fail "4: $point: old out-c was '$(local_vals "$D" out-c)'"
      [ "$(local_vals "$D" st)" = "1,1,2,1,1,2" ] || fail "4: $point: old state was '$(local_vals "$D" st)'"
      ;;
    after-first-marker|after-commit)
      [ "$(txn_count "$T")" = "1" ] || fail "4: $point: restart created a transaction ($(txn_count "$T"))"
      [ "$(txn_states "$T")" = "committed" ] || fail "4: $point: states changed to '$(txn_states "$T")'"
      [ "$(local_vals "$D" out-a)" = "1" ] || fail "4: $point: restart reprocessed out-a"
      [ "$(local_vals "$D" out-b)" = "1" ] || fail "4: $point: restart reprocessed out-b"
      [ "$(local_vals "$D" out-c)" = "1,1" ] || fail "4: $point: restart reprocessed out-c"
      [ "$(local_vals "$D" st)" = "1,1,2" ] || fail "4: $point: old state was '$(local_vals "$D" st)'"
      ;;
  esac
done
pass "4. DAG crash matrix: partial branch writes/states are hidden and aborted on restart; committed decisions only complete markers; state and counters replay exactly once"


# =========================================================================
# Leg 5: cluster RF=2 DAG group source + SC restart/leader moves
# =========================================================================
mkdir -p "$WORK/sc" "$WORK/spu-a" "$WORK/spu-b" "$WORK/p5/ra" "$WORK/p5/rb" "$WORK/p5/rc" "$WORK/p5/rd" "$WORK/p5/re"
start_sc "$WORK/sc.log" 0 || fail "5: sc did not start"
start_spu spu-c5-a "$WORK/spu-a" "$WORK/spu-a.log"
start_spu spu-c5-b "$WORK/spu-b" "$WORK/spu-b.log"
wait_nodes spu-c5-a spu-c5-b || { cat "$WORK/sc.log" >&2; fail "5: spus did not register"; }
A_ADDR="$(spu_addr "$WORK/spu-a.log")"
B_ADDR="$(spu_addr "$WORK/spu-b.log")"
[ -n "$A_ADDR" ] && [ -n "$B_ADDR" ] || fail "5: could not parse spu addresses"
for t in gsrc gout-a gout-b gout-c gst hsrc hout-a hout-b hout-c; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 2 --remote "$SC" > "$WORK/create-$t.out" 2>&1 ||
    { cat "$WORK/create-$t.out" >&2; fail "5: topic create $t failed"; }
done
GSRC_L="$(wait_leader_p gsrc 0)" || fail "5: gsrc has no leader"
printf '{"x":1}\n{"x":2}\n' > "$WORK/p5/in1.txt"
"$EXE" produce --topic gsrc --file "$WORK/p5/in1.txt" --remote "$GSRC_L" > "$WORK/p5/produce1.out" 2>&1 ||
  { cat "$WORK/p5/produce1.out" >&2; fail "5: produce to gsrc failed"; }
write_dag_stateful_spec "$WORK/p5/dag.json" txn-ctag group gsrc g1 gst gout-a gout-b gout-c

# The cluster planner reuses the same parser/plan lines: a remote plan declares
# the transactional graph. (SC-scheduled execution is not a C5a claim; the run
# path is the CLI with --control/--cluster-data.)
"$EXE" pipeline plan --remote "$SC" -f "$WORK/p5/dag.json" > "$WORK/p5/rplan.out" 2>&1 ||
  { cat "$WORK/p5/rplan.out" >&2; fail "5: remote graph plan failed"; }
grep -qxF "$CLUSTER_DAG_SEMANTICS" "$WORK/p5/rplan.out" ||
  fail "5: remote plan graph semantics wrong: $(grep '^semantics:' "$WORK/p5/rplan.out" || true)"
grep -qxF "$CLUSTER_DAG_DETAIL" "$WORK/p5/rplan.out" ||
  fail "5: remote plan graph detail wrong: $(grep '^transactional:' "$WORK/p5/rplan.out" || true)"

# Run to the durable commit decision and die before any marker.
crash_run "$WORK/p5/dag.json" "$WORK/p5/ra" after-commit "$WORK/p5/a.out" "$WORK/p5/a.err" \
  --control "$SC" --cluster-data --drain
GT_A="$(wait_leader_p gout-a 0)" || fail "5: gout-a has no leader"
GT_B="$(wait_leader_p gout-b 0)" || fail "5: gout-b has no leader"
GT_C="$(wait_leader_p gout-c 0)" || fail "5: gout-c has no leader"
GT_S="$(wait_leader_p gst 0)" || fail "5: gst has no leader"
[ -z "$(cluster_vals "$GT_A" gout-a --read-committed)" ] ||
  fail "5: committed-without-marker gout-a was visible"
[ -z "$(cluster_vals "$GT_B" gout-b --read-committed)" ] ||
  fail "5: committed-without-marker gout-b was visible"
[ -z "$(cluster_vals "$GT_C" gout-c --read-committed)" ] ||
  fail "5: committed-without-marker gout-c was visible"
[ -z "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/hi-count/0/2' --read-committed)" ] ||
  fail "5: committed-without-marker state was visible"
[ "$(cluster_vals "$GT_A" gout-a)" = "1" ] || fail "5: old read gout-a was '$(cluster_vals "$GT_A" gout-a)', want 1"
[ "$(cluster_vals "$GT_B" gout-b)" = "1" ] || fail "5: old read gout-b was '$(cluster_vals "$GT_B" gout-b)', want 1"
[ "$(cluster_vals "$GT_C" gout-c)" = "1,1" ] || fail "5: old read gout-c was '$(cluster_vals "$GT_C" gout-c)', want 1,1"
[ "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/hi-count/0/2')" = "1" ] ||
  fail "5: old read of hi branch state wrong"
[ "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/lo-count/0/1')" = "1" ] ||
  fail "5: old read of lo branch state wrong"
PL5="$(probe_list pipeline:txn-ctag)" || fail "5: pre-restart probe list failed"
[ "$(jlen "$PL5" transactions)" = "1" ] || fail "5: expected 1 owner txn before restart: $PL5"
[ "$(jpath "$PL5" transactions.0.state)" = "committed" ] || fail "5: decision was not committed: $PL5"
[ "$(jpath "$PL5" transactions.0.owner)" = "pipeline:txn-ctag" ] || fail "5: owner wrong: $PL5"
[ "$(jpath "$PL5" transactions.0.group)" = "g1" ] || fail "5: group wrong: $PL5"
[ "$(jplen "$PL5" transactions.0.partitions)" = "4" ] || fail "5: expected 4 participants: $PL5"
[ "$(jpath "$PL5" transactions.0.partitions.0.topic)" = "gout-a" ] &&
  [ "$(jpath "$PL5" transactions.0.partitions.1.topic)" = "gout-b" ] &&
  [ "$(jpath "$PL5" transactions.0.partitions.2.topic)" = "gout-c" ] &&
  [ "$(jpath "$PL5" transactions.0.partitions.3.topic)" = "gst" ] ||
  fail "5: participant order was not gout-a,gout-b,gout-c,gst: $PL5"
[ "$(jpath "$PL5" transactions.0.offsets.0.offset)" = "2" ] || fail "5: committed offset wrong: $PL5"
OF5="$(probe_offsets g1)" || fail "5: pre-restart probe offsets failed"
[ "$(jlen "$OF5" offsets)" = "1" ] || fail "5: expected 1 committed offset for g1: $OF5"
[ "$(jpath "$OF5" offsets.0.offset)" = "2" ] || fail "5: committed offset for g1 wrong: $OF5"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "5: groups.json unexpectedly holds committed offsets (T1 says the coordinator transactions do)"

# Wait for every participant's data to reach its follower before the moves, so
# the new leaders' logs hold the batch and only the markers are missing.
for t in gout-a gout-b gout-c gst; do
  case "$t" in
    gout-a) want="1" ;;
    gout-b) want="1" ;;
    gout-c) want="1,1" ;;
    gst) want="1,1" ;;
  esac
  L="$(wait_leader_p "$t" 0)" || fail "5: $t lost its leader"
  F="$B_ADDR"
  [ "$L" = "$B_ADDR" ] && F="$A_ADDR"
  wait_cluster_vals "$F" "$t" "$want" 140 ||
    fail "5: $t data did not replicate to the follower before the move"
done

# SC restart + leader moves for all four participants.
stop_sc
start_sc "$WORK/sc5.log" "$SC_PORT" || fail "5: sc did not restart"
wait_nodes spu-c5-a spu-c5-b || { cat "$WORK/sc5.log" >&2; fail "5: nodes did not re-register after the SC restart"; }
wait_leader_p gsrc 0 > /dev/null || { cat "$WORK/sc5.log" >&2; fail "5: gsrc has no leader after the SC restart"; }
for t in gout-a gout-b gout-c gst; do
  CUR="$(wait_leader_p "$t" 0)" || fail "5: $t has no leader after the SC restart"
  TO="$B_ADDR"
  [ "$CUR" = "$B_ADDR" ] && TO="$A_ADDR"
  MV="$(move_leader "$t" "$TO")" || { printf '%s' "$MV" >&2; fail "5: move-leader $t failed"; }
  wait_leader_is "$t" "$TO" || fail "5: $t leader did not settle on $TO"
done
GT_A="$(wait_leader_p gout-a 0)" || fail "5: gout-a has no leader after moves"
GT_B="$(wait_leader_p gout-b 0)" || fail "5: gout-b has no leader after moves"
GT_C="$(wait_leader_p gout-c 0)" || fail "5: gout-c has no leader after moves"
GT_S="$(wait_leader_p gst 0)" || fail "5: gst has no leader after moves"
[ -z "$(cluster_vals "$GT_A" gout-a --read-committed)" ] ||
  fail "5: new gout-a leader exposed data before the missing marker"
[ -z "$(cluster_vals "$GT_B" gout-b --read-committed)" ] ||
  fail "5: new gout-b leader exposed data before the missing marker"
[ -z "$(cluster_vals "$GT_C" gout-c --read-committed)" ] ||
  fail "5: new gout-c leader exposed data before the missing marker"
[ -z "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/hi-count/0/2' --read-committed)" ] ||
  fail "5: new gst leader exposed state before the missing marker"

# Recovery run: only markers are missing; no batch may rerun.
run_bounded "$WORK/p5/b.out" "$WORK/p5/b.err" 300 "$EXE" pipeline run --spec "$WORK/p5/dag.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p5/rb" --drain
R5=$?
[ "$R5" = "0" ] || { cat "$WORK/p5/b.err" >&2; fail "5: recovery run failed (rc=$R5)"; }
[ "$(cluster_vals "$GT_A" gout-a --read-committed)" = "1" ] ||
  fail "5: recovered gout-a read_committed was '$(cluster_vals "$GT_A" gout-a --read-committed)'"
[ "$(cluster_vals "$GT_B" gout-b --read-committed)" = "1" ] ||
  fail "5: recovered gout-b read_committed was '$(cluster_vals "$GT_B" gout-b --read-committed)'"
[ "$(cluster_vals "$GT_C" gout-c --read-committed)" = "1,1" ] ||
  fail "5: recovered gout-c read_committed was '$(cluster_vals "$GT_C" gout-c --read-committed)'"
[ "$(cluster_vals "$GT_A" gout-a)" = "1" ] ||
  fail "5: recovery reprocessed gout-a: old read '$(cluster_vals "$GT_A" gout-a)'"
[ "$(cluster_vals "$GT_B" gout-b)" = "1" ] ||
  fail "5: recovery reprocessed gout-b: old read '$(cluster_vals "$GT_B" gout-b)'"
[ "$(cluster_vals "$GT_C" gout-c)" = "1,1" ] ||
  fail "5: recovery reprocessed gout-c: old read '$(cluster_vals "$GT_C" gout-c)'"
# A group source keeps progress in the coordinator offsets, so the state
# topic holds only the two branch counter rows (no progress row).
[ "$(cluster_vals "$GT_S" gst --read-committed)" = "1,1" ] ||
  fail "5: recovered state values were '$(cluster_vals "$GT_S" gst --read-committed)', want 1,1"
[ "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/hi-count/0/2' --read-committed)" = "1" ] ||
  fail "5: recovered hi branch state wrong"
[ "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/lo-count/0/1' --read-committed)" = "1" ] ||
  fail "5: recovered lo branch state wrong"
PL5B="$(probe_list pipeline:txn-ctag)" || fail "5: post-recovery probe list failed"
[ "$(jlen "$PL5B" transactions)" = "1" ] || fail "5: recovery created a transaction: $PL5B"
[ "$(jpath "$PL5B" transactions.0.state)" = "committed" ] || fail "5: recovered txn state wrong: $PL5B"
[ "$(jpath "$PL5B" transactions.0.offsets.0.offset)" = "2" ] || fail "5: recovered offset wrong: $PL5B"
OF5B="$(probe_offsets g1)" || fail "5: post-recovery probe offsets failed"
[ "$(jpath "$OF5B" offsets.0.offset)" = "2" ] || fail "5: recovered committed offset wrong: $OF5B"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "5: groups.json unexpectedly holds committed offsets after recovery"

# Append x=3 (hi branch) and resume from the coordinator offset: one new txn.
GSRC_L="$(wait_leader_p gsrc 0)" || fail "5: gsrc lost its leader"
printf '{"x":3}\n' > "$WORK/p5/in2.txt"
"$EXE" produce --topic gsrc --file "$WORK/p5/in2.txt" --remote "$GSRC_L" > "$WORK/p5/produce2.out" 2>&1 ||
  { cat "$WORK/p5/produce2.out" >&2; fail "5: second produce failed"; }
run_bounded "$WORK/p5/c.out" "$WORK/p5/c.err" 300 "$EXE" pipeline run --spec "$WORK/p5/dag.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p5/rc" --drain
R5B=$?
[ "$R5B" = "0" ] || { cat "$WORK/p5/c.err" >&2; fail "5: append run failed (rc=$R5B)"; }
[ "$(cluster_vals "$GT_A" gout-a --read-committed)" = "1,1" ] ||
  fail "5: gout-a after append was '$(cluster_vals "$GT_A" gout-a --read-committed)'"
[ "$(cluster_vals "$GT_B" gout-b --read-committed)" = "1" ] ||
  fail "5: gout-b after append was '$(cluster_vals "$GT_B" gout-b --read-committed)'"
[ "$(cluster_vals "$GT_C" gout-c --read-committed)" = "1,1,1" ] ||
  fail "5: gout-c after append was '$(cluster_vals "$GT_C" gout-c --read-committed)'"
[ "$(cluster_vals "$GT_S" gst --read-committed)" = "1,1,1" ] ||
  fail "5: state after append was '$(cluster_vals "$GT_S" gst --read-committed)', want 1,1,1"
[ "$(cluster_kv "$GT_S" gst '__moonflux_op__/txn-ctag/dag/hi-count/0/3' --read-committed)" = "1" ] ||
  fail "5: appended hi branch state key for x=3 wrong"
[ "$(cluster_vals "$GT_S" gst)" = "1,1,1" ] ||
  fail "5: old read of state after append was '$(cluster_vals "$GT_S" gst)'"
PL5C="$(probe_list pipeline:txn-ctag)" || fail "5: post-append probe list failed"
[ "$(jlen "$PL5C" transactions)" = "2" ] || fail "5: expected 2 txns after append: $PL5C"
[ "$(jpath "$PL5C" transactions.1.state)" = "committed" ] || fail "5: appended txn not committed: $PL5C"
[ "$(jpath "$PL5C" transactions.1.offsets.0.offset)" = "3" ] || fail "5: appended offset wrong: $PL5C"
OF5C="$(probe_offsets g1)" || fail "5: post-append probe offsets failed"
[ "$(jpath "$OF5C" offsets.0.offset)" = "3" ] || fail "5: committed offset after append wrong: $OF5C"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "5: groups.json unexpectedly holds committed offsets after append"
pass "5. cluster RF=2 transactional DAG: stateful group source commits three sinks + state + offset 2; SC restart + four leader moves recover all markers without reprocessing; append resumes and commits offset 3"

# Stateless DAG without a state topic: only the three sink topics participate.
HSRC_L="$(wait_leader_p hsrc 0)" || fail "5b: hsrc has no leader"
printf '{"x":1}\n{"x":2}\n' > "$WORK/p5/pin.txt"
"$EXE" produce --topic hsrc --file "$WORK/p5/pin.txt" --remote "$HSRC_L" > "$WORK/p5/plainproduce.out" 2>&1 ||
  { cat "$WORK/p5/plainproduce.out" >&2; fail "5b: produce to hsrc failed"; }
write_dag_spec "$WORK/p5/plain.json" txn-cplain group hsrc g2 "" hout-a hout-b hout-c
run_bounded "$WORK/p5/d.out" "$WORK/p5/d.err" 300 "$EXE" pipeline run --spec "$WORK/p5/plain.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p5/rd" --drain
R5C=$?
[ "$R5C" = "0" ] || { cat "$WORK/p5/d.err" >&2; fail "5b: stateless DAG run failed (rc=$R5C)"; }
HA_L="$(wait_leader_p hout-a 0)" || fail "5b: hout-a has no leader"
HB_L="$(wait_leader_p hout-b 0)" || fail "5b: hout-b has no leader"
HC_L="$(wait_leader_p hout-c 0)" || fail "5b: hout-c has no leader"
[ "$(cluster_vals "$HA_L" hout-a --read-committed)" = '{"x":2}' ] ||
  fail "5b: hout-a was '$(cluster_vals "$HA_L" hout-a --read-committed)'"
[ "$(cluster_vals "$HB_L" hout-b --read-committed)" = '{"x":1}' ] ||
  fail "5b: hout-b was '$(cluster_vals "$HB_L" hout-b --read-committed)'"
[ "$(cluster_vals "$HC_L" hout-c --read-committed)" = '{"x":2},{"x":1}' ] ||
  fail "5b: hout-c was '$(cluster_vals "$HC_L" hout-c --read-committed)'"
[ "$(cluster_vals "$HA_L" hout-a)" = '{"x":2}' ] || fail "5b: old read hout-a changed"
PLP="$(probe_list pipeline:txn-cplain)" || fail "5b: probe list failed"
[ "$(jlen "$PLP" transactions)" = "1" ] || fail "5b: expected 1 stateless DAG txn: $PLP"
[ "$(jpath "$PLP" transactions.0.state)" = "committed" ] || fail "5b: txn not committed: $PLP"
[ "$(jpath "$PLP" transactions.0.group)" = "g2" ] || fail "5b: group wrong: $PLP"
[ "$(jplen "$PLP" transactions.0.partitions)" = "3" ] ||
  fail "5b: state participant should be absent (3 sinks only): $PLP"
[ "$(jpath "$PLP" transactions.0.partitions.0.topic)" = "hout-a" ] &&
  [ "$(jpath "$PLP" transactions.0.partitions.1.topic)" = "hout-b" ] &&
  [ "$(jpath "$PLP" transactions.0.partitions.2.topic)" = "hout-c" ] ||
  fail "5b: sink participants wrong: $PLP"
OF5D="$(probe_offsets g2)" || fail "5b: probe offsets failed"
[ "$(jpath "$OF5D" offsets.0.offset)" = "2" ] || fail "5b: committed offset for g2 wrong: $OF5D"
[ "$(group_committed_count "$WORK/sc/groups.json")" = "0" ] ||
  fail "5b: groups.json unexpectedly holds committed offsets"
pass "5b. stateless transactional DAG without a state topic: only its three sink topics join the transaction; group offsets commit at 2"

# A stateful DAG without a state topic fails closed before any transaction.
write_dag_stateful_spec "$WORK/p5/stateful-nostate.json" txn-cstate-no group hsrc g3 "" hout-a hout-b hout-c
run_bounded "$WORK/p5/e.out" "$WORK/p5/e.err" 300 "$EXE" pipeline run --spec "$WORK/p5/stateful-nostate.json" \
  --control "$SC" --cluster-data --data-dir "$WORK/p5/re" --drain
R5E=$?
[ "$R5E" != "0" ] || { cat "$WORK/p5/e.err" >&2; fail "5c: a stateful transactional DAG without a state topic succeeded"; }
grep -qF "needs a state topic" "$WORK/p5/e.err" ||
  { tail -5 "$WORK/p5/e.err" >&2; fail "5c: refusal did not name the missing state topic"; }
PLN="$(probe_list pipeline:txn-cstate-no)" || fail "5c: probe list failed"
[ "$(jlen "$PLN" transactions)" = "0" ] ||
  fail "5c: a transaction was created for a stateful DAG without state: $PLN"
[ "$(cluster_vals "$HA_L" hout-a --read-committed)" = '{"x":2}' ] || fail "5c: hout-a changed"
[ "$(cluster_vals "$HB_L" hout-b --read-committed)" = '{"x":1}' ] || fail "5c: hout-b changed"
[ "$(cluster_vals "$HC_L" hout-c --read-committed)" = '{"x":2},{"x":1}' ] || fail "5c: hout-c changed"
[ "$(cluster_vals "$HA_L" hout-a)" = '{"x":2}' ] || fail "5c: old read hout-a changed"
pass "5c. stateful transactional DAG without a state topic fails closed before any transaction; sinks are unchanged"

# =========================================================================
# Leg 6: contract guard
# =========================================================================
mkdir -p "$WORK/guard"
python3 - "$WORK/guard" <<'PY'
import copy, json, os, sys
work = sys.argv[1]
def w(name, doc):
    json.dump(doc, open(os.path.join(work, name + ".json"), "w"))
plain_linear = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "plain-linear"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "t"},
        "state": {"topic": "st"},
        "sink": {"type": "stdout"},
    },
}
w("plain-linear", plain_linear)
plain_graph = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "plain-graph"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "t"},
        "graph": {
            "edge_routing": "all",
            "nodes": [
                {"id": "sink-a", "kind": "sink", "sink": {"type": "topic", "name": "out-a"}},
                {"id": "sink-b", "kind": "sink", "sink": {"type": "topic", "name": "out-b"}},
            ],
            "edges": [{"from": "$source", "to": "sink-a"}, {"from": "$source", "to": "sink-b"}],
        },
    },
}
w("plain-graph", plain_graph)
# C4 single-sink shape
c4 = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline", "metadata": {"name": "c4"},
      "spec": {"source": {"type": "topic", "name": "src", "from": "beginning"},
               "topic": {"name": "src"}, "state": {"topic": "st"},
               "sink": {"type": "topic", "name": "out"},
               "delivery": {"transactional": True}}}
w("c4", c4)
base = {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline", "metadata": {"name": "multi"},
        "spec": {"source": {"type": "topic", "name": "src", "from": "beginning"},
                 "topic": {"name": "src"}, "state": {"topic": "st"},
                 "sinks": [{"type": "topic", "name": "out-a"}, {"type": "topic", "name": "out-b"}],
                 "delivery": {"transactional": True}}}
w("multi", base)
d = copy.deepcopy(base); d["spec"]["sinks"] = [{"type": "topic", "name": "out-a"}, {"type": "stdout"}]; w("mixed-sinks", d)
d = copy.deepcopy(base); d["spec"]["sinks"] = [{"type": "topic", "name": "out-a"}, {"type": "topic", "name": "out-a"}]; w("dup-sinks", d)
d = copy.deepcopy(base); d["spec"]["sinks"] = [{"type": "topic", "name": "out-a"}, {"type": "topic", "name": "src"}]; w("source-sink", d)
d = copy.deepcopy(base); d["spec"]["state"] = {"topic": "out-b"}; w("state-sink", d)
# graph transactional shapes
def graph_base(name, nodes, edges, extra_spec=None, graph_extra=None):
    spec = {"source": {"type": "topic", "name": "src", "from": "beginning"},
            "topic": {"name": "src"}, "state": {"topic": "st"},
            "delivery": {"transactional": True},
            "graph": {"edge_routing": "all", "nodes": nodes, "edges": edges}}
    if extra_spec:
        spec.update(extra_spec)
    if graph_extra:
        spec["graph"].update(graph_extra)
    return {"apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline", "metadata": {"name": name}, "spec": spec}
sink_a = {"id": "sink-a", "kind": "sink", "sink": {"type": "topic", "name": "out-a"}}
w("graph-dlq", graph_base("graph-dlq", [sink_a], [{"from": "$source", "to": "sink-a"}], None, {"on_no_match": "dead_letter"}))
w("graph-dlq-topic", graph_base("graph-dlq-topic", [sink_a], [{"from": "$source", "to": "sink-a"}], {"dead_letter": {"topic": "gdlq"}}, {"on_no_match": "dead_letter"}))
w("graph-lanes", graph_base("graph-lanes", [sink_a], [{"from": "$source", "to": "sink-a"}], None, {"partitions": 2}))
stdout_node = {"id": "sink-a", "kind": "sink", "sink": {"type": "stdout"}}
w("graph-stdout", graph_base("graph-stdout", [stdout_node], [{"from": "$source", "to": "sink-a"}]))
join_node = {"id": "join", "kind": "transform", "transform": {"type": "join", "right": "lookup", "how": "inner", "on": "left.payload.id == right.payload.id", "window_ms": 1000, "left_key": "payload.id", "right_key": "payload.id", "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"}}
w("graph-join", graph_base("graph-join", [join_node, sink_a], [{"from": "$source", "to": "join"}, {"from": "join", "to": "sink-a"}], {"sources": {"lookup": {"type": "topic", "name": "lookup", "from": "beginning"}}}))
asof_node = {"id": "asof", "kind": "transform", "transform": {"type": "as-of", "id": "lookup", "table": "prices", "probe_key": "payload.k", "table_key": "payload.k", "probe_time_field": "t", "table_time_field": "t", "max_versions": 8}}
w("graph-asof", graph_base("graph-asof", [asof_node, sink_a], [{"from": "$source", "to": "asof"}, {"from": "asof", "to": "sink-a"}], {"sources": {"prices": {"type": "topic", "name": "prices", "from": "beginning"}}}))
callout_node = {"id": "call", "kind": "transform", "transform": {"type": "callout", "method": "GET", "url": "http://127.0.0.1:1/x", "mode": "live"}}
w("graph-callout", graph_base("graph-callout", [callout_node, sink_a], [{"from": "$source", "to": "call"}, {"from": "call", "to": "sink-a"}]))
w("graph-watermark", graph_base("graph-watermark", [sink_a], [{"from": "$source", "to": "sink-a"}], {"watermark": {"idle_ms": 100}}))
d = graph_base("graph-outbox", [sink_a], [{"from": "$source", "to": "sink-a"}]); d["spec"]["delivery"] = {"transactional": True, "outbox": True}; w("graph-outbox", d)
d = graph_base("graph-state-sink", [sink_a], [{"from": "$source", "to": "sink-a"}]); d["spec"]["state"] = {"topic": "out-a"}; w("graph-state-sink", d)
barrier_nodes = [
    {"id": "a", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x >= 0"}},
    {"id": "b", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x < 0"}},
    {"id": "merge", "kind": "merge", "mode": "barrier"},
    sink_a,
]
w("graph-barrier", graph_base(
    "graph-barrier", barrier_nodes,
    [{"from": "$source", "to": "a"}, {"from": "$source", "to": "b"},
     {"from": "a", "to": "merge"}, {"from": "b", "to": "merge"},
     {"from": "merge", "to": "sink-a"}]))
PY

# default policy lines are byte-identical
"$EXE" pipeline plan -f "$WORK/guard/plain-linear.json" --data-dir "$WORK/guard/data" > "$WORK/guard/plain-linear.plan" 2>&1 ||
  { cat "$WORK/guard/plain-linear.plan" >&2; fail "6: plain linear plan failed"; }
grep -qxF "$LEGACY_SEMANTICS" "$WORK/guard/plain-linear.plan" ||
  fail "6: legacy linear semantics line changed: $(grep '^semantics:' "$WORK/guard/plain-linear.plan" || true)"
"$EXE" pipeline plan -f "$WORK/guard/plain-graph.json" --data-dir "$WORK/guard/data" > "$WORK/guard/plain-graph.plan" 2>&1 ||
  { cat "$WORK/guard/plain-graph.plan" >&2; fail "6: plain graph plan failed"; }
grep -qxF "$PLAIN_GRAPH_SEMANTICS" "$WORK/guard/plain-graph.plan" ||
  fail "6: default graph semantics line changed: $(grep '^semantics:' "$WORK/guard/plain-graph.plan" || true)"
if grep -q '^transactional:' "$WORK/guard/plain-graph.plan"; then
  fail "6: a non-transactional graph printed the transactional detail line"
fi

# C4 single-sink lines stay exact; multi-sink and DAG lines are exact.
"$EXE" pipeline plan -f "$WORK/guard/c4.json" --data-dir "$WORK/guard/data" > "$WORK/guard/c4.plan" 2>&1 ||
  { cat "$WORK/guard/c4.plan" >&2; fail "6: C4 plan failed"; }
grep -qxF "$C4_SEMANTICS" "$WORK/guard/c4.plan" ||
  fail "6: C4 semantics line changed: $(grep '^semantics:' "$WORK/guard/c4.plan" || true)"
grep -qxF "$C4_DETAIL" "$WORK/guard/c4.plan" ||
  fail "6: C4 detail line changed: $(grep '^transactional:' "$WORK/guard/c4.plan" || true)"
"$EXE" pipeline plan -f "$WORK/guard/multi.json" --data-dir "$WORK/guard/data" > "$WORK/guard/multi.plan" 2>&1 ||
  { cat "$WORK/guard/multi.plan" >&2; fail "6: multi-sink plan failed"; }
grep -qxF "$MULTI_SEMANTICS" "$WORK/guard/multi.plan" ||
  fail "6: multi-sink semantics line changed"
grep -qxF "$DAG_SEMANTICS" "$WORK/p3/plan.out" ||
  fail "6: DAG semantics line changed"

# refusals by name
check_plan_refusal mixed-sinks "transactional mode supports only internal topic sinks"
check_plan_refusal dup-sinks "transactional mode requires distinct sink topics"
check_plan_refusal source-sink "transactional mode cannot read and write the same topic"
check_plan_refusal state-sink "transactional mode requires the state topic and sink topic to differ"
check_plan_refusal graph-dlq "does not write dead letters; graph on_no_match must be drop" '$.spec.graph.on_no_match: [unsupported-transactional]'
check_plan_refusal graph-dlq-topic "does not include dead-letter writes"
check_plan_refusal graph-lanes "supports single-lane graphs only; graph.partitions must be 1" '$.spec.graph.partitions: [unsupported-transactional]'
check_plan_refusal graph-stdout "supports only internal topic sinks"
check_plan_refusal graph-join "does not support join transforms"
check_plan_refusal graph-asof "does not support as-of transforms"
check_plan_refusal graph-callout "does not include host HTTP callouts"
check_plan_refusal graph-watermark "does not support watermark policies yet"
check_plan_refusal graph-outbox "replaces delivery.outbox"
check_plan_refusal graph-state-sink "requires the state topic and sink topic to differ"
check_plan_refusal graph-barrier "persistent barrier merges" '$.spec.graph.nodes: [unsupported-transactional]'

# an unsupported spec is never applied
mkdir -p "$WORK/guard/apply-data"
if "$EXE" pipeline apply -f "$WORK/guard/graph-dlq.json" --data-dir "$WORK/guard/apply-data" > "$WORK/guard/apply.out" 2>&1; then
  fail "6: a transactional graph with DLQ was applied"
fi
grep -qF "[unsupported-transactional]" "$WORK/guard/apply.out" ||
  fail "6: apply refusal did not carry the transactional code: $(cat "$WORK/guard/apply.out")"
[ ! -e "$WORK/guard/apply-data/topology.json" ] ||
  fail "6: a refused transactional graph apply wrote topology.json"
pass "6. contract guard: default linear/graph lines unchanged; C4 single-sink lines exact; multi-sink and DAG declarations exact; every remaining unsupported shape refused by name and never applied"

echo "E2E-P232-EOS-TRANSACTIONAL-MULTI-SINK-DAG: $PASS passed"
