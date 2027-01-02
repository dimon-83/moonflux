#!/bin/bash
# E2E-P233-KAFKA-TRANSACTIONS: C5b — the Kafka transactional boundary.
#
# C5b adds the Kafka transaction API to the Kafka connector and a
# read_committed Fetch to the Kafka source. It is a connector boundary, not
# one atomic transaction with Moonflux's own: without a 2PC the two systems
# do not share a commit point (README decision 344).
#
#   - sink  ?acks=all&transactional=true&transactional_id=ID: each flush is
#     one Kafka transaction: InitProducerId(transactional_id) ->
#     AddPartitionsToTxn -> Produce v3 with the transactional_id field and
#     batch attribute bit 4 -> EndTxn(commit). The batch is stored but only
#     read_committed (or a later commit) exposes it.
#   - source ?isolation=read_committed: Fetch v4 isolation_level=1. The
#     broker hides aborted and open transactional batches; the default
#     (read_uncommitted) still returns them.
#
# Fault legs (fixture flags in scripts/kafka_test_broker.py, not product
# behavior):
#   --reject-txn-produce-once     append into the open txn, answer error 45
#   --drop-first-produce-response append into the open txn, close unreplied
#   --drop-first-endtxn-response  apply the commit, close unreplied
#   --fence-txn-produce-once      bump the epoch, answer the Produce with 47
#   --hide-txn-apis               an older broker without 24/26
#
#   1. sink commit: InitProducerId(txn) -> AddPartitionsToTxn -> transactional
#      Produce -> EndTxn(commit); 3 records stored once; the source reads them
#      under read_committed and under the default uncommitted read.
#   2. broker rejects after append (45): EndTxn(abort), then a new epoch
#      re-sends the batch and commits it; read_committed sees 3, the default
#      read sees the 3 aborted records plus the 3 committed ones.
#   3. dropped Produce response: the retry re-initializes (epoch+1, the broker
#      aborts the open transaction), resends, commits; read_committed 3,
#      default read 6.
#   4. dropped EndTxn commit response: the sink reconnects WITHOUT
#      InitProducerId and repeats EndTxn with the same producer id/epoch (the
#      coordinator answers "repeated"); one Produce, one commit, 3 records
#      under both reads — no duplicate.
#   5. fencing (47): the sink stops until restart (no further requests, no
#      commit, no records); a restarted run re-initializes with a newer epoch
#      and commits once.
#   6. refusals: transactional/isolation URL shape and role at apply; a broker
#      that does not advertise AddPartitionsToTxn v0 refused by name at
#      connect, while a plain kafka sink still works against it.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p233.XXXXXX)"
PASS=0
PIDS=""
PORT_A="${MOONFLUX_P233_PORT_A:-21210}"
PORT_B="${MOONFLUX_P233_PORT_B:-21211}"
PORT_C="${MOONFLUX_P233_PORT_C:-21212}"
PORT_D="${MOONFLUX_P233_PORT_D:-21213}"
PORT_E="${MOONFLUX_P233_PORT_E:-21214}"
PORT_F="${MOONFLUX_P233_PORT_F:-21215}"
WAIT_TENTHS="${MOONFLUX_P233_WAIT:-240}"
fail() { echo "E2E-P233-KAFKA-TRANSACTIONS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P233-KAFKA-TRANSACTIONS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in $PIDS; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the fixture"
for port in "$PORT_A" "$PORT_B" "$PORT_C" "$PORT_D" "$PORT_E" "$PORT_F"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use"
  fi
done

# ---------------------------------------------------------------------------
# Bounded helpers. Every background child is in PIDS and reaped by cleanup.
# ---------------------------------------------------------------------------
wait_file() { # file text tenths
  local file=$1 text=$2 max=${3:-200} i=0
  while [ "$i" -lt "$max" ]; do
    grep -qF -- "$text" "$file" 2>/dev/null && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

wait_lines() { # file count tenths
  local file=$1 want=$2 max=${3:-200} i=0
  while [ "$i" -lt "$max" ]; do
    [ "$(wc -l < "$file" 2>/dev/null | tr -d ' ')" -ge "$want" ] && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

start_broker() { # port log [broker args...]
  local port=$1 log=$2
  shift 2
  python3 "$ROOT/scripts/kafka_test_broker.py" --listen "127.0.0.1:$port" \
    --topic out "$@" > "$log" 2>&1 &
  local pid=$!
  PIDS="$PIDS $pid"
  local i=0
  while [ "$i" -lt 60 ]; do
    lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1 && return 0
    sleep 0.1
    i=$((i + 1))
  done
  cat "$log" >&2
  fail "the test broker never listened on $port"
}

write_publish() { # spec name port [url-query]
  local spec=$1 name=$2 port=$3 query=${4:-acks=all&transactional=true&transactional_id=tx-$2}
  python3 - "$spec" "$name" "$port" "$query" "$WORK/in.txt" <<'PY'
import json, sys
path, name, port, query, infile = sys.argv[1:6]
doc = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": infile},
        "topic": {"name": "p233-in"},
        "sink": {"type": "kafka",
                 "url": "kafka://127.0.0.1:%s/out?%s" % (port, query)},
    },
}
json.dump(doc, open(path, "w"))
PY
}

run_sink() { # tag spec name data-dir max-tenths -> exit code
  local tag=$1 spec=$2 name=$3 d=$4 max=${5:-$WAIT_TENTHS}
  mkdir -p "$d"
  "$EXE" pipeline apply -f "$spec" --data-dir "$d" > "$WORK/$tag.apply" 2>&1 ||
    { cat "$WORK/$tag.apply" >&2; fail "$tag: pipeline apply failed"; }
  "$EXE" pipeline run --name "$name" --data-dir "$d" \
    > "$WORK/$tag.out" 2> "$WORK/$tag.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  local i=0
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$i" -ge "$max" ]; then
      kill -9 "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      return 124
    fi
    sleep 0.1
    i=$((i + 1))
  done
  wait "$pid" 2>/dev/null
  return $?
}

start_sink() { # tag spec name data-dir -> pid
  local tag=$1 spec=$2 name=$3 d=$4
  mkdir -p "$d"
  "$EXE" pipeline apply -f "$spec" --data-dir "$d" > "$WORK/$tag.apply" 2>&1 ||
    { cat "$WORK/$tag.apply" >&2; fail "$tag: pipeline apply failed"; }
  "$EXE" pipeline run --name "$name" --data-dir "$d" \
    > "$WORK/$tag.out" 2> "$WORK/$tag.err" &
  local pid=$!
  PIDS="$PIDS $pid"
  echo "$pid"
}

stop_pid() { # pid
  local pid=$1
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

read_topic() { # tag port isolation(empty|read_committed) want-lines
  local tag=$1 port=$2 iso=$3 want=$4
  local spec="$WORK/read-$tag.json" d="$WORK/read-$tag-data"
  local out="$WORK/read-$tag.out" err="$WORK/read-$tag.err"
  mkdir -p "$d"
  local url="kafka://127.0.0.1:$port/out?from=earliest"
  if [ -n "$iso" ]; then
    url="$url&isolation=$iso"
  fi
  python3 - "$spec" "p233-read-$tag" "$url" <<'PY'
import json, sys
path, name, url = sys.argv[1:4]
doc = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "kafka", "url": url},
        "topic": {"name": "p233-read"},
        "sink": {"type": "stdout"},
    },
}
json.dump(doc, open(path, "w"))
PY
  "$EXE" pipeline apply -f "$spec" --data-dir "$d" > "$WORK/read-$tag.apply" 2>&1 ||
    { cat "$WORK/read-$tag.apply" >&2; fail "$tag: read spec apply failed"; }
  "$EXE" pipeline run --name "p233-read-$tag" --data-dir "$d" \
    > "$out" 2> "$err" &
  local pid=$!
  PIDS="$PIDS $pid"
  wait_lines "$out" "$want" 100 || true
  # a streaming source never exits on its own; give the last batch a moment,
  # then stop it
  sleep 0.6
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

# Three records, one batch: file sources pull once.
printf 'a\nb\nc\n' > "$WORK/in.txt"
THREE="$(printf 'a\nb\nc')"
SIX="$(printf 'a\nb\nc\na\nb\nc')"

# =========================================================================
# Leg 1: a transactional Kafka sink commits one transaction per flush
# =========================================================================
start_broker "$PORT_A" "$WORK/broker-a.log" --facts "$WORK/a.facts" \
  --received "$WORK/a.received"
write_publish "$WORK/a.json" "p233-a" "$PORT_A"
run_sink "a" "$WORK/a.json" "p233-a" "$WORK/a-data" || {
  cat "$WORK/a.err" >&2
  cat "$WORK/a.facts" >&2
  fail "1: the transactional sink run failed"
}
grep -qE '^initproducer-txn id=[0-9]+ txn=tx-p233-a epoch=0$' "$WORK/a.facts" ||
  { cat "$WORK/a.facts" >&2; fail "1: InitProducerId did not carry transactional_id=tx-p233-a"; }
grep -qE '^addpartitions txn=tx-p233-a producer=[0-9]+ epoch=0 partition=out\[0\] error=0$' "$WORK/a.facts" ||
  { cat "$WORK/a.facts" >&2; fail "1: AddPartitionsToTxn for out[0] is missing"; }
grep -qE '^produce topic=out partition=0 acks=-1 records=3 base=0 crc=ok codec=none stored=none txn=tx-p233-a state=open$' "$WORK/a.facts" ||
  { cat "$WORK/a.facts" >&2; fail "1: the Produce did not carry acks=-1, the txn id and an open transactional batch"; }
grep -qE '^endtxn txn=tx-p233-a producer=[0-9]+ epoch=0 committed=1 state=committed$' "$WORK/a.facts" ||
  { cat "$WORK/a.facts" >&2; fail "1: EndTxn(commit) is missing"; }
[ "$(wc -l < "$WORK/a.received" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/a.received" >&2; fail "1: the broker did not store the 3 records once"; }
read_topic "a-rc" "$PORT_A" "read_committed" 3
[ "$(cat "$WORK/read-a-rc.out")" = "$THREE" ] ||
  { cat "$WORK/read-a-rc.out" >&2; fail "1: read_committed delivered '$(cat "$WORK/read-a-rc.out")'"; }
read_topic "a-ru" "$PORT_A" "" 3
[ "$(cat "$WORK/read-a-ru.out")" = "$THREE" ] ||
  { cat "$WORK/read-a-ru.out" >&2; fail "1: the default read delivered '$(cat "$WORK/read-a-ru.out")'"; }
pass "1. transactional sink: InitProducerId(txn) -> AddPartitionsToTxn -> transactional Produce -> EndTxn(commit); 3 records stored once and visible under read_committed and the default read"

# =========================================================================
# Leg 2: broker rejects after the append (45): abort, new epoch, commit once
# =========================================================================
start_broker "$PORT_B" "$WORK/broker-b.log" --facts "$WORK/b.facts" \
  --received "$WORK/b.received" --reject-txn-produce-once
write_publish "$WORK/b.json" "p233-b" "$PORT_B"
run_sink "b" "$WORK/b.json" "p233-b" "$WORK/b-data" || {
  cat "$WORK/b.err" >&2
  cat "$WORK/b.facts" >&2
  fail "2: the sink did not recover from the rejected transactional Produce"
}
grep -qE '^produce rejected-after-append producer=[0-9]+ epoch=0 seq=0 base=0 error=45$' "$WORK/b.facts" ||
  { cat "$WORK/b.facts" >&2; fail "2: the broker never rejected a transactional Produce after appending it"; }
grep -qE '^endtxn txn=tx-p233-b producer=[0-9]+ epoch=0 committed=0 state=aborted$' "$WORK/b.facts" ||
  { cat "$WORK/b.facts" >&2; fail "2: the sink did not abort the open Kafka transaction"; }
grep -qE '^initproducer-txn id=[0-9]+ txn=tx-p233-b epoch=1$' "$WORK/b.facts" ||
  { cat "$WORK/b.facts" >&2; fail "2: the retry did not re-initialize with a new epoch"; }
grep -qE '^endtxn txn=tx-p233-b producer=[0-9]+ epoch=1 committed=1 state=committed$' "$WORK/b.facts" ||
  { cat "$WORK/b.facts" >&2; fail "2: the retried batch was not committed"; }
grep -q 'recovered after 1 attempt(s)' "$WORK/b.err" ||
  { cat "$WORK/b.err" >&2; fail "2: the sink did not report the retry outcome"; }
read_topic "b-rc" "$PORT_B" "read_committed" 3
[ "$(cat "$WORK/read-b-rc.out")" = "$THREE" ] ||
  { cat "$WORK/read-b-rc.out" >&2; fail "2: read_committed delivered '$(cat "$WORK/read-b-rc.out")', want the 3 committed records"; }
read_topic "b-ru" "$PORT_B" "" 6
[ "$(cat "$WORK/read-b-ru.out")" = "$SIX" ] ||
  { cat "$WORK/read-b-ru.out" >&2; fail "2: the default read delivered '$(cat "$WORK/read-b-ru.out")', want 3 aborted + 3 committed"; }
pass "2. rejected-after-append Produce: EndTxn(abort), new epoch resends and commits; read_committed sees 3, the default read sees the 3 aborted and the 3 committed records"

# =========================================================================
# Leg 3: dropped Produce response: re-init aborts the open txn, resend commits
# =========================================================================
start_broker "$PORT_C" "$WORK/broker-c.log" --facts "$WORK/c.facts" \
  --received "$WORK/c.received" --drop-first-produce-response
write_publish "$WORK/c.json" "p233-c" "$PORT_C"
run_sink "c" "$WORK/c.json" "p233-c" "$WORK/c-data" || {
  cat "$WORK/c.err" >&2
  cat "$WORK/c.facts" >&2
  fail "3: the sink did not recover from the dropped transactional Produce response"
}
grep -qE '^produce dropped-response producer=[0-9]+ seq=0 base=0$' "$WORK/c.facts" ||
  { cat "$WORK/c.facts" >&2; fail "3: the broker never dropped a transactional Produce response"; }
grep -qE '^txn aborted-by-fence txn=tx-p233-c producer=[0-9]+ epoch=0$' "$WORK/c.facts" ||
  { cat "$WORK/c.facts" >&2; fail "3: the re-init did not abort the old epoch's open transaction"; }
grep -qE '^initproducer-txn id=[0-9]+ txn=tx-p233-c epoch=1$' "$WORK/c.facts" ||
  { cat "$WORK/c.facts" >&2; fail "3: the retry did not re-initialize with a new epoch"; }
grep -qE '^endtxn txn=tx-p233-c producer=[0-9]+ epoch=1 committed=1 state=committed$' "$WORK/c.facts" ||
  { cat "$WORK/c.facts" >&2; fail "3: the resent batch was not committed"; }
read_topic "c-rc" "$PORT_C" "read_committed" 3
[ "$(cat "$WORK/read-c-rc.out")" = "$THREE" ] ||
  { cat "$WORK/read-c-rc.out" >&2; fail "3: read_committed delivered '$(cat "$WORK/read-c-rc.out")', want the 3 records once"; }
read_topic "c-ru" "$PORT_C" "" 6
[ "$(cat "$WORK/read-c-ru.out")" = "$SIX" ] ||
  { cat "$WORK/read-c-ru.out" >&2; fail "3: the default read delivered '$(cat "$WORK/read-c-ru.out")', want 3 aborted + 3 committed"; }
pass "3. dropped Produce response: the retry re-initializes (epoch+1; the broker aborts the open transaction), resends and commits; read_committed 3, the default read 6"

# =========================================================================
# Leg 4: dropped EndTxn response: repeat EndTxn, same producer, no duplicate
# =========================================================================
start_broker "$PORT_D" "$WORK/broker-d.log" --facts "$WORK/d.facts" \
  --received "$WORK/d.received" --drop-first-endtxn-response
write_publish "$WORK/d.json" "p233-d" "$PORT_D"
run_sink "d" "$WORK/d.json" "p233-d" "$WORK/d-data" || {
  cat "$WORK/d.err" >&2
  cat "$WORK/d.facts" >&2
  fail "4: the sink did not recover from the dropped EndTxn commit response"
}
grep -qE '^endtxn dropped-response txn=tx-p233-d producer=[0-9]+$' "$WORK/d.facts" ||
  { cat "$WORK/d.facts" >&2; fail "4: the broker never dropped an EndTxn commit response"; }
grep -qE '^endtxn repeated txn=tx-p233-d producer=[0-9]+ epoch=0 state=committed$' "$WORK/d.facts" ||
  { cat "$WORK/d.facts" >&2; fail "4: the sink did not repeat EndTxn with the same producer id/epoch"; }
[ "$(grep -c '^initproducer-txn ' "$WORK/d.facts")" = "1" ] ||
  { cat "$WORK/d.facts" >&2; fail "4: the retry re-initialized the producer instead of repeating EndTxn"; }
[ "$(grep -c '^produce topic=' "$WORK/d.facts")" = "1" ] ||
  { cat "$WORK/d.facts" >&2; fail "4: the retry resent the batch (expected one Produce)"; }
[ "$(wc -l < "$WORK/d.received" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/d.received" >&2; fail "4: the batch was stored more than once"; }
read_topic "d-rc" "$PORT_D" "read_committed" 3
[ "$(cat "$WORK/read-d-rc.out")" = "$THREE" ] ||
  { cat "$WORK/read-d-rc.out" >&2; fail "4: read_committed delivered '$(cat "$WORK/read-d-rc.out")'"; }
read_topic "d-ru" "$PORT_D" "" 3
[ "$(cat "$WORK/read-d-ru.out")" = "$THREE" ] ||
  { cat "$WORK/read-d-ru.out" >&2; fail "4: the default read delivered '$(cat "$WORK/read-d-ru.out")', want 3 (no duplicate)"; }
pass "4. dropped EndTxn commit response: reconnect without InitProducerId, repeat EndTxn in the same epoch (coordinator replays the outcome); one Produce, one commit, 3 records under both reads"

# =========================================================================
# Leg 5: fencing (47) stops the sink; a restarted run takes over and commits
# =========================================================================
start_broker "$PORT_E" "$WORK/broker-e.log" --facts "$WORK/e.facts" \
  --received "$WORK/e.received" --fence-txn-produce-once
write_publish "$WORK/e.json" "p233-e" "$PORT_E"
E_PID="$(start_sink "e" "$WORK/e.json" "p233-e" "$WORK/e-data")"
wait_file "$WORK/e.err" "producer fenced (error 47)" 120 || {
  cat "$WORK/e.err" >&2
  cat "$WORK/e.facts" >&2
  fail "5: the fenced sink did not report the fencing error by name"
}
sleep 1.5
kill -0 "$E_PID" 2>/dev/null ||
  fail "5: the fenced sink run exited instead of waiting loudly"
grep -qE '^produce fenced-simulated producer=[0-9]+ txn=tx-p233-e epoch=0 new-epoch=1 error=47$' "$WORK/e.facts" ||
  { cat "$WORK/e.facts" >&2; fail "5: the broker never answered the Produce with error 47"; }
if grep -q '^endtxn ' "$WORK/e.facts"; then
  cat "$WORK/e.facts" >&2
  fail "5: the fenced sink committed or aborted a transaction after being fenced"
fi
[ "$(grep -c '^produce topic=' "$WORK/e.facts")" = "0" ] ||
  { cat "$WORK/e.facts" >&2; fail "5: a fenced Produce was stored"; }
[ "$(grep -c '^apiversions ' "$WORK/e.facts")" = "1" ] ||
  { cat "$WORK/e.facts" >&2; fail "5: the fenced sink reconnected after the fencing error (it must stop until restart)"; }
[ ! -s "$WORK/e.received" ] ||
  { cat "$WORK/e.received" >&2; fail "5: the fenced sink stored records"; }
stop_pid "$E_PID"
# a fresh pipeline (a new sink instance) re-initializes with a newer epoch and
# commits the same batch once
run_sink "e2" "$WORK/e.json" "p233-e" "$WORK/e2-data" || {
  cat "$WORK/e2.err" >&2
  cat "$WORK/e.facts" >&2
  fail "5: the restarted run did not commit after the fencing"
}
grep -qE '^initproducer-txn id=[0-9]+ txn=tx-p233-e epoch=2$' "$WORK/e.facts" ||
  { cat "$WORK/e.facts" >&2; fail "5: the restarted run did not re-initialize with the next epoch"; }
grep -qE '^endtxn txn=tx-p233-e producer=[0-9]+ epoch=2 committed=1 state=committed$' "$WORK/e.facts" ||
  { cat "$WORK/e.facts" >&2; fail "5: the restarted run did not commit its transaction"; }
[ "$(wc -l < "$WORK/e.received" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/e.received" >&2; fail "5: the restarted run did not store the 3 records once"; }
read_topic "e-rc" "$PORT_E" "read_committed" 3
[ "$(cat "$WORK/read-e-rc.out")" = "$THREE" ] ||
  { cat "$WORK/read-e-rc.out" >&2; fail "5: read_committed delivered '$(cat "$WORK/read-e-rc.out")'"; }
pass "5. fencing (47): the sink stops until restart (no further requests, no commit, no records); a restarted run takes over with the next epoch and commits once"

# =========================================================================
# Leg 6: URL shape/role refusals and the version probe
# =========================================================================
mkdir -p "$WORK/guard"
python3 - "$WORK/guard" "$WORK/in.txt" <<'PY'
import copy, json, os, sys
work, infile = sys.argv[1:3]
base_sink = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "p233-guard"},
    "spec": {
        "source": {"type": "file", "path": infile},
        "topic": {"name": "p233-guard"},
        "sink": {"type": "kafka", "url": "kafka://127.0.0.1:21210/out"},
    },
}
base_src = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "p233-guard"},
    "spec": {
        "source": {"type": "kafka", "url": "kafka://127.0.0.1:21210/out?from=earliest"},
        "topic": {"name": "p233-guard"},
        "sink": {"type": "stdout"},
    },
}
def w(name, doc):
    json.dump(doc, open(os.path.join(work, name + ".json"), "w"))
d = copy.deepcopy(base_sink); d["spec"]["sink"]["url"] += "?acks=1&transactional=true&transactional_id=tx"; w("txn-acks", d)
d = copy.deepcopy(base_sink); d["spec"]["sink"]["url"] += "?acks=all&transactional=true"; w("txn-no-id", d)
d = copy.deepcopy(base_sink); d["spec"]["sink"]["url"] += "?acks=all&transactional_id=tx"; w("txn-id-only", d)
d = copy.deepcopy(base_sink); d["spec"]["sink"]["url"] += "?acks=all&isolation=read_committed"; w("sink-isolation", d)
d = copy.deepcopy(base_src); d["spec"]["source"]["url"] += "&transactional=true&transactional_id=tx&acks=all"; w("src-txn", d)
d = copy.deepcopy(base_src); d["spec"]["source"]["url"] += "&isolation=snapshot"; w("src-isolation", d)
PY
check_refusal() { # case needle
  local name=$1 needle=$2
  if "$EXE" pipeline apply -f "$WORK/guard/$name.json" --data-dir "$WORK/guard/$name-data" \
      > "$WORK/guard/$name.out" 2>&1; then
    fail "6: $name was accepted at apply"
  fi
  grep -qF -- "$needle" "$WORK/guard/$name.out" ||
    { cat "$WORK/guard/$name.out" >&2; fail "6: $name refusal did not name '$needle'"; }
}
check_refusal txn-acks "kafka urls look like"
check_refusal txn-no-id "kafka urls look like"
check_refusal txn-id-only "kafka urls look like"
check_refusal sink-isolation "kafka ?isolation= is only valid for a source, not a sink"
check_refusal src-txn "kafka ?transactional= and ?transactional_id= are only valid for a sink, not a source"
check_refusal src-isolation "kafka urls look like"

# An older broker that has InitProducerId but not the transaction APIs is
# refused at connect by name; the same broker still accepts a plain sink.
start_broker "$PORT_F" "$WORK/broker-f.log" --facts "$WORK/f.facts" \
  --received "$WORK/f.received" --hide-txn-apis
write_publish "$WORK/f.json" "p233-f" "$PORT_F"
F_PID="$(start_sink "f" "$WORK/f.json" "p233-f" "$WORK/f-data")"
wait_file "$WORK/f.err" "broker does not advertise AddPartitionsToTxn v0" 120 || {
  cat "$WORK/f.err" >&2
  fail "6: a broker without the transaction APIs was not refused by name at connect"
}
if grep -q '^initproducer-txn ' "$WORK/f.facts"; then
  cat "$WORK/f.facts" >&2
  fail "6: the transactional sink initialized a producer on the old broker"
fi
stop_pid "$F_PID"
# a plain Kafka sink is not held to the transactional API requirement
write_publish "$WORK/f-plain.json" "p233-f-plain" "$PORT_F" "acks=1"
run_sink "f-plain" "$WORK/f-plain.json" "p233-f-plain" "$WORK/f-plain-data" 200 || {
  cat "$WORK/f-plain.err" >&2
  fail "6: a plain kafka sink failed against the old broker"
}
[ "$(wc -l < "$WORK/f.received" | tr -d ' ')" = "3" ] ||
  { cat "$WORK/f.received" >&2; fail "6: the plain sink did not store 3 records"; }
pass "6. refusals: transactional/isolation URL shape and role at apply; a broker that does not advertise AddPartitionsToTxn v0 is refused by name at connect, while a plain kafka sink still works"

echo "E2E-P233-KAFKA-TRANSACTIONS: $PASS passed"
