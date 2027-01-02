#!/bin/bash
# E2E-P223-DAG-KEYED-BARRIER-MERGE: merge modes beyond union.
#
#   1. `mode:"keyed"` groups incoming records by record key: keys in the order
#      first seen while walking incoming edges in declaration order; records
#      inside a key keep edge order and record order. It is stateless, does
#      not wait, and plan/view name the mode.
#   2. keyed and barrier merges require a non-empty UTF-8 record key; a
#      missing key fails closed and names the merge node and mode.
#   3. `mode:"barrier"` waits until every incoming edge has at least one
#      record for a key, then releases all held records for that key in edge
#      order (including several held on one input). Held rounds are durable
#      state: a key split across two runs completes on the second run. At
#      finish an incomplete barrier is reported as pending (stderr + batch
#      telemetry) and stays in the state topic; nothing is fabricated.
#   4. barrier validation: a state topic is required, at least two incoming
#      edges are required, and unknown modes are refused by name. A valid
#      barrier graph plans/applies, and a keyed->barrier plan shows the mode
#      change in the graph diff.
#   5. buffers are bounded: more than 1024 held records for one key fails
#      closed, and the state-view cap refuses a batch that would exceed it;
#      neither writes output.
#
# Still at-least-once and non-atomic across branches: barrier merge releases
# records as one batch, not as a transaction.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p223.XXXXXX)"
PASS=0

fail() { echo "E2E-P223-DAG-KEYED-BARRIER-MERGE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P223-DAG-KEYED-BARRIER-MERGE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# ---- 1. keyed merge: key order, edge/record order, plan and view ----------
printf '{"k":"b","v":1}\n{"k":"a","v":2}\n{"k":"b","v":3}\n' > "$WORK/keyed-in.jsonl"
cat > "$WORK/keyed.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-keyed"},"spec":{"source":{"type":"file","path":"$WORK/keyed-in.jsonl"},"topic":{"name":"dag-keyed-in"},"graph":{"edge_routing":"first-match","nodes":[{"id":"lo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.v < 3","key":"payload.k"}},{"id":"hi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.v >= 3","key":"payload.k"}},{"id":"m","kind":"merge","mode":"keyed"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/keyed.out"}}],"edges":[{"from":"\$source","to":"lo","when":"payload.v < 3"},{"from":"\$source","to":"hi","when":"payload.v >= 3"},{"from":"lo","to":"m"},{"from":"hi","to":"m"},{"from":"m","to":"out"}]}}}
JSON
"$EXE" pipeline plan -f "$WORK/keyed.json" --data-dir "$WORK/d-keyed-plan" \
  > "$WORK/keyed.plan" 2>&1 || { cat "$WORK/keyed.plan" >&2; fail "1: keyed plan failed"; }
grep -qF 'm [merge(keyed)]' "$WORK/keyed.plan" ||
  { cat "$WORK/keyed.plan" >&2; fail "1: keyed plan did not name the merge mode"; }
"$EXE" pipeline view -f "$WORK/keyed.json" > "$WORK/keyed.view" 2>&1 ||
  { cat "$WORK/keyed.view" >&2; fail "1: keyed view failed"; }
grep -qF '"detail": "merge: keyed"' "$WORK/keyed.view" ||
  { cat "$WORK/keyed.view" >&2; fail "1: keyed view did not render merge: keyed"; }
"$EXE" pipeline run --spec "$WORK/keyed.json" --data-dir "$WORK/d-keyed" \
  > "$WORK/keyed.run.out" 2> "$WORK/keyed.run.err" ||
  { tail -20 "$WORK/keyed.run.err" >&2; fail "1: keyed merge run failed"; }
cat > "$WORK/keyed.want" <<'JSONL'
{"k":"b","v":1}
{"k":"b","v":3}
{"k":"a","v":2}
JSONL
cmp "$WORK/keyed.out" "$WORK/keyed.want" ||
  { cat "$WORK/keyed.out" >&2; fail "1: keyed merge order is not key-grouped (edge order inside a key)"; }
pass "1: keyed merge groups by key in first-seen order, keeps edge/record order, and plan/view name the mode"

# ---- 2. keyed and barrier require a non-empty UTF-8 record key ------------
cat > "$WORK/keyed-nokey.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-keyed-nokey"},"spec":{"source":{"type":"file","path":"$WORK/keyed-in.jsonl"},"topic":{"name":"dag-keyed-nokey-in"},"graph":{"nodes":[{"id":"t","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"m","kind":"merge","mode":"keyed"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/keyed-nokey.out"}}],"edges":[{"from":"\$source","to":"t"},{"from":"t","to":"m"},{"from":"m","to":"out"}]}}}
JSON
if "$EXE" pipeline run --spec "$WORK/keyed-nokey.json" --data-dir "$WORK/d-keyed-nokey" \
    > "$WORK/keyed-nokey.out" 2> "$WORK/keyed-nokey.err"; then
  fail "2: keyed merge accepted records without keys"
fi
grep -qF "merge node 'm': keyed merge requires a non-empty UTF-8 record key" "$WORK/keyed-nokey.err" ||
  { cat "$WORK/keyed-nokey.err" >&2; fail "2: keyed merge key refusal did not name node/mode"; }
[ ! -s "$WORK/keyed-nokey.out" ] || { fail "2: keyed merge wrote output without keys"; }
printf '{"k":"x","side":"a"}\n' > "$WORK/barrier-nokey-in.jsonl"
cat > "$WORK/barrier-nokey.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-barrier-nokey"},"spec":{"source":{"type":"file","path":"$WORK/barrier-nokey-in.jsonl"},"state":{"topic":"dag-barrier-nokey-state"},"topic":{"name":"dag-barrier-nokey-in"},"graph":{"nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"m","kind":"merge","mode":"barrier"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/barrier-nokey.out"}}],"edges":[{"from":"\$source","to":"a","when":"payload.side == \"a\""},{"from":"\$source","to":"b","when":"payload.side == \"b\""},{"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"out"}]}}}
JSON
if "$EXE" pipeline run --spec "$WORK/barrier-nokey.json" --data-dir "$WORK/d-barrier-nokey" \
    > "$WORK/barrier-nokey.out" 2> "$WORK/barrier-nokey.err"; then
  fail "2: barrier merge accepted records without keys"
fi
grep -qF "merge node 'm': barrier merge requires a non-empty UTF-8 record key" "$WORK/barrier-nokey.err" ||
  { cat "$WORK/barrier-nokey.err" >&2; fail "2: barrier merge key refusal did not name node/mode"; }
[ ! -s "$WORK/barrier-nokey.out" ] || { fail "2: barrier merge wrote output without keys"; }
pass "2: keyed and barrier merges refuse records without a non-empty UTF-8 key, naming node and mode"

# ---- 3. barrier rounds, persistence across runs, pending report ------------
cat > "$WORK/barrier-run1.jsonl" <<'JSONL'
{"k":"x","side":"a","n":1}
{"k":"x","side":"a","n":2}
{"k":"x","side":"b","n":3}
{"k":"y","side":"a","n":4}
{"k":"z","side":"b","n":5}
JSONL
cat > "$WORK/barrier-run2.jsonl" <<'JSONL'
{"k":"y","side":"b","n":6}
{"k":"z","side":"a","n":7}
JSONL
cp "$WORK/barrier-run1.jsonl" "$WORK/barrier-in.jsonl"
cat > "$WORK/barrier.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-barrier"},"spec":{"source":{"type":"file","path":"$WORK/barrier-in.jsonl"},"state":{"topic":"dag-barrier-state"},"topic":{"name":"dag-barrier-in"},"graph":{"edge_routing":"first-match","nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true","key":"payload.k"}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true","key":"payload.k"}},{"id":"m","kind":"merge","mode":"barrier"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/barrier.out"}}],"edges":[{"from":"\$source","to":"a","when":"payload.side == \"a\""},{"from":"\$source","to":"b","when":"payload.side == \"b\""},{"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"out"}]}}}
JSON
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/barrier.json" --data-dir "$WORK/d-barrier" \
  > "$WORK/barrier-r1.out" 2> "$WORK/barrier-r1.err" ||
  { tail -20 "$WORK/barrier-r1.err" >&2; fail "3: barrier run 1 failed"; }
cat > "$WORK/barrier-want1" <<'JSONL'
{"k":"x","side":"a","n":1}
{"k":"x","side":"a","n":2}
{"k":"x","side":"b","n":3}
JSONL
cmp "$WORK/barrier.out" "$WORK/barrier-want1" ||
  { cat "$WORK/barrier.out" >&2; fail "3: barrier run 1 released the wrong records (held rounds must release together)"; }
grep -qF "graph: barrier merge pending 2 record(s) in 2 key(s) at finish (nodes: m=2/2)" "$WORK/barrier-r1.err" ||
  { grep -E 'barrier|graph:' "$WORK/barrier-r1.err" >&2; fail "3: run 1 did not report the incomplete barrier as pending"; }
python3 - "$WORK/barrier-r1.err" <<'PY' || fail "3: run 1 telemetry lacks the pending barrier detail"
import json, sys
events = [json.loads(line) for line in open(sys.argv[1]) if '"event":"pipeline_batch"' in line]
assert events, "no pipeline_batch telemetry"
last = events[-1]
assert last.get("barrier_pending") == [{"node": "m", "index": 3, "keys": 2, "records": 2}], last.get("barrier_pending")
assert events[0].get("barrier_pending") == [{"node": "m", "index": 3, "keys": 2, "records": 2}], events[0].get("barrier_pending")
PY
cp "$WORK/barrier-run2.jsonl" "$WORK/barrier-in.jsonl"
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/barrier.json" --data-dir "$WORK/d-barrier" \
  > "$WORK/barrier-r2.out" 2> "$WORK/barrier-r2.err" ||
  { tail -20 "$WORK/barrier-r2.err" >&2; fail "3: barrier run 2 failed"; }
cat > "$WORK/barrier-want2" <<'JSONL'
{"k":"x","side":"a","n":1}
{"k":"x","side":"a","n":2}
{"k":"x","side":"b","n":3}
{"k":"z","side":"a","n":7}
{"k":"z","side":"b","n":5}
{"k":"y","side":"a","n":4}
{"k":"y","side":"b","n":6}
JSONL
cmp "$WORK/barrier.out" "$WORK/barrier-want2" ||
  { cat "$WORK/barrier.out" >&2; fail "3: run 2 did not complete the durable held rounds in edge order"; }
if grep -qF "barrier merge pending" "$WORK/barrier-r2.err"; then
  grep -F "barrier merge pending" "$WORK/barrier-r2.err" >&2
  fail "3: run 2 still reported pending records after every held key completed"
fi
python3 - "$WORK/barrier-r2.err" <<'PY' || fail "3: run 2 telemetry still shows pending barrier records"
import json, sys
events = [json.loads(line) for line in open(sys.argv[1]) if '"event":"pipeline_batch"' in line]
assert events, "no pipeline_batch telemetry"
assert all(e.get("barrier_pending") == [] for e in events), [e.get("barrier_pending") for e in events]
PY
pass "3: barrier releases a key when all inputs arrive, persists held rounds across runs, and reports pending at finish"

# ---- 4. barrier validation, plan/view and keyed->barrier diff --------------
python3 - "$WORK/barrier.json" "$WORK" <<'PY'
import json, pathlib, sys
src = json.loads(pathlib.Path(sys.argv[1]).read_text())
work = pathlib.Path(sys.argv[2])
nostate = json.loads(json.dumps(src))
nostate["metadata"]["name"] = "dag-barrier-nostate"
del nostate["spec"]["state"]
(work / "barrier-nostate.json").write_text(json.dumps(nostate))
one = json.loads(json.dumps(src))
one["metadata"]["name"] = "dag-barrier-one"
one["spec"]["graph"]["nodes"] = [
    {"id": "a", "kind": "transform", "transform": {"type": "mbel-record", "filter": "true", "key": "payload.k"}},
    {"id": "m", "kind": "merge", "mode": "barrier"},
    {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(work / "barrier-one.out")}},
]
one["spec"]["graph"]["edges"] = [
    {"from": "$source", "to": "a"}, {"from": "a", "to": "m"}, {"from": "m", "to": "out"},
]
(work / "barrier-one.json").write_text(json.dumps(one))
zip_mode = json.loads(json.dumps(src))
zip_mode["metadata"]["name"] = "dag-barrier-zip"
zip_mode["spec"]["graph"]["nodes"][2]["mode"] = "zip"
(work / "barrier-zip.json").write_text(json.dumps(zip_mode))
keyed_same = json.loads(json.dumps(src))
keyed_same["metadata"]["name"] = "dag-merge-mode"
keyed_same["spec"]["graph"]["nodes"][2]["mode"] = "keyed"
keyed_same["spec"].pop("state")
barrier_same = json.loads(json.dumps(src))
barrier_same["metadata"]["name"] = "dag-merge-mode"
(work / "keyed-same.json").write_text(json.dumps(keyed_same))
(work / "barrier-same.json").write_text(json.dumps(barrier_same))
PY
for spec in barrier-nostate barrier-one barrier-zip; do
  if "$EXE" pipeline plan -f "$WORK/$spec.json" --data-dir "$WORK/d-invalid" \
      > "$WORK/$spec.plan" 2>&1; then
    fail "4: invalid $spec graph was accepted by plan"
  fi
done
grep -qF '$.spec.state: [missing-field] barrier merge requires a state topic' "$WORK/barrier-nostate.plan" ||
  { cat "$WORK/barrier-nostate.plan" >&2; fail "4: barrier without a state topic lacked the state path"; }
grep -qF '$.spec.graph.nodes[1].mode: [bad-value] barrier merge requires at least 2 incoming edges' "$WORK/barrier-one.plan" ||
  { cat "$WORK/barrier-one.plan" >&2; fail "4: one-input barrier lacked the node mode path"; }
grep -qF "unsupported merge mode 'zip' (supported: union, keyed, barrier)" "$WORK/barrier-zip.plan" ||
  { cat "$WORK/barrier-zip.plan" >&2; fail "4: unknown mode did not list the supported modes"; }
if "$EXE" pipeline apply -f "$WORK/barrier-nostate.json" --data-dir "$WORK/d-invalid" \
    > "$WORK/nostate.apply" 2>&1; then
  fail "4: barrier without a state topic was applied"
fi
[ ! -f "$WORK/d-invalid/topology.json" ] || fail "4: rejected barrier apply wrote topology"
"$EXE" pipeline plan -f "$WORK/barrier.json" --data-dir "$WORK/d-barrier-plan" \
  > "$WORK/barrier.plan" 2>&1 || { cat "$WORK/barrier.plan" >&2; fail "4: valid barrier plan failed"; }
grep -qF 'm [merge(barrier)]' "$WORK/barrier.plan" ||
  { cat "$WORK/barrier.plan" >&2; fail "4: barrier plan did not name the merge mode"; }
"$EXE" pipeline view -f "$WORK/barrier.json" > "$WORK/barrier.view" 2>&1 ||
  { cat "$WORK/barrier.view" >&2; fail "4: barrier view failed"; }
grep -qF '"detail": "merge: barrier"' "$WORK/barrier.view" ||
  { cat "$WORK/barrier.view" >&2; fail "4: barrier view did not render merge: barrier"; }
"$EXE" pipeline apply -f "$WORK/keyed-same.json" --data-dir "$WORK/d-mode" \
  > "$WORK/mode.apply1" 2>&1 || { cat "$WORK/mode.apply1" >&2; fail "4: keyed apply failed"; }
"$EXE" pipeline plan -f "$WORK/barrier-same.json" --data-dir "$WORK/d-mode" \
  > "$WORK/mode.plan" 2>&1 || { cat "$WORK/mode.plan" >&2; fail "4: keyed->barrier plan failed"; }
grep -qF '~ node m: [merge(keyed)] -> [merge(barrier)]' "$WORK/mode.plan" ||
  { cat "$WORK/mode.plan" >&2; fail "4: graph diff did not show the merge mode change"; }
"$EXE" pipeline apply -f "$WORK/barrier-same.json" --data-dir "$WORK/d-mode" \
  > "$WORK/mode.apply2" 2>&1 || { cat "$WORK/mode.apply2" >&2; fail "4: barrier apply failed"; }
"$EXE" pipeline list --data-dir "$WORK/d-mode" 2>&1 | grep -qF 'dag-merge-mode' ||
  { fail "4: applied barrier task is not listed"; }
pass "4: barrier requires state and two inputs, unknown modes are refused, and plan/view/diff show the merge mode"

# ---- 5. bounded buffers: per-key cap and state-view cap --------------------
python3 - "$WORK/cap-in.jsonl" <<'PY'
import json, sys
with open(sys.argv[1], "w") as f:
    for i in range(1025):
        f.write(json.dumps({"k": "x", "side": "a", "n": i}) + "\n")
PY
cat > "$WORK/barrier-cap.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-barrier-cap"},"spec":{"source":{"type":"file","path":"$WORK/cap-in.jsonl"},"state":{"topic":"dag-barrier-cap-state"},"topic":{"name":"dag-barrier-cap-in"},"graph":{"edge_routing":"first-match","nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true","key":"payload.k"}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true","key":"payload.k"}},{"id":"m","kind":"merge","mode":"barrier"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/cap.out"}}],"edges":[{"from":"\$source","to":"a","when":"payload.side == \"a\""},{"from":"\$source","to":"b","when":"payload.side == \"b\""},{"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"out"}]}}}
JSON
if "$EXE" pipeline run --spec "$WORK/barrier-cap.json" --data-dir "$WORK/d-cap" \
    > "$WORK/cap.run.out" 2> "$WORK/cap.run.err"; then
  fail "5: barrier buffer accepted more than 1024 held records for one key"
fi
grep -qF "barrier buffer for one key holds more than 1024 record(s); no output was written" "$WORK/cap.run.err" ||
  { tail -5 "$WORK/cap.run.err" >&2; fail "5: per-key buffer cap refusal lacked the limit"; }
[ ! -e "$WORK/cap.out" ] || fail "5: capped barrier batch still wrote output"
cp "$WORK/barrier-run1.jsonl" "$WORK/barrier-in.jsonl"
rm -f "$WORK/barrier.out"
if MOONFLUX_STATE_KEYS=1 "$EXE" pipeline run --spec "$WORK/barrier.json" --data-dir "$WORK/d-cap2" \
    > "$WORK/statecap.out" 2> "$WORK/statecap.err"; then
  fail "5: barrier state exceeded the state-view cap"
fi
grep -qF "state view is full" "$WORK/statecap.err" ||
  { tail -5 "$WORK/statecap.err" >&2; fail "5: state-view cap refusal lacked its reason"; }
[ ! -e "$WORK/barrier.out" ] || fail "5: state-cap refusal still wrote output"
pass "5: barrier buffers fail closed at the per-key record cap and the state-view cap without writing output"

echo "E2E-P223-DAG-KEYED-BARRIER-MERGE: $PASS/5 passed"
