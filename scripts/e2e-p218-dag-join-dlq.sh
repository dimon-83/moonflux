#!/bin/bash
# E2E-P218-DAG-JOIN-DLQ: graph nodes that need extra inputs and graph failures.
#
#   1. a join transform inside a graph consumes its named extra source and
#      produces the inner-join row (plan reports extra_sources=1).
#   2. two as-of nodes in one graph share a state topic but keep per-node
#      state namespaces: with edge_routing=all the union merge emits both
#      lookups (prices 10/20 from table A and 100/200 from table B); a second
#      run with empty table files and a new probe still sees the persisted
#      state under each node's scope (20 and 200).
#   3. a graph mbel-record node with on_error=dead_letter sends the bad record
#      to spec.dead_letter.topic (envelope names the node's branch scope) and
#      good records continue to the sink; filter=false is a normal drop.
#   4. without on_error the same graph fails the batch closed and writes no
#      output.
#
# State is committed only after sink flush (at-least-once, non-atomic across
# branches); join/as-of state is scoped to `{state_scope}/dag/{node}`.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p218.XXXXXX)"
PASS=0

fail() { echo "E2E-P218-DAG-JOIN-DLQ FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P218-DAG-JOIN-DLQ PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# ---- 1. join inside a graph (named extra source) --------------------------
cat > "$WORK/left.jsonl" <<'EOF'
{"id":"a","ts":1000,"v":"L1"}
{"id":"b","ts":2000,"v":"L2"}
{"id":"a","ts":3000,"v":"L3"}
EOF
cat > "$WORK/right.jsonl" <<'EOF'
{"id":"a","ts":1500,"r":"R1"}
{"id":"c","ts":2500,"r":"R2"}
EOF
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
doc = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "dag-join"},
    "spec": {
        "source": {"type": "file", "path": w + "/left.jsonl"},
        "sources": {"rights": {"type": "file", "path": w + "/right.jsonl"}},
        "topic": {"name": "dag-join-in"},
        "state": {"topic": "dag-join-state"},
        "graph": {
            "nodes": [
                {"id": "j", "kind": "transform", "transform": {
                    "type": "join", "right": "rights", "how": "inner",
                    "window_ms": 1000, "left_time_field": "ts",
                    "right_time_field": "ts", "time_format": "epoch_ms",
                    "on": "left.payload.id == right.payload.id"}},
                {"id": "proj", "kind": "transform", "transform": {
                    "type": "mbel-record", "project": {
                        "l": "payload.left.id", "r": "payload.right.id",
                        "lt": "payload.left.ts", "rt": "payload.right.ts"}}},
                {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
            ],
            "edges": [
                {"from": "$source", "to": "j"},
                {"from": "j", "to": "proj"},
                {"from": "proj", "to": "out"},
            ],
        },
    },
}
json.dump(doc, open(w + "/join.json", "w"), indent=2)
PY
"$EXE" pipeline plan --file "$WORK/join.json" --data-dir "$WORK/d-join" \
  > "$WORK/join.plan" 2>&1 ||
  { cat "$WORK/join.plan" >&2; fail "1: graph join plan failed"; }
grep -qF 'extra_sources=1' "$WORK/join.plan" ||
  { cat "$WORK/join.plan" >&2; fail "1: graph join plan does not count its named extra source"; }
"$EXE" pipeline run --spec "$WORK/join.json" --data-dir "$WORK/d-join" \
  > "$WORK/join.out" 2> "$WORK/join.err" ||
  { tail -20 "$WORK/join.err" >&2; fail "1: graph join run failed"; }
python3 - "$WORK/join.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"l": "a", "r": "a", "lt": 1000, "rt": 1500}], rows
PY
  fail "1: graph join produced the wrong rows"
pass "1: a join node inside a graph consumes its named extra source and emits the matched pair"

# ---- 2. two as-of nodes: per-node state scope and persistence -------------
printf '{"k":"x","t":1500,"note":"p1"}\n{"k":"x","t":2500,"note":"p2"}\n' > "$WORK/probes.jsonl"
printf '{"k":"x","t":1000,"price":10}\n{"k":"x","t":2000,"price":20}\n' > "$WORK/pricesA.jsonl"
printf '{"k":"x","t":1000,"price":100}\n{"k":"x","t":2000,"price":200}\n' > "$WORK/pricesB.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
def asof(node, table, aid):
    return {"id": node, "kind": "transform", "transform": {
        "type": "as-of", "id": aid, "table": table,
        "probe_key": "payload.k", "table_key": "payload.k",
        "probe_time_field": "t", "table_time_field": "t", "max_versions": 8}}
doc = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "dag-two-asof"},
    "spec": {
        "source": {"type": "file", "path": w + "/probes.jsonl"},
        "sources": {
            "pricesA": {"type": "file", "path": w + "/pricesA.jsonl"},
            "pricesB": {"type": "file", "path": w + "/pricesB.jsonl"},
        },
        "topic": {"name": "dag-two-in"},
        "state": {"topic": "dag-two-state"},
        "graph": {
            "edge_routing": "all",
            "nodes": [
                asof("a1", "pricesA", "lookupA"),
                asof("a2", "pricesB", "lookupB"),
                {"id": "m", "kind": "merge", "mode": "union"},
                {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
            ],
            "edges": [
                {"from": "$source", "to": "a1"},
                {"from": "$source", "to": "a2"},
                {"from": "a1", "to": "m"},
                {"from": "a2", "to": "m"},
                {"from": "m", "to": "out"},
            ],
        },
    },
}
json.dump(doc, open(w + "/two-asof.json", "w"), indent=2)
PY
"$EXE" pipeline plan --file "$WORK/two-asof.json" --data-dir "$WORK/d-two" \
  > "$WORK/two.plan" 2>&1 ||
  { cat "$WORK/two.plan" >&2; fail "2: two-as-of graph plan failed"; }
grep -qF 'extra_sources=2' "$WORK/two.plan" ||
  { cat "$WORK/two.plan" >&2; fail "2: two-as-of plan does not count both named extra sources"; }
"$EXE" pipeline run --spec "$WORK/two-asof.json" --data-dir "$WORK/d-two" \
  > "$WORK/two.out" 2> "$WORK/two.err" ||
  { tail -20 "$WORK/two.err" >&2; fail "2: two-as-of graph run failed"; }
python3 - "$WORK/two.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
got = [(r["table"]["price"], r["as_of"]["status"], r["probe"]["t"]) for r in rows]
want = [(10, "matched", 1500), (20, "matched", 2500),
        (100, "matched", 1500), (200, "matched", 2500)]
assert got == want, (got, want)
PY
  fail "2: the two as-of branches did not keep independent table state"
# Empty the table files and run again with a new probe against the same data
# dir: the only source of table rows is now the persisted, node-scoped state.
: > "$WORK/pricesA.jsonl"
: > "$WORK/pricesB.jsonl"
printf '{"k":"x","t":2500,"note":"after-restart"}\n' > "$WORK/probes.jsonl"
"$EXE" pipeline run --spec "$WORK/two-asof.json" --data-dir "$WORK/d-two" \
  > "$WORK/two2.out" 2> "$WORK/two2.err" ||
  { tail -20 "$WORK/two2.err" >&2; fail "2: second two-as-of graph run failed"; }
python3 - "$WORK/two2.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
got = [(r["table"]["price"], r["as_of"]["status"]) for r in rows]
assert got == [(20, "matched"), (200, "matched")], got
PY
  fail "2: persisted node-scoped as-of state was not restored across runs"
pass "2: two as-of nodes keep independent state namespaces and restore their state across runs"

# ---- 3. graph DLQ: bad record dead-lettered, good records continue --------
cat > "$WORK/dlq-in.jsonl" <<'EOF'
{"id":"a","v":1}
not json
{"id":"b","v":2}
{"id":"c","v":0}
EOF
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
def graph(name, on_error, dlq, topic):
    t = {"type": "mbel-record", "filter": "payload.v > 0",
         "project": {"id": "payload.id"}}
    if on_error:
        t["on_error"] = on_error
    doc = {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": w + "/dlq-in.jsonl"},
            "topic": {"name": topic},
            "state": {"topic": name + "-state"},
            "graph": {
                "nodes": [
                    {"id": "f", "kind": "transform", "transform": t},
                    {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
                ],
                "edges": [
                    {"from": "$source", "to": "f"},
                    {"from": "f", "to": "out"},
                ],
            },
        },
    }
    if dlq:
        doc["spec"]["dead_letter"] = {"topic": dlq}
    return doc
json.dump(graph("dag-dlq", "dead_letter", "dag-dlq.dlq", "dag-dlq-in"),
          open(w + "/dlq.json", "w"), indent=2)
json.dump(graph("dag-fail", None, None, "dag-fail-in"),
          open(w + "/fail.json", "w"), indent=2)
PY
"$EXE" pipeline run --spec "$WORK/dlq.json" --data-dir "$WORK/d-dlq" \
  > "$WORK/dlq.out" 2> "$WORK/dlq.err" ||
  { tail -20 "$WORK/dlq.err" >&2; fail "3: graph dead-letter run failed"; }
python3 - "$WORK/dlq.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"id": "a"}, {"id": "b"}], rows
PY
  fail "3: good records did not continue past the dead-lettered record"
"$EXE" consume --topic dag-dlq.dlq --data-dir "$WORK/d-dlq" --from 0 \
  > "$WORK/dlq.rows" 2> "$WORK/dlq.consume.err" ||
  { tail -10 "$WORK/dlq.consume.err" >&2; fail "3: consuming the graph dead-letter topic failed"; }
python3 - "$WORK/dlq.rows" <<'PY' ||
import base64, json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
envelope = json.loads(rows[0][3])
assert envelope["version"] == 1, envelope
assert envelope["pipeline"].startswith("dag-dlq") and envelope["pipeline"].endswith("/dag/f"), envelope
assert envelope["transform"] == "mbel-record#0", envelope
assert "not JSON" in envelope["error"], envelope
rec = envelope["record"]
assert base64.b64decode(rec["value_b64"]) == b"not json", rec
assert "timestamp" in rec and "key_b64" in rec and "headers" in rec, rec
PY
  fail "3: the graph dead-letter envelope is wrong"
pass "3: a graph mbel-record dead-letters a bad record under its node scope while good records continue"

# ---- 4. graph default on_error=fail is batch-fail-closed ------------------
if "$EXE" pipeline run --spec "$WORK/fail.json" --data-dir "$WORK/d-fail" \
    > "$WORK/fail.out" 2> "$WORK/fail.err"; then
  fail "4: graph default on_error=fail accepted a bad record"
fi
[ ! -s "$WORK/fail.out" ] ||
  { cat "$WORK/fail.out" >&2; fail "4: a failing graph batch emitted sink output"; }
grep -qF "mbel-record" "$WORK/fail.err" &&
  grep -qF "node 'f'" "$WORK/fail.err" ||
  { tail -10 "$WORK/fail.err" >&2; fail "4: graph failure did not name the node and transform"; }
pass "4: without on_error the graph batch fails closed, naming the node, with no output"

echo "E2E-P218-DAG-JOIN-DLQ: $PASS/4 passed"
