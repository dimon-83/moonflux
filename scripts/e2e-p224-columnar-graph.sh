#!/bin/bash
# E2E-P224-COLUMNAR-GRAPH: the columnar graph fast path in `pipeline run`.
#
# The row graph runtime stays the semantic authority. This gate proves the
# documented columnar graph subset on whole-DAG batches:
#
#   1. first-match routing, no-hit drops and per-edge/node counters match the
#      row engine exactly; an `all` fanout feeding a union merge keeps both
#      copies. Output files are byte-identical across row/auto/columnar.
#   2. `merge(keyed)` keeps first-seen key order and edge order on the
#      columnar path, matching the row engine.
#   3. a stateful graph (key transform + std.analytic lag) matches the row
#      engine across two runs sharing the state topic; state key/value rows
#      are identical and telemetry keeps one node_ms entry per transform.
#   4. runtime fallback is safe: converging branches with different schemas
#      re-run on the row engine under auto and are refused by --engine
#      columnar (no output); empty input is a no-op; a source-to-sink graph
#      without transforms stays on the row engine and columnar names why.
#   5. plan-time unsupported shapes stay on the row engine: barrier merge,
#      on_no_match=dead_letter (original record bytes for the DLQ) and a join
#      transform are refused by --engine columnar by name; auto/row still
#      work where applicable.
#
# No row behavior changes: --engine row remains the reference on every leg.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p224.XXXXXX)"
PASS=0

fail() { echo "E2E-P224-COLUMNAR-GRAPH FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P224-COLUMNAR-GRAPH PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

eng_flag() { [ "$1" = col ] && echo columnar || echo "$1"; }

# ---- 1. routing, union merge and counter parity ----------------------------
printf '{"score":90,"name":"a"}\n{"score":10,"name":"b"}\n{"score":85,"name":"c"}\n{"score":50,"name":"d"}\n' \
  > "$WORK/route-in.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
def base(name):
    return {
        "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": f"{w}/route-in.jsonl"},
            "topic": {"name": f"{name}-in"},
            "graph": {"edge_routing": "first-match", "nodes": [
                {"id": "fhi", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.score >= 80",
                    "project": {"name": "payload.name", "score": "payload.score"}}},
                {"id": "flo", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.score < 20",
                    "project": {"name": "payload.name", "score": "payload.score"}}},
                {"id": "oh", "kind": "sink", "sink": {"type": "file", "path": ""}},
                {"id": "ol", "kind": "sink", "sink": {"type": "file", "path": ""}},
            ], "edges": [
                {"from": "$source", "to": "fhi", "when": "payload.score >= 80"},
                {"from": "$source", "to": "flo", "when": "payload.score < 20"},
                {"from": "fhi", "to": "oh"}, {"from": "flo", "to": "ol"},
            ]},
        },
    }
for eng in ("row", "auto", "col"):
    doc = base("dag-col-route")
    doc["spec"]["graph"]["nodes"][2]["sink"]["path"] = f"{w}/route-{eng}-hi.jsonl"
    doc["spec"]["graph"]["nodes"][3]["sink"]["path"] = f"{w}/route-{eng}-lo.jsonl"
    json.dump(doc, open(f"{w}/route-{eng}.json", "w"))
# all-routing duplicate fanout into a union merge.
dup = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "dag-col-dup"},
    "spec": {
        "source": {"type": "file", "path": f"{w}/dup-in.jsonl"},
        "topic": {"name": "dag-col-dup-in"},
        "graph": {"edge_routing": "all", "nodes": [
            {"id": "a", "kind": "transform", "transform": {
                "type": "mbel-record", "filter": "true", "project": {"v": "payload.v"}}},
            {"id": "b", "kind": "transform", "transform": {
                "type": "mbel-record", "filter": "true", "project": {"v": "payload.v"}}},
            {"id": "m", "kind": "merge", "mode": "union"},
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": ""}},
        ], "edges": [
            {"from": "$source", "to": "a"}, {"from": "$source", "to": "b"},
            {"from": "a", "to": "m"}, {"from": "b", "to": "m"}, {"from": "m", "to": "out"},
        ]},
    },
}
for eng in ("row", "col"):
    d = json.loads(json.dumps(dup))
    d["spec"]["graph"]["nodes"][3]["sink"]["path"] = f"{w}/dup-{eng}.jsonl"
    json.dump(d, open(f"{w}/dup-{eng}.json", "w"))
open(f"{w}/dup-in.jsonl", "w").write('{"v":1}\n')
PY
for eng in row auto col; do
  MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/route-$eng.json" \
    --data-dir "$WORK/d-route-$eng" --engine "$(eng_flag "$eng")" \
    > "$WORK/route-$eng.out" 2> "$WORK/route-$eng.err" ||
    { tail -10 "$WORK/route-$eng.err" >&2; fail "1: $eng routing run failed"; }
done
for eng in auto col; do
  cmp "$WORK/route-row-hi.jsonl" "$WORK/route-$eng-hi.jsonl" ||
    { cat "$WORK/route-$eng-hi.jsonl" >&2; fail "1: $eng hi sink differs from row"; }
  cmp "$WORK/route-row-lo.jsonl" "$WORK/route-$eng-lo.jsonl" ||
    { cat "$WORK/route-$eng-lo.jsonl" >&2; fail "1: $eng lo sink differs from row"; }
done
python3 - "$WORK/route-row.err" "$WORK/route-col.err" <<'PY' ||
import json, sys
def first(path):
    for line in open(path):
        if '"event":"pipeline_batch"' in line:
            return json.loads(line)
    raise AssertionError("no pipeline_batch telemetry")
row, col = first(sys.argv[1]), first(sys.argv[2])
keys = ["records_in", "records_out", "dead_letters", "dropped", "dropped_by_node",
        "edge_matches", "edge_rejections", "edge_drops", "node_count"]
for k in keys:
    assert row.get(k) == col.get(k), (k, row.get(k), col.get(k))
assert col["dropped"] == 1 and col["dropped_by_node"] == [{"node": "$source", "index": 0, "count": 1}], col
PY
  { tail -10 "$WORK/route-row.err" >&2; fail "1: columnar graph counters differ from row"; }
for eng in row col; do
  "$EXE" pipeline run --spec "$WORK/dup-$eng.json" --data-dir "$WORK/d-dup-$eng" \
    --engine "$(eng_flag "$eng")" > "$WORK/dup-$eng.out" 2> "$WORK/dup-$eng.err" ||
    { tail -10 "$WORK/dup-$eng.err" >&2; fail "1: $eng all/union run failed"; }
done
cmp "$WORK/dup-row.jsonl" "$WORK/dup-col.jsonl" ||
  { cat "$WORK/dup-col.jsonl" >&2; fail "1: columnar all/union duplicates differ from row"; }
[ "$(wc -l < "$WORK/dup-col.jsonl" | tr -d ' ')" = "2" ] ||
  { cat "$WORK/dup-col.jsonl" >&2; fail "1: columnar all/union lost a fanout copy"; }
pass "1: first-match routing, drop counters, telemetry counters and all/union duplicates match the row engine on columnar"

# ---- 2. keyed merge parity -------------------------------------------------
printf '{"k":"b","v":1}\n{"k":"a","v":2}\n{"k":"b","v":3}\n' > "$WORK/keyed-in.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
for eng in ("row", "col"):
    doc = {
        "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
        "metadata": {"name": "dag-col-keyed"},
        "spec": {
            "source": {"type": "file", "path": f"{w}/keyed-in.jsonl"},
            "topic": {"name": "dag-col-keyed-in"},
            "graph": {"edge_routing": "first-match", "nodes": [
                {"id": "lo", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.v < 3", "key": "payload.k",
                    "project": {"k": "payload.k", "v": "payload.v"}}},
                {"id": "hi", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.v >= 3", "key": "payload.k",
                    "project": {"k": "payload.k", "v": "payload.v"}}},
                {"id": "m", "kind": "merge", "mode": "keyed"},
                {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/keyed-{eng}.jsonl"}},
            ], "edges": [
                {"from": "$source", "to": "lo", "when": "payload.v < 3"},
                {"from": "$source", "to": "hi", "when": "payload.v >= 3"},
                {"from": "lo", "to": "m"}, {"from": "hi", "to": "m"}, {"from": "m", "to": "out"},
            ]},
        },
    }
    json.dump(doc, open(f"{w}/keyed-{eng}.json", "w"))
PY
for eng in row col; do
  "$EXE" pipeline run --spec "$WORK/keyed-$eng.json" --data-dir "$WORK/d-keyed-$eng" \
    --engine "$(eng_flag "$eng")" > "$WORK/keyed-$eng.out" 2> "$WORK/keyed-$eng.err" ||
    { tail -10 "$WORK/keyed-$eng.err" >&2; fail "2: $eng keyed merge run failed"; }
done
cmp "$WORK/keyed-row.jsonl" "$WORK/keyed-col.jsonl" ||
  { cat "$WORK/keyed-col.jsonl" >&2; fail "2: columnar keyed merge order differs from row"; }
printf '{"k":"b","v":1}\n{"k":"b","v":3}\n{"k":"a","v":2}\n' > "$WORK/keyed-want.jsonl"
cmp "$WORK/keyed-col.jsonl" "$WORK/keyed-want.jsonl" ||
  { cat "$WORK/keyed-col.jsonl" >&2; fail "2: columnar keyed merge order is not first-seen key / edge order"; }
pass "2: merge(keyed) reorders rows by first-seen key and edge order identically on row and columnar"

# ---- 3. stateful graph parity across runs + state rows ---------------------
printf '{"k":"a","value":1}\n{"k":"a","value":2}\n' > "$WORK/an-in.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
for eng in ("row", "auto", "col"):
    doc = {
        "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
        "metadata": {"name": "dag-col-an"},
        "spec": {
            "source": {"type": "file", "path": f"{w}/an-in.jsonl"},
            "state": {"topic": "dag-col-an-state"},
            "topic": {"name": "dag-col-an-in"},
            "graph": {"edge_routing": "first-match", "nodes": [
                {"id": "key", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "true", "key": "payload.k"}},
                {"id": "lag", "kind": "transform", "transform": {
                    "type": "builtin", "operator": "std.analytic@1.0.0",
                    "config": {"columns": [
                        {"op": "lag", "field": "value", "offset": 1, "default": 0.0, "as": "prev"}]}}},
                {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/an-{eng}.jsonl"}},
            ], "edges": [
                {"from": "$source", "to": "key"}, {"from": "key", "to": "lag"}, {"from": "lag", "to": "out"},
            ]},
        },
    }
    json.dump(doc, open(f"{w}/an-{eng}.json", "w"))
PY
for eng in row auto col; do
  MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/an-$eng.json" \
    --data-dir "$WORK/d-an-$eng" --engine "$(eng_flag "$eng")" \
    > "$WORK/an-$eng-r1.out" 2> "$WORK/an-$eng-r1.err" ||
    { tail -10 "$WORK/an-$eng-r1.err" >&2; fail "3: $eng analytic run 1 failed"; }
done
printf '{"k":"a","value":3}\n{"k":"b","value":10}\n{"k":"a","value":4}\n' > "$WORK/an-in.jsonl"
for eng in row auto col; do
  MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/an-$eng.json" \
    --data-dir "$WORK/d-an-$eng" --engine "$(eng_flag "$eng")" \
    > "$WORK/an-$eng-r2.out" 2> "$WORK/an-$eng-r2.err" ||
    { tail -10 "$WORK/an-$eng-r2.err" >&2; fail "3: $eng analytic run 2 failed"; }
done
for eng in auto col; do
  cmp "$WORK/an-row.jsonl" "$WORK/an-$eng.jsonl" ||
    { cat "$WORK/an-$eng.jsonl" >&2; fail "3: $eng analytic output differs from row across runs"; }
done
"$EXE" consume --topic dag-col-an-state --data-dir "$WORK/d-an-row" --limit 50 \
  2>/dev/null | awk -F'\t' '{print $3"\t"$4}' > "$WORK/an-state-row.txt"
"$EXE" consume --topic dag-col-an-state --data-dir "$WORK/d-an-col" --limit 50 \
  2>/dev/null | awk -F'\t' '{print $3"\t"$4}' > "$WORK/an-state-col.txt"
cmp "$WORK/an-state-row.txt" "$WORK/an-state-col.txt" ||
  { cat "$WORK/an-state-col.txt" >&2; fail "3: columnar state rows differ from row"; }
python3 - "$WORK/an-row-r2.err" "$WORK/an-col-r2.err" <<'PY' ||
import json, sys
def events(path):
    return [json.loads(l) for l in open(path) if '"event":"pipeline_batch"' in l]
row, col = events(sys.argv[1]), events(sys.argv[2])
assert row and col, "missing telemetry"
assert len(row[0]["node_ms"]) == len(col[0]["node_ms"]) == 2, (row[0]["node_ms"], col[0]["node_ms"])
assert row[-1]["state_keys"] == col[-1]["state_keys"], (row[-1]["state_keys"], col[-1]["state_keys"])
assert row[-1]["state_bytes"] == col[-1]["state_bytes"], (row[-1]["state_bytes"], col[-1]["state_bytes"])
PY
  { tail -10 "$WORK/an-col-r2.err" >&2; fail "3: columnar stateful graph telemetry differs from row"; }
pass "3: stateful graph output, state key/value rows and telemetry match the row engine across two runs"

# ---- 4. runtime fallback and empty/direct shapes ---------------------------
printf '{"k":"a","score":90,"name":"a"}\n{"k":"b","score":10,"name":"b"}\n' > "$WORK/het-in.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
base = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "dag-col-het"},
    "spec": {
        "source": {"type": "file", "path": f"{w}/het-in.jsonl"},
        "state": {"topic": "dag-col-het-state"},
        "topic": {"name": "dag-col-het-in"},
        "graph": {"edge_routing": "all", "nodes": [
            {"id": "keya", "kind": "transform", "transform": {
                "type": "mbel-record", "filter": "true", "key": "payload.k"}},
            {"id": "laga", "kind": "transform", "transform": {
                "type": "builtin", "operator": "std.analytic@1.0.0",
                "config": {"columns": [
                    {"op": "lag", "field": "score", "offset": 1, "default": 0.0, "as": "prev"}]}}},
            {"id": "b", "kind": "transform", "transform": {
                "type": "mbel-record", "filter": "true", "project": {"n": "payload.name"}}},
            {"id": "m", "kind": "merge", "mode": "union"},
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": ""}},
        ], "edges": [
            {"from": "$source", "to": "keya"}, {"from": "$source", "to": "b"},
            {"from": "keya", "to": "laga"}, {"from": "laga", "to": "m"},
            {"from": "b", "to": "m"}, {"from": "m", "to": "out"},
        ]},
    },
}
for eng in ("row", "auto", "col"):
    doc = json.loads(json.dumps(base))
    doc["spec"]["graph"]["nodes"][4]["sink"]["path"] = f"{w}/het-{eng}.jsonl"
    json.dump(doc, open(f"{w}/het-{eng}.json", "w"))
open(f"{w}/empty-in.jsonl", "w").write("")
for eng in ("row", "auto", "col"):
    doc = {
        "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
        "metadata": {"name": "dag-col-empty"},
        "spec": {
            "source": {"type": "file", "path": f"{w}/empty-in.jsonl"},
            "topic": {"name": "dag-col-empty-in"},
            "graph": {"nodes": [
                {"id": "t", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "true", "project": {"score": "payload.score"}}},
                {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/empty-{eng}.jsonl"}},
            ], "edges": [{"from": "$source", "to": "t"}, {"from": "t", "to": "out"}]},
        },
    }
    json.dump(doc, open(f"{w}/empty-{eng}.json", "w"))
direct = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "dag-col-direct"},
    "spec": {
        "source": {"type": "file", "path": f"{w}/het-in.jsonl"},
        "topic": {"name": "dag-col-direct-in"},
        "graph": {"nodes": [
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/direct-ROW.jsonl"}},
        ], "edges": [{"from": "$source", "to": "out"}]},
    },
}
for eng in ("row", "auto", "col"):
    d = json.loads(json.dumps(direct))
    d["spec"]["graph"]["nodes"][0]["sink"]["path"] = f"{w}/direct-{eng.upper()}.jsonl"
    json.dump(d, open(f"{w}/direct-{eng}.json", "w"))
PY
for eng in row auto; do
  "$EXE" pipeline run --spec "$WORK/het-$eng.json" --data-dir "$WORK/d-het-$eng" \
    --engine "$eng" > "$WORK/het-$eng.out" 2> "$WORK/het-$eng.err" ||
    { tail -10 "$WORK/het-$eng.err" >&2; fail "4: $eng heterogeneous-schema run failed"; }
done
cmp "$WORK/het-row.jsonl" "$WORK/het-auto.jsonl" ||
  { cat "$WORK/het-auto.jsonl" >&2; fail "4: heterogeneous-schema auto output differs from row"; }
if "$EXE" pipeline run --spec "$WORK/het-col.json" --data-dir "$WORK/d-het-col" \
    --engine columnar > "$WORK/het-col.out" 2> "$WORK/het-col.err"; then
  fail "4: heterogeneous-schema graph was accepted by --engine columnar"
fi
grep -qF 'engine columnar:' "$WORK/het-col.err" &&
  grep -qF 'identical column schemas' "$WORK/het-col.err" ||
  { tail -10 "$WORK/het-col.err" >&2; fail "4: schema fallback refusal did not name the columnar boundary"; }
[ ! -e "$WORK/het-col.jsonl" ] || fail "4: refused heterogeneous columnar graph wrote output"
for eng in row auto col; do
  "$EXE" pipeline run --spec "$WORK/empty-$eng.json" --data-dir "$WORK/d-empty-$eng" \
    --engine "$(eng_flag "$eng")" > "$WORK/empty-$eng.out" 2> "$WORK/empty-$eng.err" ||
    { tail -10 "$WORK/empty-$eng.err" >&2; fail "4: $eng empty-input run failed"; }
  [ ! -s "$WORK/empty-$eng.jsonl" ] || fail "4: $eng empty input wrote output"
done
for eng in row auto; do
  "$EXE" pipeline run --spec "$WORK/direct-$eng.json" --data-dir "$WORK/d-direct-$eng" \
    --engine "$eng" > "$WORK/direct-$eng.out" 2> "$WORK/direct-$eng.err" ||
    { tail -10 "$WORK/direct-$eng.err" >&2; fail "4: $eng source-to-sink run failed"; }
done
"$EXE" pipeline run --spec "$WORK/direct-col.json" --data-dir "$WORK/d-direct-col" \
  --engine columnar > "$WORK/direct-col.out" 2> "$WORK/direct-col.err" &&
  fail "4: source-to-sink graph without transforms was accepted by --engine columnar"
grep -qF 'needs at least one transform node' "$WORK/direct-col.err" ||
  { tail -10 "$WORK/direct-col.err" >&2; fail "4: no-transform refusal did not name the row fallback"; }
[ ! -e "$WORK/direct-COL.jsonl" ] || fail "4: refused no-transform graph wrote output"
pass "4: heterogeneous schemas fall back to row under auto and are refused by columnar; empty input is a no-op; no-transform graphs stay row"

# ---- 5. plan-time unsupported shapes stay on the row engine ----------------
printf '{"k":"a","side":"a"}\n' > "$WORK/barrier-in.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
barrier = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "dag-col-barrier"},
    "spec": {
        "source": {"type": "file", "path": f"{w}/barrier-in.jsonl"},
        "state": {"topic": "dag-col-barrier-state"},
        "topic": {"name": "dag-col-barrier-in"},
        "graph": {"nodes": [
            {"id": "a", "kind": "transform", "transform": {"type": "mbel-record", "filter": "true", "key": "payload.k"}},
            {"id": "b", "kind": "transform", "transform": {"type": "mbel-record", "filter": "true", "key": "payload.k"}},
            {"id": "m", "kind": "merge", "mode": "barrier"},
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/barrier-out.jsonl"}},
        ], "edges": [
            {"from": "$source", "to": "a", "when": "payload.side == \"a\""},
            {"from": "$source", "to": "b", "when": "payload.side == \"b\""},
            {"from": "a", "to": "m"}, {"from": "b", "to": "m"}, {"from": "m", "to": "out"},
        ]},
    },
}
json.dump(barrier, open(f"{w}/barrier-col.json", "w"))
dl = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "dag-col-dl"},
    "spec": {
        "source": {"type": "file", "path": f"{w}/dl-in.jsonl"},
        "topic": {"name": "dag-col-dl-in"},
        "dead_letter": {"topic": "dag-col-dl.dlq"},
        "graph": {"on_no_match": "dead_letter", "nodes": [
            {"id": "t", "kind": "transform", "transform": {
                "type": "mbel-record", "filter": "true", "project": {"name": "payload.name"}}},
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/dl-out.jsonl"}},
        ], "edges": [
            {"from": "$source", "to": "t", "when": "payload.score >= 80"},
            {"from": "t", "to": "out"},
        ]},
    },
}
for eng in ("auto", "col"):
    d = json.loads(json.dumps(dl))
    d["spec"]["graph"]["nodes"][1]["sink"]["path"] = f"{w}/dl-{eng}.jsonl"
    json.dump(d, open(f"{w}/dl-{eng}.json", "w"))
join = {
    "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
    "metadata": {"name": "dag-col-join"},
    "spec": {
        "source": {"type": "file", "path": f"{w}/left.jsonl"},
        "sources": {"rights": {"type": "file", "path": f"{w}/right.jsonl"}},
        "topic": {"name": "dag-col-join-in"},
        "state": {"topic": "dag-col-join-state"},
        "graph": {"nodes": [
            {"id": "j", "kind": "transform", "transform": {
                "type": "join", "right": "rights", "how": "inner", "window_ms": 1000,
                "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms",
                "on": "left.payload.id == right.payload.id"}},
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": f"{w}/join-ROW.jsonl"}},
        ], "edges": [{"from": "$source", "to": "j"}, {"from": "j", "to": "out"}]},
    },
}
for eng in ("row", "auto", "col"):
    d = json.loads(json.dumps(join))
    d["spec"]["graph"]["nodes"][1]["sink"]["path"] = f"{w}/join-{eng.upper()}.jsonl"
    json.dump(d, open(f"{w}/join-{eng}.json", "w"))
PY
printf '{"score":90,"name":"a"}\n{"score":10,"name":"b"}\n' > "$WORK/dl-in.jsonl"
printf '{"id":"a","ts":1000}\n' > "$WORK/left.jsonl"
printf '{"id":"a","ts":1500}\n' > "$WORK/right.jsonl"
# barrier: auto/row keep the pending barrier (no emitted records); columnar refuses.
"$EXE" pipeline run --spec "$WORK/barrier-col.json" --data-dir "$WORK/d-barrier-auto" \
  --engine auto > "$WORK/barrier-auto.out" 2> "$WORK/barrier-auto.err" ||
  { tail -10 "$WORK/barrier-auto.err" >&2; fail "5: barrier graph auto run failed"; }
[ ! -e "$WORK/barrier-out.jsonl" ] || fail "5: incomplete barrier emitted output on the row path"
if "$EXE" pipeline run --spec "$WORK/barrier-col.json" --data-dir "$WORK/d-barrier-col" \
    --engine columnar > "$WORK/barrier-col.out" 2> "$WORK/barrier-col.err"; then
  fail "5: barrier merge graph was accepted by --engine columnar"
fi
grep -qF 'barrier merge uses durable host state' "$WORK/barrier-col.err" ||
  { tail -10 "$WORK/barrier-col.err" >&2; fail "5: barrier columnar refusal did not name the boundary"; }
[ ! -e "$WORK/barrier-out.jsonl" ] || fail "5: refused barrier columnar run wrote output"
# dead_letter: auto (row fallback) emits the matched record; columnar refuses.
"$EXE" pipeline run --spec "$WORK/dl-auto.json" --data-dir "$WORK/d-dl-auto" \
  --engine auto > "$WORK/dl-auto.out" 2> "$WORK/dl-auto.err" ||
  { tail -10 "$WORK/dl-auto.err" >&2; fail "5: dead_letter graph auto run failed"; }
grep -qF '"name":"a"' "$WORK/dl-auto.jsonl" ||
  { cat "$WORK/dl-auto.jsonl" >&2; fail "5: dead_letter auto row fallback missed the matched record"; }
if "$EXE" pipeline run --spec "$WORK/dl-col.json" --data-dir "$WORK/d-dl-col" \
    --engine columnar > "$WORK/dl-col.out" 2> "$WORK/dl-col.err"; then
  fail "5: dead_letter graph was accepted by --engine columnar"
fi
grep -qF 'on_no_match=dead_letter' "$WORK/dl-col.err" ||
  { tail -10 "$WORK/dl-col.err" >&2; fail "5: dead_letter columnar refusal did not name the DLQ boundary"; }
[ ! -e "$WORK/dl-col.jsonl" ] || fail "5: refused dead_letter columnar run wrote output"
# join: auto/row run the row engine; columnar refuses the transform type.
for eng in row auto; do
  "$EXE" pipeline run --spec "$WORK/join-$eng.json" --data-dir "$WORK/d-join-$eng" \
    --engine "$eng" > "$WORK/join-$eng.out" 2> "$WORK/join-$eng.err" ||
    { tail -10 "$WORK/join-$eng.err" >&2; fail "5: $eng join graph run failed"; }
done
cmp "$WORK/join-ROW.jsonl" "$WORK/join-AUTO.jsonl" ||
  { cat "$WORK/join-AUTO.jsonl" >&2; fail "5: join auto output differs from row"; }
if "$EXE" pipeline run --spec "$WORK/join-col.json" --data-dir "$WORK/d-join-col" \
    --engine columnar > "$WORK/join-col.out" 2> "$WORK/join-col.err"; then
  fail "5: join graph was accepted by --engine columnar"
fi
grep -qF 'graph node' "$WORK/join-col.err" &&
  grep -qF 'not supported by columnar graph execution' "$WORK/join-col.err" ||
  { tail -10 "$WORK/join-col.err" >&2; fail "5: join columnar refusal did not name the transform boundary"; }
[ ! -e "$WORK/join-COL.jsonl" ] || fail "5: refused join columnar run wrote output"
pass "5: barrier merge, dead_letter and join graphs stay on the row engine; columnar refuses each by name without output"

echo "E2E-P224-COLUMNAR-GRAPH: $PASS/5 passed"
