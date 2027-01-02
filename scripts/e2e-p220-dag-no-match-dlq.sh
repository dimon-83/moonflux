#!/bin/bash
# E2E-P220-DAG-NO-MATCH-DLQ: opt-in dead-lettering for graph no-hit drops.
#
#   1. `spec.graph.on_no_match: "dead_letter"` requires `spec.dead_letter.topic`
#      at plan/apply; unknown policies are refused by name. The default is drop.
#   2. a dead_letter graph records its policy in plan (`graph policy:
#      on_no_match=dead_letter`) and view (`on_no_match`); changing it to drop
#      shows `~ policy: on_no_match dead_letter -> drop` in the graph diff. A
#      default-drop graph prints no policy line.
#   3. default drop keeps the old behaviour: unmatched records are counted and
#      warned about but never written to a DLQ; matched records reach the sink.
#   4. with on_no_match=dead_letter, the unmatched record goes to
#      spec.dead_letter.topic with the v1 envelope plus task/node/reason/
#      transform=graph-route#<node index>; the original bytes are preserved and
#      good records still reach the sink; telemetry counts dropped=1 and
#      dead_letters=1.
#   5. transform DLQ (mbel-record on_error=dead_letter) and no-hit DLQ in the
#      same batch both land in the DLQ (2 envelopes, reasons
#      transform_error/no_matching_edge), the good record reaches the sink, and
#      telemetry reports dropped=1, dead_letters=2.
#
# No-hit dead letters are at-least-once (a retried batch may duplicate them);
# they are not part of a transaction. Delivery remains at-least-once.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p220.XXXXXX)"
PASS=0

fail() { echo "E2E-P220-DAG-NO-MATCH-DLQ FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P220-DAG-NO-MATCH-DLQ PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# ---- 1. policy validation ------------------------------------------------
printf '{"score":90}\n' > "$WORK/in.jsonl"
cat > "$WORK/missing.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p220-missing"},"spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},"topic":{"name":"p220-missing-in"},"graph":{"on_no_match":"dead_letter","nodes":[{"id":"out","kind":"sink","sink":{"type":"stdout"}}],"edges":[{"from":"\$source","to":"out"}]}}}
JSON
if "$EXE" pipeline plan --file "$WORK/missing.json" --data-dir "$WORK/d-missing" \
    > "$WORK/missing.out" 2>&1; then
  cat "$WORK/missing.out" >&2
  fail "1: plan accepted on_no_match=dead_letter without spec.dead_letter.topic"
fi
grep -qF '$.spec.graph.on_no_match' "$WORK/missing.out" &&
  grep -qF "on_no_match 'dead_letter' requires spec.dead_letter.topic" "$WORK/missing.out" ||
  { cat "$WORK/missing.out" >&2; fail "1: missing-DLQ refusal did not name the policy and requirement"; }
if "$EXE" pipeline apply --file "$WORK/missing.json" --data-dir "$WORK/d-missing" \
    > "$WORK/missing-apply.out" 2>&1; then
  cat "$WORK/missing-apply.out" >&2
  fail "1: apply accepted on_no_match=dead_letter without a dead-letter topic"
fi
grep -qF "on_no_match 'dead_letter' requires spec.dead_letter.topic" "$WORK/missing-apply.out" ||
  { cat "$WORK/missing-apply.out" >&2; fail "1: apply refusal lacks the policy requirement"; }
cat > "$WORK/bad-value.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p220-bad"},"spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},"topic":{"name":"p220-bad-in"},"dead_letter":{"topic":"p220.dlq"},"graph":{"on_no_match":"park","nodes":[{"id":"out","kind":"sink","sink":{"type":"stdout"}}],"edges":[{"from":"\$source","to":"out"}]}}}
JSON
if "$EXE" pipeline plan --file "$WORK/bad-value.json" --data-dir "$WORK/d-bad" \
    > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "1: plan accepted an unknown on_no_match policy"
fi
grep -qF "unsupported on_no_match 'park'" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "1: unknown policy refusal did not name it"; }
pass "1: on_no_match=dead_letter requires spec.dead_letter.topic and unknown policies are refused"

# Fixtures shared by the planning/run legs.
cat > "$WORK/dlq-in.jsonl" <<'EOF'
{"id":"keep","score":1}
{"id":"drop","score":1}
EOF
cat > "$WORK/combined-in.jsonl" <<'EOF'
{"id":"keep","score":1}
not json
{"id":"drop","score":1}
EOF
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
def graph(name, inbound, on_error=None, on_no_match=None, dlq=None, project=None, filter_expr=None):
    t = {"type": "mbel-record", "filter": filter_expr or "payload.score > 0"}
    if project:
        t["project"] = project
    if on_error:
        t["on_error"] = on_error
    doc = {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": w + "/" + inbound},
            "topic": {"name": name + "-in"},
            "graph": {
                "nodes": [
                    {"id": "f", "kind": "transform", "transform": t},
                    {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
                ],
                "edges": [
                    {"from": "$source", "to": "f"},
                    {"from": "f", "to": "out", "when": "payload.id == \"keep\""},
                ],
            },
        },
    }
    if on_no_match:
        doc["spec"]["graph"]["on_no_match"] = on_no_match
    if dlq:
        doc["spec"]["dead_letter"] = {"topic": dlq}
    return doc
# For the simple no-match fixture the source edge carries the condition, so
# unmatched records are dropped at $source and the transform is unconditional.
simple = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "p220-simple"},
    "spec": {
        "source": {"type": "file", "path": w + "/dlq-in.jsonl"},
        "topic": {"name": "p220-simple-in"},
        "dead_letter": {"topic": "p220-simple.dlq"},
        "graph": {
            "on_no_match": "dead_letter",
            "nodes": [
                {"id": "pass", "kind": "transform", "transform": {
                    "type": "mbel-record", "filter": "payload.score >= 80"}},
                {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
            ],
            "edges": [
                {"from": "$source", "to": "pass", "when": "payload.score >= 80"},
                {"from": "pass", "to": "out"},
            ],
        },
    },
}
json.dump(simple, open(w + "/simple.json", "w"), indent=2)
json.dump(graph("p220-combined", "combined-in.jsonl", on_error="dead_letter",
                 on_no_match="dead_letter", dlq="p220-combined.dlq",
                 project={"id": "payload.id"}), open(w + "/combined.json", "w"), indent=2)
json.dump(graph("p220-drop", "dlq-in.jsonl", project={"id": "payload.id"}),
          open(w + "/drop.json", "w"), indent=2)
PY
printf '{"score":10}\n' > "$WORK/simple-in.jsonl"
# simple.json uses dlq-in.jsonl; give it a record that matches the source edge
# and one that does not, while keeping the transform's output shape.
cat > "$WORK/simple-in.jsonl" <<'EOF'
{"score":90}
{"score":10}
EOF
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
d = json.load(open(w + "/simple.json"))
d["spec"]["source"]["path"] = w + "/simple-in.jsonl"
json.dump(d, open(w + "/simple.json", "w"), indent=2)
# Same task name, policy switched to the default drop: used for the graph diff.
drop_policy = json.loads(json.dumps(d))
del drop_policy["spec"]["graph"]["on_no_match"]
json.dump(drop_policy, open(w + "/simple-drop.json", "w"), indent=2)
PY

# ---- 2. policy in plan / view / graph diff --------------------------------
"$EXE" pipeline plan --file "$WORK/simple.json" --data-dir "$WORK/d-policy" \
  > "$WORK/simple.plan" 2>&1 ||
  { cat "$WORK/simple.plan" >&2; fail "2: plan of a dead_letter graph failed"; }
grep -qxF 'graph policy: on_no_match=dead_letter' "$WORK/simple.plan" ||
  { cat "$WORK/simple.plan" >&2; fail "2: dead_letter graph plan does not state its policy"; }
"$EXE" pipeline view --file "$WORK/simple.json" > "$WORK/simple.view" 2>&1 ||
  { cat "$WORK/simple.view" >&2; fail "2: view of a dead_letter graph failed"; }
python3 - "$WORK/simple.view" <<'PY' ||
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["topology"] == "general-dag", doc
assert doc["on_no_match"] == "dead_letter", doc.get("on_no_match")
PY
  fail "2: view does not report on_no_match=dead_letter"
"$EXE" pipeline plan --file "$WORK/drop.json" --data-dir "$WORK/d-policy" \
  > "$WORK/drop.plan" 2>&1 ||
  { cat "$WORK/drop.plan" >&2; fail "2: plan of a default-drop graph failed"; }
if grep -qF 'graph policy:' "$WORK/drop.plan"; then
  cat "$WORK/drop.plan" >&2
  fail "2: default-drop graph printed a policy line"
fi
"$EXE" pipeline apply --file "$WORK/simple.json" --data-dir "$WORK/d-policy" \
  > /dev/null 2>&1 || fail "2: could not apply the dead_letter graph"
"$EXE" pipeline plan --file "$WORK/simple-drop.json" --data-dir "$WORK/d-policy" \
  > "$WORK/policy-diff.plan" 2>&1 ||
  { cat "$WORK/policy-diff.plan" >&2; fail "2: plan after policy change failed"; }
grep -qxF '~ policy: on_no_match dead_letter -> drop' "$WORK/policy-diff.plan" ||
  { cat "$WORK/policy-diff.plan" >&2; fail "2: graph diff does not report the policy change"; }
pass "2: plan/view report on_no_match and the graph diff shows a policy change; default drop stays quiet"

# ---- 3. default drop -> no DLQ -------------------------------------------
if "$EXE" pipeline run --spec "$WORK/drop.json" --data-dir "$WORK/d-drop" \
    > "$WORK/drop.out" 2> "$WORK/drop.err"; then
  :
else
  tail -20 "$WORK/drop.err" >&2
  fail "3: default-drop graph run failed"
fi
python3 - "$WORK/drop.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"id": "keep"}], rows
PY
  fail "3: default-drop graph sink output is wrong"
grep -qF 'graph: dropped 1 record(s) with no matching edge' "$WORK/drop.err" ||
  { cat "$WORK/drop.err" >&2; fail "3: default-drop graph did not count the no-hit record"; }
pass "3: default drop counts/warns the no-hit record and writes only matched output"

# ---- 4. no-match dead-letter envelope -------------------------------------
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/simple.json" --data-dir "$WORK/d-simple" \
  > "$WORK/simple.out" 2> "$WORK/simple.err" ||
  { tail -20 "$WORK/simple.err" >&2; fail "4: no-match dead-letter run failed"; }
python3 - "$WORK/simple.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"score": 90}], rows
PY
  fail "4: good record did not reach the sink with on_no_match=dead_letter"
"$EXE" consume --topic p220-simple.dlq --data-dir "$WORK/d-simple" --from 0 \
  > "$WORK/simple.dlq" 2> "$WORK/simple.dlq.err" ||
  { tail -10 "$WORK/simple.dlq.err" >&2; fail "4: consuming the no-match DLQ failed"; }
python3 - "$WORK/simple.dlq" <<'PY' ||
import base64, json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, len(rows)
e = json.loads(rows[0][3])
assert e["version"] == 1, e
assert e["pipeline"] == "p220-simple/dag/$source", e
assert e["task"] == "p220-simple", e
assert e["node"] == "$source", e
assert e["transform"] == "graph-route#0", e
assert e["reason"] == "no_matching_edge", e
assert "no outgoing edge" in e["error"], e
assert base64.b64decode(e["record"]["value_b64"]) == b'{"score":10}', e
assert "timestamp" in e["record"] and "key_b64" in e["record"] and "headers" in e["record"], e
PY
  fail "4: no-match DLQ envelope is wrong"
python3 - "$WORK/simple.err" <<'PY' ||
import json, sys
events = []
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except Exception:
        continue
    if obj.get("event") == "pipeline_batch":
        events.append(obj)
assert events, "no pipeline_batch telemetry"
first = events[0]
assert first.get("dropped") == 1, first
assert first.get("dead_letters") == 1, first
assert first.get("dead_letters_total") == 1, first
PY
  fail "4: telemetry does not count the no-match DLQ record"
pass "4: no-match records are dead-lettered with task/node/reason and original bytes; telemetry counts them"

# ---- 5. transform DLQ + no-match DLQ in one batch -------------------------
MOONFLUX_TELEMETRY=1 "$EXE" pipeline run --spec "$WORK/combined.json" --data-dir "$WORK/d-combined" \
  > "$WORK/combined.out" 2> "$WORK/combined.err" ||
  { tail -20 "$WORK/combined.err" >&2; fail "5: combined DLQ run failed"; }
python3 - "$WORK/combined.out" <<'PY' ||
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"id": "keep"}], rows
PY
  fail "5: combined DLQ run did not deliver the good record"
"$EXE" consume --topic p220-combined.dlq --data-dir "$WORK/d-combined" --from 0 \
  > "$WORK/combined.dlq" 2> "$WORK/combined.dlq.err" ||
  { tail -10 "$WORK/combined.dlq.err" >&2; fail "5: consuming the combined DLQ failed"; }
python3 - "$WORK/combined.dlq" <<'PY' ||
import base64, json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
entries = [json.loads(r[3]) for r in rows]
assert len(entries) == 2, [e.get("reason") for e in entries]
by_reason = {}
for e in entries:
    by_reason[e.get("reason", "transform_error")] = e
assert set(by_reason) == {"no_matching_edge", "transform_error"}, by_reason.keys()
nm = by_reason["no_matching_edge"]
assert nm["pipeline"] == "p220-combined/dag/f" and nm["task"] == "p220-combined" and nm["node"] == "f", nm
assert nm["transform"] == "graph-route#1", nm
assert base64.b64decode(nm["record"]["value_b64"]) == b'{"id":"drop"}', nm
te = by_reason["transform_error"]
assert te["pipeline"] == "p220-combined/dag/f", te
assert te["transform"] == "mbel-record#0", te
assert "not JSON" in te["error"], te
assert base64.b64decode(te["record"]["value_b64"]) == b"not json", te
PY
  fail "5: combined DLQ does not contain both a transform and a no-match envelope"
python3 - "$WORK/combined.err" <<'PY' ||
import json, sys
events = []
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        obj = json.loads(line)
    except Exception:
        continue
    if obj.get("event") == "pipeline_batch":
        events.append(obj)
assert events, "no pipeline_batch telemetry"
first = events[0]
assert first.get("dropped") == 1, first
assert first.get("dead_letters") == 2, first
assert first.get("dead_letters_total") == 2, first
assert first.get("dropped_by_node") == [{"node": "f", "index": 1, "count": 1}], first
PY
  fail "5: telemetry for the combined DLQ batch is wrong"
pass "5: transform DLQ and no-match DLQ coexist in one batch; telemetry counts dropped=1 and dead_letters=2"

echo "E2E-P220-DAG-NO-MATCH-DLQ: $PASS/5 passed"
