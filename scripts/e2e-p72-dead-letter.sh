#!/bin/bash
# E2E-P72-DEAD-LETTER: mbel-record runtime error policy.
#
# Covered:
#   1. on_error=dead_letter: bad record goes to spec.dead_letter.topic with an
#      envelope (pipeline/transform/error/original record bytes in base64),
#      good records continue; filter=false is a normal drop (not in DLQ)
#   2. default on_error=fail: the same bad record fails the batch, no output
#   3. on_error=dead_letter without spec.dead_letter.topic is a spec error
#   4. dead-letter topic colliding with state/data/sink is rejected
#   5. on_error on a non-mbel-record transform is rejected
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p72.XXXXXX)"
PASS=0

fail() { echo "E2E-P72-DEAD-LETTER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P72-DEAD-LETTER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
cat > "$WORK/in.jsonl" <<'EOF'
{"id":"a","v":1}
not json
{"id":"b","v":2}
{"id":"c","v":0}
EOF

# write_spec <out> <on_error> <dead_letter topic or "">
write_spec() {
  local out="$1" on_error="$2" dlq="$3"
  python3 - "$out" "$on_error" "$dlq" "$WORK" <<'PY'
import json, sys
out, on_error, dlq, work = sys.argv[1:]
transform = {"type": "mbel-record", "filter": "payload.v > 0", "project": {"id": "payload.id"}}
if on_error:
    transform["on_error"] = on_error
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "p72"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.jsonl"},
        "topic": {"name": "p72-in"},
        "state": {"topic": "p72-state"},
        "transforms": [transform],
        "sink": {"type": "stdout"},
    },
}
if dlq:
    spec["spec"]["dead_letter"] = {"topic": dlq}
json.dump(spec, open(out, "w"), indent=2)
PY
}

# ---- 1. dead-letter mode ----
write_spec "$WORK/dlq.json" "dead_letter" "p72.dlq"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/dlq.json" > "$WORK/out1.txt" 2> "$WORK/err1.txt" ||
  { tail -5 "$WORK/err1.txt" >&2; fail "1: dead-letter pipeline failed"; }
python3 - "$WORK/out1.txt" <<'PY' || fail "1: good records are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"id": "a"}, {"id": "b"}], rows
PY
"$EXE" consume --topic p72.dlq --data-dir "$WORK/d1" --from 0 > "$WORK/dlq1.out" 2> "$WORK/dlq1.err" ||
  { tail -5 "$WORK/dlq1.err" >&2; fail "1: consume dead-letter topic failed"; }
python3 - "$WORK/dlq1.out" <<'PY' || fail "1: dead-letter envelope is wrong"
import base64, json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, f"expected exactly one DLQ row (filter=false is not an error), got {len(rows)}"
envelope = json.loads(rows[0][3])
assert envelope["version"] == 1, envelope
assert envelope["pipeline"] == "p72", envelope
assert envelope["transform"] == "mbel-record#0", envelope
assert "not JSON" in envelope["error"], envelope
rec = envelope["record"]
assert base64.b64decode(rec["value_b64"]) == b"not json", rec
assert "timestamp" in rec and "key_b64" in rec and "headers" in rec, rec
PY
pass "1. bad record went to the DLQ envelope; good records passed; filter=false was not a DLQ entry"

# ---- 2. default fail mode ----
write_spec "$WORK/fail.json" "" ""
if "$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/fail.json" > "$WORK/out2.txt" 2> "$WORK/err2.txt"; then
  fail "2: default fail mode accepted a bad record"
fi
[ ! -s "$WORK/out2.txt" ] || { cat "$WORK/out2.txt" >&2; fail "2: failing batch emitted records"; }
grep -q "mbel-record" "$WORK/err2.txt" || { tail -5 "$WORK/err2.txt" >&2; fail "2: refusal does not name mbel-record"; }
pass "2. default on_error=fail still fails the batch with no output"

# ---- 3. dead-letter mode without a dead_letter topic ----
write_spec "$WORK/missing.json" "dead_letter" ""
if "$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/missing.json" > "$WORK/out3.txt" 2> "$WORK/err3.txt"; then
  fail "3: dead_letter mode without a topic was accepted"
fi
grep -q "requires spec.dead_letter.topic" "$WORK/err3.txt" ||
  { tail -5 "$WORK/err3.txt" >&2; fail "3: missing dead_letter refusal lacks its reason"; }
pass "3. on_error=dead_letter without spec.dead_letter.topic is rejected at parse"

# ---- 4. colliding dead-letter topics ----
for pair in "p72-state" "p72-in"; do
  write_spec "$WORK/collide.json" "dead_letter" "$pair"
  if "$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/collide.json" > "$WORK/col.out" 2> "$WORK/col.err"; then
    fail "4: dead-letter topic colliding with $pair was accepted"
  fi
  grep -q "must differ" "$WORK/col.err" ||
    { tail -5 "$WORK/col.err" >&2; fail "4: collision refusal lacks its reason for $pair"; }
done
pass "4. dead-letter topic colliding with the data or state topic is rejected"

# ---- 5. on_error on a non-mbel-record transform ----
cat > "$WORK/expr.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p72-expr"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p72-expr-in"},
    "dead_letter": {"topic": "p72-expr.dlq"},
    "transforms": [{"type": "expr", "expr": "upper(value)", "on_error": "dead_letter"}],
    "sink": {"type": "stdout"}
  }
}
JSON
if "$EXE" pipeline run --data-dir "$WORK/d5" --spec "$WORK/expr.json" > "$WORK/expr.out" 2> "$WORK/expr.err"; then
  fail "5: on_error on an expr transform was accepted"
fi
grep -q "on_error is only supported on mbel-record" "$WORK/expr.err" ||
  { tail -5 "$WORK/expr.err" >&2; fail "5: non-record on_error refusal lacks its reason"; }
pass "5. on_error is rejected on transforms other than mbel-record"

echo "E2E-P72-DEAD-LETTER: $PASS passed"
